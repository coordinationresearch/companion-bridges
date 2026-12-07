package connector

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// listModes are the inbox lists the bridge reads: every DM, group DM and
// assistant Chat (chats), every channel (groups) and every meeting Chat
// (meetings), by decision 51. Threads are messages of their Chats, not
// Chats, so the threads list is not read.
var listModes = []struct {
	mode  string
	limit int
}{
	{roam.ListModeChats, 25},
	{roam.ListModeGroups, 250},
	{roam.ListModeMeetings, 25},
}

// maxListPages bounds one list's paging, against a server that never says
// it is done.
const maxListPages = 400

// listTries is how many times one page of a list is asked for before the
// list is left incomplete until the next connect.
const listTries = 4

// syncChats lists the Chats and hands each to bridgev2, which makes its
// room and brings in its history. full reads every page; otherwise each
// list's first page only, which a reconnect needs.
func (c *RoamClient) syncChats(ctx context.Context, full bool) {
	if full {
		// A full read under way, or cut short, leaves the list unread:
		// the next connect reads it whole again.
		c.mu.Lock()
		c.synced = false
		c.mu.Unlock()
	}
	seen := map[string]bool{}
	complete := true
	for _, lm := range listModes {
		var before int64
		for page := 0; page < maxListPages; page++ {
			resp, err := c.listPage(ctx, roam.InboxRequest{ListMode: lm.mode, Limit: lm.limit, BeforeTimestamp: before})
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				c.login.Log.Debug().Str("list_mode", lm.mode).Int("page", page).Msg("roam inbox list failed")
				complete = false
				break
			}
			c.absorb(resp.Chats, resp.Statuses, resp.Addresses)
			c.absorbThreads(resp.ThreadSummaries)
			for _, chat := range resp.Chats {
				if seen[chat.ID] || !listable(chat) {
					continue
				}
				seen[chat.ID] = true
				c.queueResync(chat)
			}
			next := int64(0)
			for _, nb := range resp.NextBeforeTimestamps {
				if nb.ListMode == lm.mode && !nb.Unread {
					next = nb.NextBeforeTimestamp
				}
			}
			if !full || next == 0 || next == before || len(resp.Chats) == 0 {
				break
			}
			before = next
		}
	}
	// Only a list read to its end counts: one cut short is read whole
	// again at the next connect.
	c.mu.Lock()
	if full && complete {
		c.synced = true
	}
	c.mu.Unlock()
	c.login.Log.Debug().Int("chats", len(seen)).Bool("full", full).Bool("complete", complete).Msg("roam chat list read")
}

// listPage reads one page of a list at the account's pace, and asks again
// after a failure.
func (c *RoamClient) listPage(ctx context.Context, req roam.InboxRequest) (resp *roam.ListInboxEntriesResponse, err error) {
	err = c.tries(ctx, func() error {
		resp, err = c.api().ListInboxEntries(ctx, req)
		return err
	})
	return resp, err
}

// tries makes a call at the account's pace, up to listTries times: after
// a throttle once it runs out, otherwise after a backoff. A closed socket
// ends it at once, and the last try's error returns with no wait.
func (c *RoamClient) tries(ctx context.Context, call func() error) error {
	var err error
	for try := 0; try < listTries; try++ {
		if err = c.pace.wait(ctx); err != nil {
			return err
		}
		if err = call(); err == nil {
			return nil
		}
		if errors.Is(err, roam.ErrNotConnected) || errors.Is(err, roam.ErrClosed) || try == listTries-1 {
			return err
		}
		wait := roam.Backoff(try)
		var te *roam.ThrottledError
		if errors.As(err, &te) {
			wait = max(time.Until(te.Until), wait)
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
	return err
}

// listable leaves out Chats with nothing to keep: a confidential Chat's
// messages are not stored by Roam, and a story is not a conversation.
func listable(chat roam.Chat) bool {
	return chat.ID != "" && chat.ChatType != roam.ChatTypeConfidential && chat.ChatType != "story"
}

func (c *RoamClient) absorbThreads(summaries []roam.ThreadSummary) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, t := range summaries {
		if t.MessageCount > 0 {
			c.threads[tsKey(t.ChatID, t.ThreadTimestamp)] = true
		}
	}
}

func (c *RoamClient) hasThread(chatID string, ts int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.threads[tsKey(chatID, ts)]
}

func (c *RoamClient) status(chatID string) (roam.ChatStatus, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.statuses[chatID]
	return st, ok
}

// queueResync hands bridgev2 one Chat. A Chat with a newer message than
// bridgev2 holds is caught up; a new one gets its room and history. It
// reports whether bridgev2 took it.
func (c *RoamClient) queueResync(chat roam.Chat) bool {
	st, _ := c.status(chat.ID)
	latest := st.LastMessageTime
	if latest == 0 {
		latest = chat.StartedTimestamp
	}
	return c.login.QueueRemoteEvent(&simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventChatResync, PortalKey: MakePortalKey(chat.ID, c.login.ID),
			CreatePortal: true, Timestamp: UnixMicro(latest),
		},
		ChatInfo:        c.chatInfo(chat),
		LatestMessageTS: UnixMicro(latest),
	}).Success
}

// chatInfo describes a Chat for bridgev2. A channel or meeting Chat is a
// room of the default type, which the program marks as a channel, named
// after its group; an address Chat of two is one-to-one; more is a group.
func (c *RoamClient) chatInfo(chat roam.Chat) *bridgev2.ChatInfo {
	c.mu.Lock()
	addrs := make([]roam.Address, 0, len(chat.SortedAddressIDs))
	for _, id := range chat.SortedAddressIDs {
		a, ok := c.addresses[id]
		if !ok {
			a = roam.Address{AddressID: id}
		}
		addrs = append(addrs, a)
	}
	self := map[string]bool{}
	for k, v := range c.self {
		self[k] = v
	}
	c.mu.Unlock()
	for _, id := range chat.ClientAddressIDs {
		self[id] = true
	}
	ctx := context.Background()
	info := &bridgev2.ChatInfo{CanBackfill: true}
	members := &bridgev2.ChatMemberList{IsFull: true, MemberMap: bridgev2.ChatMemberMap{}}
	info.Members = members
	ownID := ""
	for _, id := range chat.ClientAddressIDs {
		ownID = id
		break
	}
	if ownID == "" {
		if own, ok := c.ownAddress(chat.ID); ok {
			ownID = own.AddressID
		}
	}
	addMember := func(a roam.Address, fromMe bool) {
		m := bridgev2.ChatMember{
			EventSender: bridgev2.EventSender{Sender: MakeUserID(a.AddressID), IsFromMe: fromMe},
			Membership:  event.MembershipJoin,
		}
		if fromMe {
			m.SenderLogin = c.login.ID
		}
		if a.DisplayName != "" || a.Email != "" || a.DisplayImageURL != "" {
			m.UserInfo = c.userInfo(ctx, a)
		}
		members.MemberMap.Set(m)
	}
	if roam.IsChannelType(chat.ChatType) {
		t := database.RoomTypeDefault
		info.Type = &t
		members.IsFull = false
		for _, a := range addrs {
			if a.DisplayName != "" {
				name := a.DisplayName
				info.Name = &name
			}
			if a.DisplayImageURL != "" {
				if uri, err := c.Main.br.Matrix.GenerateContentURI(ctx, c.avatarMedia(a.DisplayImageURL)); err == nil {
					info.Avatar = &bridgev2.Avatar{ID: networkid.AvatarID(a.DisplayImageURL), MXC: uri}
				}
			}
		}
		if ownID != "" {
			addMember(roam.Address{AddressID: ownID}, true)
		}
		return info
	}
	others := 0
	for _, a := range addrs {
		fromMe := self[a.AddressID]
		if !fromMe {
			others++
			members.OtherUserID = MakeUserID(a.AddressID)
		}
		addMember(a, fromMe)
	}
	t := database.RoomTypeGroupDM
	if others <= 1 {
		t = database.RoomTypeDM
		if others == 0 && ownID != "" {
			// The account's Chat with itself.
			members.OtherUserID = MakeUserID(ownID)
		}
	}
	info.Type = &t
	return info
}

// maxMailboxPages bounds one mailbox read, against a server that never
// says it is done.
const maxMailboxPages = 100

// readMailbox reads what the push mailbox holds since the last read, from
// the sequence after the last one held and on through Roam's continuation
// until nothing remains. It reports whether the mailbox is new, after
// which the whole Chat list is read again, as Roam's app does.
func (c *RoamClient) readMailbox(ctx context.Context) bool {
	defer c.release()
	id, highest := c.mailbox.state()
	req := roam.CheckMailboxRequest{ResetMailbox: id == ""}
	if !req.ResetMailbox {
		req.AfterSequence = &highest
		req.NackSequences = c.mailbox.gaps()
	}
	fresh, complete := false, false
	// A new mailbox's handled place starts before the first push this read
	// holds at or below the sequence Roam says was delivered, and moves to
	// that sequence only once every push the read holds was handled.
	var newID string
	var delivered, base int64
	for page := 0; page < maxMailboxPages; page++ {
		resp, err := c.api().CheckMailbox(ctx, req)
		if err != nil {
			c.login.Log.Debug().Int("page", page).Msg("roam mailbox read failed")
			if page == 0 {
				return id == ""
			}
			break
		}
		if page == 0 {
			fresh = resp.MailboxID != id
			if fresh {
				c.mailbox.reset(resp.MailboxID, resp.HighestDelivered)
				newID, delivered, base = resp.MailboxID, resp.HighestDelivered, resp.HighestDelivered
				for _, e := range resp.Entries {
					if e.Sequence > 0 && e.Sequence <= base {
						base = e.Sequence - 1
					}
				}
				mailboxID, from := newID, base
				c.queue.add(func(ctx context.Context) {
					c.handled.reset(mailboxID, from)
					c.saveMailbox(ctx)
				})
			}
		}
		last := int64(0)
		for _, e := range resp.Entries {
			last = max(last, e.Sequence)
			if !c.mailbox.deliver(resp.MailboxID, e.Sequence) && !fresh {
				continue
			}
			c.handle(resp.MailboxID, e.Sequence, e.Payload)
		}
		if last == 0 || resp.RemainingEntries == "" || resp.RemainingEntries == "none" {
			complete = true
			break
		}
		req = roam.CheckMailboxRequest{AfterSequence: &last}
	}
	if fresh && complete && base < delivered {
		c.queue.add(func(ctx context.Context) {
			c.handled.raise(newID, delivered)
			c.saveMailbox(ctx)
		})
	}
	return fresh
}

// release hands on the live pushes held while the mailbox was read, in
// sequence, past those the read already brought, and lets the next ones
// through as they come.
func (c *RoamClient) release() {
	c.replay.Lock()
	defer c.replay.Unlock()
	held := c.held
	c.held, c.caughtUp = nil, true
	sort.SliceStable(held, func(i, j int) bool { return held[i].seq < held[j].seq })
	for _, h := range held {
		if c.mailbox.deliver(h.mailboxID, h.seq) {
			c.handle(h.mailboxID, h.seq, h.payload)
		}
	}
}

// saveMailbox saves how far the handled pushes reach. It runs on the
// queue, so saves keep their order.
func (c *RoamClient) saveMailbox(ctx context.Context) {
	id, highest := c.handled.state()
	if id == c.meta.MailboxID && highest == c.meta.Sequence {
		return
	}
	c.meta.MailboxID, c.meta.Sequence = id, highest
	c.login.Save(ctx)
}

// peekKind reads a payload's kind.
func peekKind(raw json.RawMessage) string {
	var k struct {
		Kind string `json:"kind"`
	}
	json.Unmarshal(raw, &k)
	return k.Kind
}
