package connector

import (
	"context"
	"encoding/json"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// Push implements roam.Handler. It runs on the socket's reader, so it only
// reads the sequence and hands the rest to the work queue.
func (c *RoamClient) Push(kind string, payload json.RawMessage) {
	switch kind {
	case "srv_not_PushMessage":
		var p roam.PushMessage
		if json.Unmarshal(payload, &p) != nil {
			return
		}
		if p.Sequence == nil {
			c.handle("", 0, p.Payload)
			return
		}
		c.replay.Lock()
		defer c.replay.Unlock()
		if !c.caughtUp {
			// The mailbox read under way may still bring older pushes,
			// such as the message this one edits or removes.
			c.held = append(c.held, heldPush{p.Sequence.MailboxID, p.Sequence.Sequence, p.Payload})
			return
		}
		if !c.mailbox.deliver(p.Sequence.MailboxID, p.Sequence.Sequence) {
			return
		}
		c.handle(p.Sequence.MailboxID, p.Sequence.Sequence, p.Payload)
	case "srv_auth_LogoutAllEmails":
		c.queue.add(c.signedOutByRoam)
	}
}

// signedOutByRoam ends this sign-in when Roam signs the account out
// everywhere: the token goes, as Roam's own app wipes its copy, and the
// socket closes with no retry. Nothing reaches Roam until a new sign-in.
func (c *RoamClient) signedOutByRoam(ctx context.Context) {
	// The state goes out under the lock, as Connected's does, so a connect
	// still under way cannot report the account connected after it.
	c.mu.Lock()
	c.meta.Token = ""
	cancel := c.cancel
	c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateBadCredentials, Error: ErrCodeRefused})
	c.mu.Unlock()
	c.login.Save(ctx)
	if cancel != nil {
		cancel()
	}
}

// handle queues one push's work. A push from the mailbox (seq above 0)
// is marked handled once its work has run and bridgev2 took what it
// handed over: only then does the mailbox's saved place move past it, so
// a quit before then, or a failure such as a store that could not save,
// reads the push again at the next start.
func (c *RoamClient) handle(mailboxID string, seq int64, payload json.RawMessage) {
	work := c.notification(payload)
	c.queue.add(func(ctx context.Context) {
		if work != nil && !work(ctx) {
			c.login.Log.Debug().Int64("sequence", seq).Msg("roam push not handled")
			return
		}
		if seq > 0 {
			c.handled.deliver(mailboxID, seq)
			c.saveMailbox(ctx)
		}
	})
}

// notification reads one account-wide event's payload and gives the work
// that handles it, which reports whether bridgev2 took it, or nil.
func (c *RoamClient) notification(raw json.RawMessage) func(context.Context) bool {
	switch peekKind(raw) {
	case "srv_not_ChatMessage":
		var p roam.ChatMessagePush
		if json.Unmarshal(raw, &p) != nil || p.Message.ChatID == "" {
			return nil
		}
		// An echo of the account's own send is told at once, so the send
		// learns the timestamp Roam gave it.
		c.echoed(p.Message)
		return func(ctx context.Context) bool { return c.chatMessage(ctx, p) }
	case "srv_not_ChatControlMessage":
		var p struct {
			Message roam.ControlMessage `json:"message"`
		}
		if json.Unmarshal(raw, &p) != nil {
			return nil
		}
		return func(ctx context.Context) bool { return c.control(ctx, p.Message) }
	}
	return nil
}

func (c *RoamClient) echoed(m roam.Message) {
	c.remember(m.ChatID, m.Timestamp, MakeMessageID(m.MessageID))
	c.mu.Lock()
	ch := c.echoes[m.MessageID]
	c.mu.Unlock()
	if ch != nil {
		select {
		case ch <- m.Timestamp:
		default:
		}
	}
}

// chatMessage is a new message, an edit (a higher version) or a removal
// (content "deleted"). It reports whether bridgev2 took it: one it chose
// to ignore counts, one it failed on does not.
func (c *RoamClient) chatMessage(ctx context.Context, p roam.ChatMessagePush) bool {
	m := p.Message
	// A Chat the list leaves out, such as a confidential one, stays out. A
	// Chat Roam could not say anything about makes no portal, and its
	// message lands only in one that exists.
	chat, err := c.chat(ctx, m.ChatID)
	if err == nil && !listable(chat) {
		return true
	}
	create := err == nil
	addrs := append([]roam.Address{p.SenderAddress}, p.ExtraAddresses...)
	c.absorb(nil, nil, addrs)
	c.mu.Lock()
	if st, ok := c.statuses[m.ChatID]; ok && m.ThreadTimestamp == 0 && m.Timestamp > st.LastMessageTime {
		st.LastMessageTime = m.Timestamp
		c.statuses[m.ChatID] = st
	}
	if m.ThreadTimestamp != 0 {
		c.threads[tsKey(m.ChatID, m.ThreadTimestamp)] = true
	}
	c.mu.Unlock()
	key := MakePortalKey(m.ChatID, c.login.ID)
	meta := simplevent.EventMeta{
		PortalKey: key, Sender: c.sender(m.AddressID), Timestamp: UnixMicro(m.Timestamp),
	}
	switch {
	case m.Content.ContentType == roam.ContentDeleted:
		meta.Type = bridgev2.RemoteEventMessageRemove
		return c.login.QueueRemoteEvent(&simplevent.MessageRemove{EventMeta: meta, TargetMessage: MakeMessageID(m.MessageID)}).Success
	case m.Version > 1:
		meta.Type = bridgev2.RemoteEventEdit
		return c.login.QueueRemoteEvent(&simplevent.Message[roam.Message]{
			EventMeta: meta, Data: m, ID: MakeMessageID(m.MessageID), TargetMessage: MakeMessageID(m.MessageID),
			ConvertEditFunc: c.convertEdit,
		}).Success
	default:
		if c.isSelf(m.AddressID) {
			c.keepEchoTime(ctx, m)
		}
		meta.Type, meta.CreatePortal = bridgev2.RemoteEventMessage, create
		res := c.login.QueueRemoteEvent(&simplevent.Message[roam.Message]{
			EventMeta: meta, Data: m, ID: MakeMessageID(m.MessageID), ConvertMessageFunc: c.convertMessage,
		})
		c.touch(ctx, m.ChatID, m.Timestamp)
		return res.Success
	}
}

// keepEchoTime saves the time Roam gave one of the account's own sends
// when its echo came after the send stopped waiting, and its row was saved
// with none. bridgev2 drops the echo itself, whose ID it holds, so without
// this the time lives only in memory and a restart loses it.
func (c *RoamClient) keepEchoTime(ctx context.Context, m roam.Message) {
	if m.Timestamp == 0 {
		return
	}
	rows, err := c.Main.br.DB.Message.GetAllPartsByID(ctx, c.login.ID, MakeMessageID(m.MessageID))
	if err != nil {
		return
	}
	for _, row := range rows {
		meta, ok := row.Metadata.(*MessageMetadata)
		if !ok || meta == nil || meta.Timestamp != 0 {
			continue
		}
		meta.Timestamp = m.Timestamp
		row.Timestamp = UnixMicro(m.Timestamp)
		if err := c.Main.br.DB.Message.Update(ctx, row); err != nil {
			c.login.Log.Debug().Msg("roam echo time not saved")
		}
	}
}

// control handles read marks, Chats added and removed, and changed
// addresses. It reports whether bridgev2 took what it handed over.
func (c *RoamClient) control(ctx context.Context, m roam.ControlMessage) bool {
	ok := true
	switch m.MessageType {
	case "readThroughUpdated":
		// A thread's read mark leaves the Chat's alone, as on Slack.
		if m.ChatID == "" || m.ThreadTimestamp != 0 {
			return true
		}
		c.mu.Lock()
		if st, ok := c.statuses[m.ChatID]; ok {
			st.ClientReadThrough = m.ReadThroughTime
			c.statuses[m.ChatID] = st
		}
		c.mu.Unlock()
		own, _ := c.ownAddress(m.ChatID)
		ok = c.login.QueueRemoteEvent(&simplevent.Receipt{
			EventMeta: simplevent.EventMeta{
				Type: bridgev2.RemoteEventReadReceipt, PortalKey: MakePortalKey(m.ChatID, c.login.ID),
				Sender:    bridgev2.EventSender{IsFromMe: true, SenderLogin: c.login.ID, Sender: MakeUserID(own.AddressID)},
				Timestamp: UnixMicro(m.ReadThroughTime),
			},
			ReadUpTo: UnixMicro(m.ReadThroughTime),
		}).Success
	case "chatStatusAdded":
		c.absorb(nil, nil, m.Addresses)
		for _, a := range m.Added {
			if a.Status.ThreadTimestamp != 0 || a.Status.ChatID == "" {
				continue
			}
			c.absorb(nil, []roam.ChatStatus{a.Status}, nil)
			chat, err := c.chat(ctx, a.Status.ChatID)
			if err != nil || !listable(chat) {
				continue
			}
			ok = c.queueResync(chat) && ok
		}
	case "chatStatusRemoved":
		// Only a removal of the whole Chat removes it: one thread's goes
		// with its thread, and the Chat stays.
		for _, r := range m.Removed {
			if !r.AllForChat || r.ChatID == "" {
				continue
			}
			c.mu.Lock()
			delete(c.chats, r.ChatID)
			delete(c.statuses, r.ChatID)
			c.mu.Unlock()
			c.unsubscribe(r.ChatID)
			ok = c.login.QueueRemoteEvent(&simplevent.ChatDelete{
				EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventChatDelete, PortalKey: MakePortalKey(r.ChatID, c.login.ID)},
				OnlyForMe: true,
			}).Success && ok
		}
	case "addressUpdated":
		if m.Address == nil || m.Address.AddressID == "" {
			return true
		}
		c.absorb(nil, nil, []roam.Address{*m.Address})
		ghost, err := c.Main.br.GetGhostByID(ctx, MakeUserID(m.Address.AddressID))
		if err == nil && ghost != nil {
			ghost.UpdateInfo(ctx, c.userInfo(ctx, *m.Address))
		}
		if c.isSelf(m.Address.AddressID) {
			c.updateProfile(ctx)
		}
	}
	return ok
}

// reactionSync hands bridgev2 every reaction on one message, as a live
// stream gives them: the whole set, which replaces what it held.
func (c *RoamClient) reactionSync(ctx context.Context, mr roam.MessageReactions) {
	target := c.messageAt(ctx, mr.ChatID, mr.MessageTimestamp)
	if target == "" {
		return
	}
	c.login.QueueRemoteEvent(&simplevent.ReactionSync{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventReactionSync, PortalKey: MakePortalKey(mr.ChatID, c.login.ID),
		},
		TargetMessage: target,
		Reactions:     c.reactionData(mr),
	})
}

func (c *RoamClient) reactionData(mr roam.MessageReactions) *bridgev2.ReactionSyncData {
	data := &bridgev2.ReactionSyncData{Users: map[networkid.UserID]*bridgev2.ReactionSyncUser{}, HasAllUsers: true}
	for _, r := range c.backfillReactions(mr) {
		u := data.Users[r.Sender.Sender]
		if u == nil {
			u = &bridgev2.ReactionSyncUser{HasAllReactions: true}
			data.Users[r.Sender.Sender] = u
		}
		u.Reactions = append(u.Reactions, r)
	}
	return data
}

// backfillReactions lists one message's reactions, one per person and
// emoji: Roam keeps each emoji a person adds.
func (c *RoamClient) backfillReactions(mr roam.MessageReactions) []*bridgev2.BackfillReaction {
	var out []*bridgev2.BackfillReaction
	var learned map[string]string
	defer func() { c.learnEmoji(context.Background(), mr.ChatID, mr.MessageTimestamp, learned) }()
	for _, r := range mr.Reactions {
		emoji := r.ReactionData.EmojiText
		if emoji == "" {
			continue
		}
		// A custom emoji stays keyed by its emojiText; its code names its
		// picture in this Chat.
		if id := reactionFileID(r.ReactionData.Code, emoji); id != "" {
			if learned == nil {
				learned = map[string]string{}
			}
			learned[emoji] = id
		}
		for _, who := range r.Reactors {
			out = append(out, &bridgev2.BackfillReaction{
				Sender: c.sender(who.AddressID), EmojiID: networkid.EmojiID(emoji), Emoji: emoji,
			})
		}
	}
	return out
}

// typing passes on who is typing in a Chat, the account itself aside.
func (c *RoamClient) typing(chatID string, ind []roam.TypingIndicator) {
	for _, t := range ind {
		if t.AddressID == "" || c.isSelf(t.AddressID) {
			continue
		}
		c.login.QueueRemoteEvent(&simplevent.Typing{
			EventMeta: simplevent.EventMeta{
				Type: bridgev2.RemoteEventTyping, PortalKey: MakePortalKey(chatID, c.login.ID), Sender: c.sender(t.AddressID),
			},
			Timeout: typingTimeout,
		})
	}
}
