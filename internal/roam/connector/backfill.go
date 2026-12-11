package connector

import (
	"cmp"
	"context"
	"sort"
	"strconv"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// maxCatchupPages bounds a catch-up after a time away, at the pace,
// against a server that never says it reached the newest message.
const maxCatchupPages = 500

// FetchMessages reads one page of a Chat's history, or of a thread's.
//
// Forward with no anchor is a new Chat's newest page. Forward with an
// anchor catches up from it, a page at a time, to the newest message.
// Backward reads the page before the cursor, or before the oldest message
// bridgev2 holds, and has more until Roam says the page holds the first
// message. Every call waits its turn at the account's pace.
func (c *RoamClient) FetchMessages(ctx context.Context, p bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	chatID := string(p.Portal.ID)
	req := roam.GetChatMessagesRequest{ChatID: chatID, Direction: roam.DirectionBefore}
	if p.ThreadRoot != "" {
		// In a batch of history, bridgev2 asks for a thread before it has
		// stored the thread's first message, which it gives as the anchor.
		root := p.AnchorMessage
		if root == nil || root.ID != p.ThreadRoot {
			var err error
			root, err = c.Main.br.DB.Message.GetFirstPartByID(ctx, p.Portal.Receiver, p.ThreadRoot)
			if err != nil || root == nil {
				return &bridgev2.FetchMessagesResponse{}, nil
			}
		}
		req.ThreadTimestamp, _ = c.timestampOf(root)
		if req.ThreadTimestamp == 0 {
			return &bridgev2.FetchMessagesResponse{}, nil
		}
	}
	var anchor int64
	if p.AnchorMessage != nil {
		anchor, _ = c.timestampOf(p.AnchorMessage)
	}
	if p.Forward {
		return c.fetchForward(ctx, p, req, anchor)
	}
	if p.Cursor != "" {
		if ts, err := strconv.ParseInt(string(p.Cursor), 10, 64); err == nil {
			anchor = ts
		}
	}
	req.Timestamp = anchor
	resp, err := c.page(ctx, req)
	if err != nil {
		return nil, err
	}
	// The cursor moves by the page as Roam gave it, removals included: a
	// page of nothing but removals still has history before it.
	msgs := inRange(resp.Messages, func(ts int64) bool { return anchor == 0 || ts < anchor })
	out := &bridgev2.FetchMessagesResponse{Forward: false}
	out.Messages = c.backfillMessages(ctx, p, resp, live(msgs))
	if len(msgs) > 0 {
		out.Cursor = networkid.PaginationCursor(strconv.FormatInt(msgs[0].Timestamp, 10))
		out.HasMore = !resp.ReachedFirst()
	}
	return out, nil
}

func (c *RoamClient) fetchForward(ctx context.Context, p bridgev2.FetchMessagesParams, req roam.GetChatMessagesRequest, anchor int64) (*bridgev2.FetchMessagesResponse, error) {
	out := &bridgev2.FetchMessagesResponse{Forward: true}
	if anchor == 0 {
		resp, err := c.page(ctx, req)
		if err != nil {
			return nil, err
		}
		msgs := inRange(resp.Messages, func(int64) bool { return true })
		out.Messages = c.backfillMessages(ctx, p, resp, live(msgs))
		out.HasMore = len(msgs) > 0 && !resp.ReachedFirst()
		c.readState(p, out)
		return out, nil
	}
	// A Chat's whole gap comes in this one call, past Count: bridgev2 asks
	// once per resync, live messages wait behind it, and after it bridgev2
	// keeps nothing older than its newest message, so a gap left now
	// stays. A thread's first fetch keeps to Count, the replies a run of
	// history brings in with the thread, so a busy thread does not hold
	// its Chat. A page that fails is asked again; one that keeps failing
	// ends the catch-up with what came.
	limit := 0
	if p.ThreadRoot != "" {
		limit = p.Count
	}
	req.Direction = roam.DirectionOnOrAfter
	from := anchor
	for page := 0; page < maxCatchupPages; page++ {
		req.Timestamp = from
		var resp *roam.GetChatMessagesResponse
		err := c.tries(ctx, func() (err error) {
			resp, err = c.api().GetChatMessages(ctx, req)
			return err
		})
		if err != nil {
			if len(out.Messages) > 0 {
				c.login.Log.Debug().Int("page", page).Msg("roam catch-up ended early")
				break
			}
			return nil, err
		}
		c.absorbPage(resp)
		msgs := inRange(resp.Messages, func(ts int64) bool { return ts > from })
		out.Messages = append(out.Messages, c.backfillMessages(ctx, p, resp, live(msgs))...)
		if limit > 0 && len(out.Messages) >= limit {
			out.Messages = out.Messages[:limit]
			break
		}
		if len(msgs) == 0 || resp.TimestampRange.End.Edge == "last" {
			break
		}
		from = msgs[len(msgs)-1].Timestamp
	}
	c.readState(p, out)
	return out, nil
}

// readState marks forward history read as far as Roam says the account
// has read the Chat.
func (c *RoamClient) readState(p bridgev2.FetchMessagesParams, out *bridgev2.FetchMessagesResponse) {
	if p.ThreadRoot != "" {
		return
	}
	st, ok := c.status(string(p.Portal.ID))
	if !ok {
		return
	}
	if !st.Unread() {
		out.MarkRead = true
		return
	}
	out.ReadUpTo = UnixMicro(st.ClientReadThrough)
}

func (c *RoamClient) page(ctx context.Context, req roam.GetChatMessagesRequest) (*roam.GetChatMessagesResponse, error) {
	if err := c.pace.wait(ctx); err != nil {
		return nil, err
	}
	resp, err := c.api().GetChatMessages(ctx, req)
	if err != nil {
		return nil, err
	}
	c.absorbPage(resp)
	return resp, nil
}

func (c *RoamClient) absorbPage(resp *roam.GetChatMessagesResponse) {
	c.absorb(nil, nil, resp.ExtraAddresses)
	c.absorbThreads(resp.ThreadSummaries)
}

// inRange sorts a page oldest first and keeps the messages within the
// range, removals among them, which paging goes by.
func inRange(msgs []roam.Message, in func(ts int64) bool) []roam.Message {
	out := make([]roam.Message, 0, len(msgs))
	for _, m := range msgs {
		if m.Timestamp == 0 || !in(m.Timestamp) {
			continue
		}
		out = append(out, m)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Timestamp < out[j].Timestamp })
	return out
}

// live leaves out removed messages, which bridgev2 is never handed.
func live(msgs []roam.Message) []roam.Message {
	out := make([]roam.Message, 0, len(msgs))
	for _, m := range msgs {
		if m.Content.ContentType != roam.ContentDeleted {
			out = append(out, m)
		}
	}
	return out
}

// pageReactions is a history page's reactions by their message's time.
// The page names its Chat, and a reaction in it may not: that one gets the
// page's.
func pageReactions(chat string, list []roam.MessageReactions) map[int64]roam.MessageReactions {
	out := map[int64]roam.MessageReactions{}
	for _, r := range list {
		if r.ChatID == "" {
			r.ChatID = chat
		}
		out[r.MessageTimestamp] = r
	}
	return out
}

func (c *RoamClient) backfillMessages(ctx context.Context, p bridgev2.FetchMessagesParams, resp *roam.GetChatMessagesResponse, msgs []roam.Message) []*bridgev2.BackfillMessage {
	c.prefetchItems(ctx, itemIDs(msgs))
	reactions := pageReactions(cmp.Or(resp.ChatID, string(p.Portal.ID)), resp.Reactions)
	// A page's own messages are found by timestamp before bridgev2 has
	// saved them, so a thread reply in the same page finds its root.
	for _, m := range msgs {
		c.remember(m.ChatID, m.Timestamp, MakeMessageID(m.MessageID))
	}
	out := make([]*bridgev2.BackfillMessage, 0, len(msgs))
	for _, m := range msgs {
		if m.ChatID == "" {
			m.ChatID = string(p.Portal.ID)
		}
		if m.ThreadTimestamp == 0 {
			m.ThreadTimestamp = resp.ThreadTimestamp
		}
		conv, err := c.convertMessage(ctx, p.Portal, nil, m)
		if err != nil {
			continue
		}
		bm := &bridgev2.BackfillMessage{
			ConvertedMessage: conv, Sender: c.sender(m.AddressID),
			ID: MakeMessageID(m.MessageID), Timestamp: UnixMicro(m.Timestamp),
		}
		if r, ok := reactions[m.Timestamp]; ok {
			bm.Reactions = c.backfillReactions(r)
		}
		if p.ThreadRoot == "" && m.ThreadTimestamp == 0 && c.hasThread(m.ChatID, m.Timestamp) {
			bm.ShouldBackfillThread = true
		}
		out = append(out, bm)
	}
	return out
}
