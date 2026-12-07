package connector

import (
	"context"
	"sort"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
	"github.com/coordinationresearch/companion-bridges/internal/safe"
)

// Reactions and typing from others reach a client only through a Chat's
// live stream (GetChatMessagesAndSubscribe), never through the push
// mailbox. The bridge keeps a stream open on each Chat with a message in
// the last SubscribeWindow, at most Subscriptions of them, the most recent
// first. A new message in another recent Chat opens its stream and closes
// the least recent one past the cap. A stream's messages are left to the
// mailbox; only its reactions and typing are read.
type subscription struct {
	chatID string
	last   int64
	stream *roam.Stream
}

// resubscribe opens streams for the most recently active Chats, after a
// connect's Chat list. Connected starts each socket with no streams, as
// they end with the socket; one a live message opened since then stays.
func (c *RoamClient) resubscribe(ctx context.Context) {
	cutoff := time.Now().Add(-c.Main.Config.SubscribeWindow).UnixMicro()
	c.mu.Lock()
	var recent []roam.ChatStatus
	for _, st := range c.statuses {
		if st.LastMessageTime >= cutoff {
			recent = append(recent, st)
		}
	}
	c.mu.Unlock()
	sort.Slice(recent, func(i, j int) bool { return recent[i].LastMessageTime > recent[j].LastMessageTime })
	if len(recent) > c.Main.Config.Subscriptions {
		recent = recent[:c.Main.Config.Subscriptions]
	}
	for _, st := range recent {
		if ctx.Err() != nil {
			return
		}
		c.subscribe(ctx, st.ChatID, st.LastMessageTime)
	}
}

// touch notes a new message in a Chat, and opens its stream when the Chat
// has none.
func (c *RoamClient) touch(_ context.Context, chatID string, ts int64) {
	if ts < time.Now().Add(-c.Main.Config.SubscribeWindow).UnixMicro() {
		return
	}
	c.mu.Lock()
	ctx := c.connCtx
	if s, ok := c.subs[chatID]; ok {
		s.last = max(s.last, ts)
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	if ctx == nil || ctx.Err() != nil {
		return
	}
	go c.subscribe(ctx, chatID, ts)
}

// subscribe opens one Chat's stream, closing the least recent past the cap.
func (c *RoamClient) subscribe(ctx context.Context, chatID string, last int64) {
	c.mu.Lock()
	if _, ok := c.subs[chatID]; ok {
		c.mu.Unlock()
		return
	}
	var evict *subscription
	if len(c.subs) >= c.Main.Config.Subscriptions {
		for _, s := range c.subs {
			if evict == nil || s.last < evict.last {
				evict = s
			}
		}
		if evict != nil && evict.last >= last {
			c.mu.Unlock()
			return
		}
		if evict != nil {
			delete(c.subs, evict.chatID)
		}
	}
	sub := &subscription{chatID: chatID, last: last}
	c.subs[chatID] = sub
	c.mu.Unlock()
	if evict != nil && evict.stream != nil {
		evict.stream.Close()
	}
	if c.pace.wait(ctx) != nil {
		return
	}
	stream, err := c.api().Subscribe(ctx, chatID)
	if err != nil {
		c.mu.Lock()
		if c.subs[chatID] == sub {
			delete(c.subs, chatID)
		}
		c.mu.Unlock()
		return
	}
	c.mu.Lock()
	if c.subs[chatID] != sub {
		c.mu.Unlock()
		stream.Close()
		return
	}
	sub.stream = stream
	c.mu.Unlock()
	go c.readStream(ctx, sub)
}

func (c *RoamClient) unsubscribe(chatID string) {
	c.mu.Lock()
	sub := c.subs[chatID]
	delete(c.subs, chatID)
	c.mu.Unlock()
	if sub != nil && sub.stream != nil {
		sub.stream.Close()
	}
}

// Subscribed lists the Chats with a stream open, for tests.
func (c *RoamClient) Subscribed() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.subs))
	for id, s := range c.subs {
		if s.stream != nil {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

func (c *RoamClient) readStream(ctx context.Context, sub *subscription) {
	defer safe.Catch("a Roam stream")
	defer func() {
		c.mu.Lock()
		if c.subs[sub.chatID] == sub {
			delete(c.subs, sub.chatID)
		}
		c.mu.Unlock()
	}()
	for {
		raw, err := sub.stream.Next(ctx)
		if err != nil || raw == nil {
			return
		}
		up, err := roam.DecodeSubscribeUpdate(raw)
		if err != nil {
			continue
		}
		switch up.Kind {
		case "FirstPage", "ReactionUpdate":
			for _, r := range up.Reactions {
				r := r
				if r.ChatID == "" {
					r.ChatID = sub.chatID
				}
				c.queue.add(func(ctx context.Context) { c.reactionSync(ctx, r) })
			}
		case "TypingIndicatorUpdate":
			ind := up.TypingIndicators
			c.queue.add(func(context.Context) { c.typing(sub.chatID, ind) })
		}
	}
}
