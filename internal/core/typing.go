package core

import (
	"sync"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/safe"
)

// typingWindow is the least time between two typing lines for one sender in
// one Chat. Networks repeat a typing notice every few seconds while someone
// types, and some faster.
var typingWindow = time.Second

type typingKey struct{ chat, sender string }

// typingNote is one typing notice waiting for its window to pass.
type typingNote struct {
	typing  bool
	timeout time.Duration
	at      time.Time
}

// typingLast is the last typing line sent for one sender in one Chat.
type typingLast struct {
	sentAt time.Time
	typing bool
	// next is a change, typing to stopped or back, that came within the
	// window. It goes out when the window passes, so a stop is never lost
	// to the limit.
	next  *typingNote
	timer *time.Timer
}

// typingGate holds a slot's last typing line for each sender and Chat.
type typingGate struct {
	mu     sync.Mutex
	last   map[typingKey]*typingLast
	closed bool
}

// typingLine is a typing line's data.
type typingLine struct {
	Chat      string `json:"chat"`
	Sender    string `json:"sender"`
	Typing    bool   `json:"typing"`
	TimeoutMs int64  `json:"timeoutMs"`
}

// live writes a live line: never stored, so it has no seq and events.since
// never returns it.
func (s *Service) live(network, account, kind string, at time.Time, data any) {
	if s.out != nil {
		s.out.WriteJSON(protocol.Live{Live: kind, Network: network, Account: account, At: at.UnixMilli(), Data: data})
	}
}

// Typing implements Sink. It sends at most one line a second for each
// sender in each Chat: a repeat of the last line within the second is
// dropped, and a change waits for the second to pass. Typing while the
// slot's account is not known is dropped, not held: by the time the account
// is known it is stale.
func (sl *slot) Typing(chat, sender string, typing bool, timeout time.Duration) {
	defer safe.Catch("an event from the Network")
	if chat == "" || sender == "" {
		return
	}
	sl.mu.Lock()
	gone := sl.holding || sl.closed || sl.account == ""
	sl.mu.Unlock()
	if gone {
		return
	}
	if !typing || timeout < 0 {
		timeout = 0
	}
	note := typingNote{typing: typing, timeout: timeout, at: time.Now()}
	key := typingKey{chat, sender}
	g := &sl.typing
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	if g.last == nil {
		g.last = map[typingKey]*typingLast{}
	}
	l := g.last[key]
	now := note.at
	if l == nil || now.Sub(l.sentAt) >= typingWindow {
		if l != nil && l.timer != nil {
			l.timer.Stop()
		}
		g.prune(now)
		g.last[key] = &typingLast{sentAt: now, typing: typing}
		sl.writeTyping(key, note)
		return
	}
	switch {
	case typing == l.typing:
		// A repeat, or a change back before the change went out.
		if l.timer != nil {
			l.timer.Stop()
			l.timer, l.next = nil, nil
		}
	default:
		l.next = &note
		if l.timer == nil {
			l.timer = time.AfterFunc(l.sentAt.Add(typingWindow).Sub(now), func() { sl.flushTyping(key) })
		}
	}
}

// flushTyping sends the change that waited for its window to pass.
func (sl *slot) flushTyping(key typingKey) {
	defer safe.Catch("an event from the Network")
	g := &sl.typing
	g.mu.Lock()
	defer g.mu.Unlock()
	l := g.last[key]
	if g.closed || l == nil || l.next == nil {
		return
	}
	note := *l.next
	l.next, l.timer = nil, nil
	l.sentAt, l.typing = time.Now(), note.typing
	sl.writeTyping(key, note)
}

// writeTyping writes one typing line. The gate's lock is held, so two lines
// for one sender never pass each other.
func (sl *slot) writeTyping(key typingKey, note typingNote) {
	account := sl.accountName()
	if account == "" {
		return
	}
	sl.svc.live(sl.network, accountID(sl.network, account), "typing", note.at, typingLine{
		Chat: chatID(sl.network, account, key.chat), Sender: key.sender,
		Typing: note.typing, TimeoutMs: note.timeout.Milliseconds(),
	})
}

// prune forgets senders whose last line is older than the window and has
// nothing waiting, once the map holds more than a few.
func (g *typingGate) prune(now time.Time) {
	if len(g.last) < 64 {
		return
	}
	for key, l := range g.last {
		if l.timer == nil && now.Sub(l.sentAt) >= typingWindow {
			delete(g.last, key)
		}
	}
}

// stop sends nothing more, and drops every change still waiting.
func (g *typingGate) stop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	for _, l := range g.last {
		if l.timer != nil {
			l.timer.Stop()
		}
	}
	g.last = nil
}
