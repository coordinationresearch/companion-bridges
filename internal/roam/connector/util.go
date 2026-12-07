package connector

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"sync"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/safe"
)

func formatUUID(b [16]byte) string {
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// newUUID is a random (version 4) UUID, in lower case as Roam's are.
func newUUID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return formatUUID(b)
}

// newUUIDv7 is a time-ordered UUID, which Roam's clients make for each
// message they send.
func newUUIDv7(now time.Time) string {
	var b [16]byte
	rand.Read(b[:])
	var ms [8]byte
	binary.BigEndian.PutUint64(ms[:], uint64(now.UnixMilli()))
	copy(b[0:6], ms[2:8])
	b[6] = b[6]&0x0f | 0x70
	b[8] = b[8]&0x3f | 0x80
	return formatUUID(b)
}

// pacer spaces the starts of one account's list and history calls, as
// slackPacer does for Slack: Roam publishes no limit, so the bridge keeps
// to one call per gap, sustained. Calls may overlap when Roam answers
// slowly; only their starts are spaced. A call that gives up while it
// waits leaves the pace as it was.
type pacer struct {
	gap  time.Duration
	turn chan struct{}
	last time.Time
}

func newPacer(gap time.Duration) *pacer {
	p := &pacer{gap: gap, turn: make(chan struct{}, 1)}
	p.turn <- struct{}{}
	return p
}

func (p *pacer) wait(ctx context.Context) error {
	select {
	case <-p.turn:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { p.turn <- struct{}{} }()
	if wait := time.Until(p.last.Add(p.gap)); wait > 0 {
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		}
	}
	p.last = time.Now()
	return nil
}

// workQueue runs the socket's pushes in order, off the socket's reader:
// handling one can call Roam, whose answer the reader must be free to read.
type workQueue struct {
	mu    sync.Mutex
	items []func(context.Context)
	wake  chan struct{}
}

func newWorkQueue() *workQueue { return &workQueue{wake: make(chan struct{}, 1)} }

func (q *workQueue) add(fn func(context.Context)) {
	q.mu.Lock()
	q.items = append(q.items, fn)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *workQueue) run(ctx context.Context) {
	for {
		q.mu.Lock()
		items := q.items
		q.items = nil
		q.mu.Unlock()
		for _, fn := range items {
			if ctx.Err() != nil {
				return
			}
			func() {
				defer safe.Catch("a Roam event")
				fn(ctx)
			}()
		}
		if len(items) > 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-q.wake:
		}
	}
}

// mailbox is how far the account's push mailbox has come: its ID and the
// sequences seen past the highest one with none missing below it. The
// client keeps two, one for the pushes received and one for those handled.
type mailbox struct {
	mu      sync.Mutex
	id      string
	highest int64
	seen    map[int64]bool
}

// deliver records a sequence. It reports false for one already seen.
func (m *mailbox) deliver(id string, seq int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if id != "" && id != m.id {
		m.id, m.highest, m.seen = id, 0, nil
	}
	if seq <= m.highest || m.seen[seq] {
		return false
	}
	if m.seen == nil {
		m.seen = map[int64]bool{}
	}
	m.seen[seq] = true
	for m.seen[m.highest+1] {
		delete(m.seen, m.highest+1)
		m.highest++
	}
	return true
}

// gaps are the sequences missing below the highest one seen, which the
// next mailbox read asks again for (nackSequences), at most 100.
func (m *mailbox) gaps() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var top int64
	for s := range m.seen {
		top = max(top, s)
	}
	var out []int64
	for s := m.highest + 1; s < top && len(out) < 100; s++ {
		if !m.seen[s] {
			out = append(out, s)
		}
	}
	return out
}

// reset starts the mailbox over at id, with everything through highest
// already delivered.
func (m *mailbox) reset(id string, highest int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.id, m.highest, m.seen = id, highest, nil
}

// raise moves the mailbox past through, as delivered, when it is at id.
func (m *mailbox) raise(id string, through int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if id != m.id || through <= m.highest {
		return
	}
	m.highest = through
	for s := range m.seen {
		if s <= through {
			delete(m.seen, s)
		}
	}
	for m.seen[m.highest+1] {
		delete(m.seen, m.highest+1)
		m.highest++
	}
}

func (m *mailbox) state() (string, int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.id, m.highest
}
