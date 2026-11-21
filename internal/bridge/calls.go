package bridge

import (
	"fmt"
	"sort"
	"strings"
	"sync"
)

// tally counts what bridgev2 asked of the stand-in, by name. A name is a
// method of the stand-in, a Matrix event type, or a fixed word for what the
// stand-in did with an event. It is never a Chat, a person or a message, so
// the counts are safe on stderr.
type tally struct {
	mu      sync.Mutex
	n       map[string]int
	changed bool
}

func (t *tally) add(name string, by int) {
	if by == 0 {
		return
	}
	t.mu.Lock()
	if t.n == nil {
		t.n = map[string]int{}
	}
	t.n[name] += by
	t.changed = true
	t.mu.Unlock()
}

func (t *tally) hit(name string) { t.add(name, 1) }

// line returns every count so far as "name=count" pairs in name order, and
// whether any count changed since the last call.
func (t *tally) line() (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	changed := t.changed
	t.changed = false
	names := make([]string, 0, len(t.n))
	for name := range t.n {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		parts = append(parts, fmt.Sprintf("%s=%d", name, t.n[name]))
	}
	return strings.Join(parts, ", "), changed
}
