package core

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// lockedOut is stdout for a test whose lines are written by timers.
type lockedOut struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedOut) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// typingLines returns the typing lines written so far, as written.
func (l *lockedOut) typingLines() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var lines []string
	for _, line := range strings.Split(l.buf.String(), "\n") {
		if strings.HasPrefix(line, `{"live":"typing"`) {
			lines = append(lines, line)
		}
	}
	return lines
}

// typingWorld starts a signed-in fake account with stdout a test can read
// while timers write to it, and a typing window of w.
func typingWorld(t *testing.T, w time.Duration) (*Service, *slot, *lockedOut) {
	t.Helper()
	old := typingWindow
	typingWindow = w
	t.Cleanup(func() { typingWindow = old })
	dir, fake := signedIn(t)
	out := &lockedOut{}
	svc, err := New(dir, Build{Version: "test"}, protocol.NewWriter(out), nil, fake)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	sl := svc.slotFor("fake", fakeAccount)
	if sl == nil {
		t.Fatal("fixture: no slot for the fake account")
	}
	return svc, sl, out
}

// The line has exactly the agreed shape: live, network, account, at and
// data, with the Chat ID chats.list gives and the sender as messages give it.
func TestTypingLineShape(t *testing.T) {
	_, sl, out := typingWorld(t, time.Hour)
	before := time.Now().UnixMilli()
	sl.Typing(fakeOtherChat, "15555550123", true, 15*time.Second)
	lines := out.typingLines()
	if len(lines) != 1 {
		t.Fatalf("want one typing line, got %q", lines)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatal(err)
	}
	at, _ := got["at"].(float64)
	if int64(at) < before || int64(at) > time.Now().UnixMilli() {
		t.Errorf("at %v is not now", got["at"])
	}
	want := `{"live":"typing","network":"fake","account":"fake:15555550100","at":` + jsonNumber(got["at"]) +
		`,"data":{"chat":"` + otherChatID + `","sender":"15555550123","typing":true,"timeoutMs":15000}}`
	if lines[0] != want {
		t.Errorf("line\n got %s\nwant %s", lines[0], want)
	}
	if _, ok := got["seq"]; ok {
		t.Error("a typing line has a seq")
	}
	if _, ok := got["id"]; ok {
		t.Error("a typing line has an id")
	}
}

func jsonNumber(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// Typing is never written to the event journal: events.since and hello's
// seq do not move, and the journal holds no typing event.
func TestTypingIsNotJournaled(t *testing.T) {
	svc, sl, out := typingWorld(t, time.Hour)
	latest, err := svc.journal.Latest()
	if err != nil {
		t.Fatal(err)
	}
	sl.Typing(fakeOtherChat, "15555550123", true, 15*time.Second)
	sl.Typing(fakeOtherChat, "15555550124", true, 15*time.Second)
	if n := len(out.typingLines()); n != 2 {
		t.Fatalf("want two typing lines, got %d", n)
	}
	after, err := svc.journal.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if after != latest {
		t.Errorf("typing moved the journal from %d to %d", latest, after)
	}
	raw, _ := json.Marshal(map[string]any{"seq": 0})
	res, err := svc.Handle(context.Background(), "events.since", raw)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(res)
	if strings.Contains(string(b), "typing") {
		t.Errorf("events.since returned typing: %s", b)
	}
}

// A stop goes out as typing false with timeoutMs 0, whatever timeout came.
func TestTypingStopSaysFalse(t *testing.T) {
	_, sl, out := typingWorld(t, 0)
	sl.Typing(fakeOtherChat, "15555550123", true, 6*time.Second)
	sl.Typing(fakeOtherChat, "15555550123", false, 6*time.Second)
	lines := out.typingLines()
	if len(lines) != 2 {
		t.Fatalf("want two lines, got %q", lines)
	}
	if !strings.HasSuffix(lines[1], `"data":{"chat":"`+otherChatID+`","sender":"15555550123","typing":false,"timeoutMs":0}}`) {
		t.Errorf("stop line: %s", lines[1])
	}
}

// One sender in one Chat gets at most one line a window. A repeat within
// the window is dropped; a stop within it waits for the window and is not
// lost; another sender or Chat has its own window.
func TestTypingThrottle(t *testing.T) {
	const w = 150 * time.Millisecond
	_, sl, out := typingWorld(t, w)
	for range 5 {
		sl.Typing(fakeOtherChat, "15555550123", true, 5*time.Second)
	}
	sl.Typing(fakeOtherChat, "15555550124", true, 5*time.Second)
	sl.Typing(fakeOwnChat, "15555550123", true, 5*time.Second)
	if n := len(out.typingLines()); n != 3 {
		t.Fatalf("want one line per sender and Chat, got %d: %q", n, out.typingLines())
	}
	// The stop comes inside the window and waits for it.
	sl.Typing(fakeOtherChat, "15555550123", false, 0)
	if n := len(out.typingLines()); n != 3 {
		t.Fatalf("a stop inside the window went out at once: %q", out.typingLines())
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(out.typingLines()) < 4 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	lines := out.typingLines()
	if len(lines) != 4 || !strings.Contains(lines[3], `"sender":"15555550123","typing":false`) || !strings.Contains(lines[3], otherChatID) {
		t.Fatalf("the stop was lost or wrong: %q", lines)
	}
	// After the window a repeat passes again.
	time.Sleep(w + 20*time.Millisecond)
	sl.Typing(fakeOtherChat, "15555550123", true, 5*time.Second)
	if n := len(out.typingLines()); n != 5 {
		t.Fatalf("a notice after the window was dropped: %q", out.typingLines())
	}
}

// A change that is taken back inside the window sends nothing: typing, a
// stop and typing again leaves only the first line.
func TestTypingChangeTakenBackSendsNothing(t *testing.T) {
	const w = 100 * time.Millisecond
	_, sl, out := typingWorld(t, w)
	sl.Typing(fakeOtherChat, "15555550123", true, 5*time.Second)
	sl.Typing(fakeOtherChat, "15555550123", false, 0)
	sl.Typing(fakeOtherChat, "15555550123", true, 5*time.Second)
	time.Sleep(3 * w)
	if n := len(out.typingLines()); n != 1 {
		t.Fatalf("want only the first line, got %q", out.typingLines())
	}
}

// Typing while the account is not known is dropped, not held, and a closed
// slot sends no waiting stop.
func TestTypingWithoutAccountOrAfterCloseIsDropped(t *testing.T) {
	const w = 80 * time.Millisecond
	svc, sl, out := typingWorld(t, w)
	held := &slot{svc: svc, network: "fake", holding: true}
	held.Typing(fakeOtherChat, "15555550123", true, 5*time.Second)
	if len(held.held) != 0 || len(out.typingLines()) != 0 {
		t.Fatalf("typing without an account was held or sent: %d held, %q", len(held.held), out.typingLines())
	}
	sl.Typing(fakeOtherChat, "15555550123", true, 5*time.Second)
	sl.Typing(fakeOtherChat, "15555550123", false, 0)
	sl.typing.stop()
	time.Sleep(3 * w)
	if n := len(out.typingLines()); n != 1 {
		t.Fatalf("a stop waiting at close went out: %q", out.typingLines())
	}
}
