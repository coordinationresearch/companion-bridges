package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/png"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Fixture IDs. The 555 numbers are not real.
const (
	fakeAccount   = "15555550100"
	fakeOwnChat   = "15555550100@fake"
	fakeOtherChat = "15555550123@fake"
)

// fakeNet is a Network with no network behind it.
type fakeNet struct {
	mu    sync.Mutex
	calls []string
	// pressed is each Send's Outgoing.Pressed, in order.
	pressed  []bool
	sendErr  error
	panicNow bool
	// blockMarker makes the write of a finished sign-in's marker file fail.
	blockMarker bool
	// failStore closes the account's store just after the Network takes a
	// send, so the message cannot be recorded.
	failStore bool
	// reachedStart is what the Network says about every Chat's history.
	reachedStart bool
	steps        chan *Step
	// targets holds the message and part each kind of write last named.
	targets map[string]string
	// openGate, when set, holds every Open until it closes.
	openGate chan struct{}
	// closeGate, when set, holds the Close of every Session in a folder that
	// has a file named "hangs".
	closeGate chan struct{}
	// logoutGate, when set, holds the next Logout until it closes, after
	// sending on logoutEntered.
	logoutGate, logoutEntered chan struct{}
	// profile is what every signed-in Session gives as its account's own
	// profile. Zero gives none.
	profile Profile
	// pictures is each user's picture as the Network gives it, by user ID.
	pictures map[string]string
	// emoji is each custom emoji's name and picture URI, by reaction key.
	emoji map[string][2]string
	// replyRoot, when set, is the message the Network says it put a reply
	// under, as Slack puts one under its thread's first message.
	replyRoot string
	// noReply, when set, has the Network send a reply as no reply.
	noReply bool
	// several makes the Network keep every reaction the account adds to a
	// message, as Slack does, and unreacted is the bridge handle of the
	// reaction an unreact says it took back.
	several   bool
	unreacted string
	// unreactEmoji is the emoji the last unreact named, "" for none.
	unreactEmoji string
	// custom makes the Network take custom emoji in reactions, as Slack
	// does; it knows the keys in emoji.
	custom bool
	// named makes the Network key its custom emoji by name, ":name:", as
	// Roam does, where without it they are links, as on Slack.
	named bool
	// emojiChat, when it holds a key, is the one Chat the Network knows
	// that custom emoji's picture in.
	emojiChat map[string]string
	// emojiErr, when set, is the error the custom emoji lookup fails with.
	emojiErr error
	// onEdit, when set, runs as the Network takes an edit, before it answers.
	onEdit func()
	// logoutErr is what every Logout answers, and logoutPanics makes one
	// panic instead.
	logoutErr    error
	logoutPanics bool
	// authorized is what every Session's LoginAuthorized answers.
	authorized bool
}

func newFake() *fakeNet { return &fakeNet{steps: make(chan *Step, 4), targets: map[string]string{}} }

// target records which message and part a write named at the Network.
func (f *fakeNet) target(call string, m *store.Message) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if m == nil {
		f.targets[call] = ""
		return
	}
	f.targets[call] = m.ID + "/" + m.Part
}

func (f *fakeNet) targeted(call string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.targets[call]
}

func (f *fakeNet) Name() string  { return "fake" }
func (f *fakeNet) Flows() []Flow { return []Flow{{ID: "qr", Name: "QR"}} }

func (f *fakeNet) called(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

func (f *fakeNet) note(call string) {
	f.mu.Lock()
	f.calls = append(f.calls, call)
	f.mu.Unlock()
}

type fakeSess struct {
	net     *fakeNet
	dir     string
	st      *store.Store
	sink    Sink
	account string
}

// The fake keeps its sign-in in one file, as a real Network keeps bridge.db.
func (f *fakeNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	f.note("open")
	if f.openGate != nil {
		<-f.openGate
	}
	if _, err := os.Stat(filepath.Join(dir, "broken")); err == nil {
		return nil, errors.New("this folder does not open")
	}
	s := &fakeSess{net: f, dir: dir, st: st, sink: sink}
	if b, err := os.ReadFile(filepath.Join(dir, "bridge.db")); err == nil {
		s.account = strings.TrimSpace(string(b))
		sink.State(StateConnected, "")
	}
	return s, nil
}

// HoldsSignIn answers for the one file Open reads.
func (f *fakeNet) HoldsSignIn(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "bridge.db"))
	return !errors.Is(err, fs.ErrNotExist)
}

// OpenKept gives a folder with kept history the fake's Handle rule, and the
// files a test put in its files folder under a message's ID.
func (f *fakeNet) OpenKept(ctx context.Context, dir string, st *store.Store, account string) (Session, error) {
	f.note("open kept")
	return &KeptSession{
		Name:     account,
		HandleOf: (&fakeSess{}).Handle,
		StoredFile: func(m store.Message, files string) string {
			path := filepath.Join(files, m.ID)
			if _, err := os.Stat(path); err != nil {
				return ""
			}
			return path
		},
	}, nil
}

func (s *fakeSess) Account() string { return s.account }
func (s *fakeSess) OwnChats() []string {
	if s.account == "" {
		return nil
	}
	return []string{fakeOwnChat}
}
func (s *fakeSess) IsOwnChat(chat string) bool { return s.account != "" && chat == fakeOwnChat }

func (s *fakeSess) LoginStart(ctx context.Context, flow string) (*Step, error) {
	if flow != "qr" {
		return nil, errors.New("unknown flow")
	}
	return &Step{Type: StepQR, QR: "fake-code-1", ExpiresAt: time.Now().Add(time.Minute).UnixMilli(), Waits: true}, nil
}

func (s *fakeSess) LoginWait(ctx context.Context) (*Step, error) {
	select {
	case step := <-s.net.steps:
		if step.Type == StepComplete {
			s.account = step.Account
			if err := os.WriteFile(filepath.Join(s.dir, "bridge.db"), []byte(step.Account), 0o600); err != nil {
				return nil, err
			}
			if s.net.blockMarker {
				// A folder where the marker file goes makes its write fail.
				os.Mkdir(filepath.Join(s.dir, markerFile), 0o700)
			}
		}
		return step, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *fakeSess) LoginSubmit(ctx context.Context, fields map[string]string) (*Step, error) {
	return nil, errors.New("no input steps")
}

// LoginAuthorized implements LoginAuthorizer as the fake Network is set.
func (s *fakeSess) LoginAuthorized() bool {
	s.net.mu.Lock()
	defer s.net.mu.Unlock()
	return s.net.authorized
}
func (s *fakeSess) LoginCancel() { s.net.note("cancel") }
func (s *fakeSess) Logout(ctx context.Context) error {
	s.net.note("logout")
	if _, err := os.Stat(filepath.Join(s.dir, markerFile)); err == nil && strings.HasPrefix(filepath.Base(s.dir), pendingPrefix) {
		// A stop here would leave a sign-in marked complete whose device is
		// signed out.
		s.net.note("marked sign-in signed out")
	}
	s.net.mu.Lock()
	gate, entered := s.net.logoutGate, s.net.logoutEntered
	s.net.logoutGate = nil
	err, panics := s.net.logoutErr, s.net.logoutPanics
	s.net.mu.Unlock()
	if gate != nil {
		entered <- struct{}{}
		<-gate
	}
	if panics {
		panic("the sign-out died here")
	}
	return err
}

func (s *fakeSess) Send(ctx context.Context, chat string, out Outgoing) (*Sent, error) {
	s.net.note("send " + chat)
	s.net.mu.Lock()
	s.net.pressed = append(s.net.pressed, out.Pressed)
	s.net.mu.Unlock()
	s.net.target("reply", out.ReplyTo)
	if s.net.panicNow {
		panic("the process died here")
	}
	if s.net.sendErr != nil {
		return nil, s.net.sendErr
	}
	if s.net.failStore {
		s.st.Close() // every later call to the store fails
	}
	sent := &Sent{ID: chat + ":" + fakeAccount + ":3EB0FAKE", Ref: "$ref-1", Sender: fakeAccount, TS: time.Now().UnixMilli()}
	if out.ReplyTo != nil {
		sent.ReplyTo, sent.NoReply = s.net.replyRoot, s.net.noReply
	}
	if out.FilePath != "" {
		sent.FileURI, sent.Width, sent.Height = "fixture:sent", 3, 2
	}
	return sent, nil
}

func (s *fakeSess) React(ctx context.Context, chat string, target store.Message, emoji string) (string, error) {
	s.net.note("react " + chat)
	s.net.target("react", &target)
	return "$react-" + emoji, nil
}
func (s *fakeSess) Unreact(ctx context.Context, chat string, target store.Message, emoji string) (string, error) {
	s.net.note("unreact " + chat)
	s.net.target("unreact", &target)
	s.net.mu.Lock()
	defer s.net.mu.Unlock()
	s.net.unreactEmoji = emoji
	return s.net.unreacted, nil
}

// TakesCustomEmoji and KnowsCustomEmoji implement CustomEmoji as the fake
// Network is set: it takes custom emoji with custom, and knows the keys in
// emoji.
func (s *fakeSess) TakesCustomEmoji() bool {
	s.net.mu.Lock()
	defer s.net.mu.Unlock()
	return s.net.custom
}
func (s *fakeSess) OwnsCustomEmoji(key string) bool {
	s.net.mu.Lock()
	defer s.net.mu.Unlock()
	if s.net.named {
		return IsNamedEmojiKey(key)
	}
	return IsCustomEmojiKey(key) && !strings.Contains(key, "elsewhere")
}
func (s *fakeSess) KnowsCustomEmoji(_ context.Context, chat, key string) (bool, error) {
	s.net.mu.Lock()
	defer s.net.mu.Unlock()
	if s.net.emojiErr != nil {
		return false, s.net.emojiErr
	}
	_, ok := s.net.emoji[key]
	if in, only := s.net.emojiChat[key]; only && in != chat {
		ok = false
	}
	return s.net.custom && ok, nil
}

// KeepsSeveralReactions implements SeveralReactions as the fake Network is set.
func (s *fakeSess) KeepsSeveralReactions() bool {
	s.net.mu.Lock()
	defer s.net.mu.Unlock()
	return s.net.several
}
func (s *fakeSess) MarkRead(ctx context.Context, chat string, upTo *store.Message, cutoff bool) error {
	s.net.note("read " + chat)
	if cutoff {
		s.net.note("cutoff " + chat)
	}
	s.net.target("read", upTo)
	return nil
}
func (s *fakeSess) FetchOlder(ctx context.Context, chat string) error { return nil }
func (s *fakeSess) ReachedStart(ctx context.Context, chat string) bool {
	s.net.mu.Lock()
	defer s.net.mu.Unlock()
	return s.net.reachedStart
}

// The fake Network's rule: an ID of digits only is a phone number.
func (s *fakeSess) Handle(user string) Handle {
	for _, r := range user {
		if r < '0' || r > '9' {
			return NetworkIDHandle(user)
		}
	}
	return Handle{Kind: HandlePhone, Value: "+" + user}
}

// Profile gives the fake Network's profile once the account has signed in.
func (s *fakeSess) Profile(ctx context.Context) Profile {
	if s.account == "" {
		return Profile{}
	}
	s.net.mu.Lock()
	defer s.net.mu.Unlock()
	return s.net.profile
}

// MemberAvatar gives the fake Network's picture for a user.
func (s *fakeSess) MemberAvatar(ctx context.Context, user string) string {
	s.net.mu.Lock()
	defer s.net.mu.Unlock()
	return s.net.pictures[user]
}

// ReactionPicture gives the fake Network's custom emoji for a key.
func (s *fakeSess) ReactionPicture(ctx context.Context, chat, key string) (string, string) {
	s.net.mu.Lock()
	defer s.net.mu.Unlock()
	e := s.net.emoji[key]
	return e[0], e[1]
}

// The fake Network holds a file for every URI that starts "fixture:".
func (s *fakeSess) File(ctx context.Context, m store.Message, dir string) (string, error) {
	if m.File == nil || !strings.HasPrefix(m.File.URI, "fixture:") {
		return "", errors.New("no files")
	}
	path := filepath.Join(dir, "fetched")
	if err := os.WriteFile(path, []byte("\x89PNG\r\n\x1a\nfixture"), 0o600); err != nil {
		return "", err
	}
	return path, nil
}
func (s *fakeSess) Close() {
	s.net.note("close")
	// A folder with a file named "hangs" holds a Session whose stop does not
	// end until closeGate closes.
	if _, err := os.Stat(filepath.Join(s.dir, "hangs")); err == nil && s.net.closeGate != nil {
		<-s.net.closeGate
	}
	s.net.note("stopped")
}

// ---------- helpers ----------

type harness struct {
	t    *testing.T
	dir  string
	fake *fakeNet
	svc  *Service
	out  *bytes.Buffer
}

func start(t *testing.T, dir string, fake *fakeNet) *harness {
	t.Helper()
	out := &bytes.Buffer{}
	svc, err := New(dir, Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(out), nil, fake)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	return &harness{t: t, dir: dir, fake: fake, svc: svc, out: out}
}

func (h *harness) call(method string, params any) (map[string]any, string) {
	h.t.Helper()
	raw, _ := json.Marshal(params)
	result, err := h.svc.Handle(context.Background(), method, raw)
	if err != nil {
		return nil, protocol.CodeOf(err)
	}
	b, _ := json.Marshal(result)
	out := map[string]any{}
	if err := json.Unmarshal(b, &out); err != nil {
		h.t.Fatalf("%s result is not an object: %s", method, b)
	}
	return out, ""
}

func (h *harness) ok(method string, params any) map[string]any {
	h.t.Helper()
	out, code := h.call(method, params)
	if code != "" {
		h.t.Fatalf("%s failed with %s", method, code)
	}
	return out
}

// signedIn makes a data folder that already holds one fake account.
func signedIn(t *testing.T) (string, *fakeNet) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	account := filepath.Join(dir, "fake", fakeAccount)
	if err := os.MkdirAll(account, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(account, "bridge.db"), []byte(fakeAccount), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir, newFake()
}

const (
	ownChatID   = "fake##" + fakeAccount + "##" + fakeOwnChat
	otherChatID = "fake##" + fakeAccount + "##" + fakeOtherChat
	accountKey  = "fake:" + fakeAccount
)

// ---------- tests ----------

func TestHelloAndAccounts(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	hello := h.ok("hello", nil)
	if hello["protocol"].(float64) != protocol.Version || hello["commit"] != "abc" {
		t.Errorf("hello: %v", hello)
	}
	nets := hello["networks"].([]any)
	if len(nets) != 1 || nets[0].(map[string]any)["writes"] != "own_chat_only" {
		t.Errorf("networks: %v", nets)
	}
	accounts := h.ok("accounts", nil)["accounts"].([]any)
	if len(accounts) != 1 {
		t.Fatalf("accounts: %v", accounts)
	}
	a := accounts[0].(map[string]any)
	if a["id"] != accountKey || a["state"] != StateConnected || a["own_chat"] != ownChatID {
		t.Errorf("account: %v", a)
	}
}

func TestWritesGoOnlyToTheOwnChat(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	for method, params := range map[string]map[string]any{
		"send":     {"chat": otherChatID, "key": "k1", "text": "hello"},
		"react":    {"chat": otherChatID, "key": "k2", "message": "m", "emoji": "👍"},
		"markRead": {"chat": otherChatID, "key": "k3"},
	} {
		if _, code := h.call(method, params); code != protocol.CodeNotOwnChat {
			t.Errorf("%s to another Chat: want %s, got %q", method, protocol.CodeNotOwnChat, code)
		}
	}
	// A file is a send, so it passes the same gate.
	if _, code := h.call("send", map[string]any{"chat": otherChatID, "key": "k4", "file": map[string]any{"path": "/dev/null"}}); code != protocol.CodeNotOwnChat {
		t.Errorf("file to another Chat: got %q", code)
	}
	if n := fake.called("send") + fake.called("react") + fake.called("read"); n != 0 {
		t.Fatalf("the Network was called %d times for refused writes: %v", n, fake.calls)
	}
	for _, key := range []string{"k1", "k2", "k3", "k4"} {
		if st := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); st["status"] != StatusNeverStarted {
			t.Errorf("refused key %s was recorded: %v", key, st)
		}
	}
	// The own Chat passes.
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "k5", "text": "note to self"}); st["status"] != StatusDone {
		t.Errorf("own Chat send: %v", st)
	}
	if fake.called("send "+fakeOwnChat) != 1 {
		t.Errorf("own Chat send did not reach the Network once: %v", fake.calls)
	}
}

func TestOneKeySendsOnce(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	params := map[string]any{"chat": ownChatID, "key": "same", "text": "once"}
	first := h.ok("send", params)
	second := h.ok("send", params)
	if first["status"] != StatusDone || second["status"] != StatusDone {
		t.Fatalf("statuses: %v %v", first, second)
	}
	if fake.called("send") != 1 {
		t.Fatalf("one key reached the Network %d times", fake.called("send"))
	}
	if _, code := h.call("react", map[string]any{"chat": ownChatID, "key": "same", "message": "m", "emoji": "👍"}); code != protocol.CodeKeyReused {
		t.Errorf("a key reused for another method: got %q", code)
	}
	if _, code := h.call("send", map[string]any{"chat": ownChatID, "text": "no key"}); code != protocol.CodeKeyRequired {
		t.Errorf("a write without a key: got %q", code)
	}
	// The sending device gets no echo, so the program stores its own send.
	page := h.ok("messages.page", map[string]any{"chat": ownChatID})["messages"].([]any)
	if len(page) != 1 || page[0].(map[string]any)["text"] != "once" || page[0].(map[string]any)["from_me"] != true {
		t.Errorf("own send was not stored once: %v", page)
	}
}

// A send the Network took is done even when its row could not be written.
// The answer says so with stored: false, on the first call and on every
// later call with the same key, and the key still never sends again.
func TestSendThatCouldNotBeStoredSaysSo(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	stored := h.ok("send", map[string]any{"chat": ownChatID, "key": "kept", "text": "x"})
	if _, has := stored["result"].(map[string]any)["stored"]; stored["status"] != StatusDone || has {
		t.Fatalf("a send that was stored: %v", stored)
	}
	fake.failStore = true
	params := map[string]any{"chat": ownChatID, "key": "lost", "text": "x"}
	for i, st := range []map[string]any{h.ok("send", params), h.ok("send", params), h.ok("send.status", map[string]any{"account": accountKey, "key": "lost"})} {
		result, _ := st["result"].(map[string]any)
		if st["status"] != StatusDone || result == nil || result["stored"] != false || result["message"] == nil {
			t.Errorf("answer %d for a send that was not stored: %v", i, st)
		}
	}
	if n := fake.called("send"); n != 2 {
		t.Errorf("two keys reached the Network %d times", n)
	}
}

func TestSureFailureIsNotDoneAndOtherFailuresAreUnsure(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	fake.sendErr = NotSent(errors.New("refused"))
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "sure", "text": "x"}); st["status"] != StatusNotDone {
		t.Errorf("sure failure: %v", st)
	}
	fake.sendErr = errors.New("timed out")
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "maybe", "text": "x"}); st["status"] != StatusUnsure {
		t.Errorf("unknown outcome: %v", st)
	}
	fake.sendErr = nil
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "maybe", "text": "x"}); st["status"] != StatusUnsure {
		t.Errorf("an unsure key must not run again: %v", st)
	}
	if fake.called("send") != 2 {
		t.Errorf("want 2 Network calls, got %d", fake.called("send"))
	}
}

func TestWriteKeySurvivesACrash(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	if st := h.ok("send.status", map[string]any{"account": accountKey, "key": "crash"}); st["status"] != StatusNeverStarted {
		t.Fatalf("before: %v", st)
	}
	// The process dies inside the Network call: the key is stored as
	// started and no outcome ever is.
	fake.panicNow = true
	func() {
		defer func() { recover() }()
		h.call("send", map[string]any{"chat": ownChatID, "key": "crash", "text": "did this go?"})
	}()
	h.svc.Close()

	fake2 := newFake()
	h2 := start(t, dir, fake2)
	defer h2.svc.Close()
	if st := h2.ok("send.status", map[string]any{"account": accountKey, "key": "crash"}); st["status"] != StatusUnsure {
		t.Fatalf("after the crash: %v", st)
	}
	if st := h2.ok("send", map[string]any{"chat": ownChatID, "key": "crash", "text": "did this go?"}); st["status"] != StatusUnsure {
		t.Fatalf("retry after the crash: %v", st)
	}
	if n := fake2.called("send"); n != 0 {
		t.Fatalf("the retry reached the Network: %v", fake2.calls)
	}
	// A finished key reads as done after a restart too.
	if st := h2.ok("send", map[string]any{"chat": ownChatID, "key": "fine", "text": "ok"}); st["status"] != StatusDone {
		t.Fatalf("send: %v", st)
	}
	h2.svc.Close()
	h3 := start(t, dir, newFake())
	defer h3.svc.Close()
	st := h3.ok("send.status", map[string]any{"account": accountKey, "key": "fine"})
	if st["status"] != StatusDone || st["result"] == nil {
		t.Fatalf("done key after restart: %v", st)
	}
}

func TestEventsReplayAndSeqOnlyGrows(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	for i, key := range []string{"a", "b", "c"} {
		if st := h.ok("send", map[string]any{"chat": ownChatID, "key": key, "text": "n"}); st["status"] != StatusDone {
			t.Fatalf("send %d: %v", i, st)
		}
	}
	all := h.ok("events.since", map[string]any{"seq": 0})
	events := all["events"].([]any)
	if len(events) < 4 {
		t.Fatalf("want the account state and 3 messages, got %d", len(events))
	}
	var last float64
	for _, e := range events {
		ev := e.(map[string]any)
		seq := ev["seq"].(float64)
		if seq <= last {
			t.Fatalf("seq went from %v to %v", last, seq)
		}
		last = seq
		if ev["event"] == "accounts.ready" {
			continue // about every account, so it names none
		}
		if ev["network"] != "fake" || ev["account"] != accountKey {
			t.Errorf("event without its network and account: %v", ev)
		}
	}
	if all["latest"].(float64) != last || all["gap"] != false {
		t.Errorf("latest %v, last %v, gap %v", all["latest"], last, all["gap"])
	}
	// The same lines went to stdout, in the same order.
	lines := strings.Split(strings.TrimSpace(h.out.String()), "\n")
	if len(lines) != len(events) {
		t.Errorf("stdout carried %d events, the journal %d", len(lines), len(events))
	}
	mid := events[1].(map[string]any)["seq"].(float64)
	tail := h.ok("events.since", map[string]any{"seq": mid})["events"].([]any)
	if len(tail) != len(events)-2 || tail[0].(map[string]any)["seq"].(float64) != mid+1 {
		t.Errorf("replay after %v gave %d events", mid, len(tail))
	}
	h.svc.Close()

	// After a restart the seq carries on above the old ones, and the old
	// events can still be replayed.
	h2 := start(t, dir, newFake())
	defer h2.svc.Close()
	h2.ok("send", map[string]any{"chat": ownChatID, "key": "d", "text": "n"})
	again := h2.ok("events.since", map[string]any{"seq": last})["events"].([]any)
	if len(again) == 0 {
		t.Fatal("no events after a restart")
	}
	for _, e := range again {
		if seq := e.(map[string]any)["seq"].(float64); seq <= last {
			t.Fatalf("seq %v after a restart is not above %v", seq, last)
		}
	}
	if h2.ok("hello", nil)["seq"].(float64) <= last {
		t.Error("hello does not report the newest seq")
	}
}

// more is true only when events newer than the last one answered were there
// at the same moment. A page that is full and ends at the newest event says
// false, so a reader does not ask again for nothing.
func TestEventsSinceSaysWhenThereAreMore(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	for _, key := range []string{"a", "b", "c", "d"} {
		h.ok("send", map[string]any{"chat": ownChatID, "key": key, "text": "n"})
	}
	latest := h.ok("hello", nil)["seq"].(float64)
	cases := []struct {
		name   string
		seq    float64
		events int
		more   bool
	}{
		{"a full page with newer events after it", 0, 2, true},
		{"a full page that ends at the newest event", latest - 2, 2, false},
		{"a short page", latest - 1, 1, false},
		{"nothing new", latest, 0, false},
	}
	for _, c := range cases {
		res := h.ok("events.since", map[string]any{"seq": c.seq, "limit": 2})
		if n := len(res["events"].([]any)); n != c.events || res["more"] != c.more || res["latest"].(float64) != latest {
			t.Errorf("%s: %d events, more %v, latest %v; want %d events, more %v, latest %v", c.name, n, res["more"], res["latest"], c.events, c.more, latest)
		}
	}
}

func TestSignInByQRAndFileModes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	fake := newFake()
	h := start(t, dir, fake)
	started := h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})
	step := started["step"].(map[string]any)
	if step["type"] != StepQR || step["qr"] != "fake-code-1" || step["expires_at"].(float64) <= float64(time.Now().UnixMilli()) {
		t.Fatalf("first step: %v", step)
	}
	if _, code := h.call("login.start", map[string]any{"network": "fake"}); code != protocol.CodeLoginRunning {
		t.Errorf("second sign-in on one Network: got %q", code)
	}
	fake.steps <- &Step{Type: StepQR, QR: "fake-code-2", ExpiresAt: time.Now().Add(20 * time.Second).UnixMilli(), Waits: true}
	fake.steps <- &Step{Type: StepComplete, Account: fakeAccount}
	deadline := time.Now().Add(10 * time.Second)
	var sawSecondCode, sawComplete bool
	for !sawComplete {
		if time.Now().After(deadline) {
			t.Fatal("the complete step never came")
		}
		time.Sleep(10 * time.Millisecond)
		for _, e := range h.ok("events.since", map[string]any{"seq": 0})["events"].([]any) {
			ev := e.(map[string]any)
			if ev["event"] != "login.step" {
				continue
			}
			s := ev["data"].(map[string]any)["step"].(map[string]any)
			sawSecondCode = sawSecondCode || s["qr"] == "fake-code-2"
			sawComplete = sawComplete || (s["type"] == StepComplete && s["account"] == accountKey)
		}
	}
	if !sawSecondCode {
		t.Error("the second code never came as a login.step event")
	}
	if accounts := h.ok("accounts", nil)["accounts"].([]any); len(accounts) != 1 {
		t.Fatalf("accounts after sign-in: %v", accounts)
	}
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "first", "text": "hi"}); st["status"] != StatusDone {
		t.Errorf("send right after sign-in: %v", st)
	}
	checkModes(t, dir)
	h.svc.Close()

	// The next start names the folder after its account.
	h2 := start(t, dir, newFake())
	defer h2.svc.Close()
	accounts := h2.ok("accounts", nil)["accounts"].([]any)
	if len(accounts) != 1 {
		t.Fatalf("accounts after restart: %v", accounts)
	}
	want := filepath.Join(dir, "fake", fakeAccount)
	if got := accounts[0].(map[string]any)["folder"]; got != want {
		t.Errorf("folder: got %v, want %v", got, want)
	}
	if st := h2.ok("send.status", map[string]any{"account": accountKey, "key": "first"}); st["status"] != StatusDone {
		t.Errorf("history moved with the folder: %v", st)
	}
	checkModes(t, dir)
}

func TestCancelledSignInLeavesNothing(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	fake := newFake()
	h := start(t, dir, fake)
	defer h.svc.Close()
	login := h.ok("login.start", map[string]any{"network": "fake"})["login"]
	h.ok("login.cancel", map[string]any{"login": login})
	entries, err := os.ReadDir(filepath.Join(dir, "fake"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("a cancelled sign-in left %d folders", len(entries))
	}
	if _, code := h.call("login.cancel", map[string]any{"login": login}); code != protocol.CodeUnknownLogin {
		t.Errorf("cancel twice: got %q", code)
	}
}

// logout always keeps the history, with keep_history false, true or left
// out. Only the sign-in goes.
func TestLogoutAlwaysKeepsTheHistory(t *testing.T) {
	for _, params := range []map[string]any{
		{"account": accountKey},
		{"account": accountKey, "keep_history": false},
		{"account": accountKey, "keep_history": true},
	} {
		dir, fake := signedIn(t)
		seedThree(t, filepath.Join(dir, "fake", fakeAccount))
		h := start(t, dir, fake)
		h.ok("logout", params)
		if fake.called("logout") != 1 {
			t.Error("the Network was not told")
		}
		if _, err := os.Stat(filepath.Join(dir, "fake", fakeAccount, "bridge.db")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%v: the sign-in is still there: %v", params, err)
		}
		if rows := accountRows(t, h); len(rows) != 1 || rows[0]["history"] != true || rows[0]["state"] != StateSignedOut {
			t.Errorf("%v: accounts: %v", params, rows)
		}
		if got := pageTexts(t, h, otherChatID); len(got) != 3 {
			t.Errorf("%v: messages after logout: %v", params, got)
		}
		h.svc.Close()
	}
}

func TestUnknownThingsGetFixedCodes(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	cases := []struct {
		method string
		params map[string]any
		code   string
	}{
		{"nope", nil, protocol.CodeUnknownMethod},
		{"login.start", map[string]any{"network": "telegraph"}, protocol.CodeUnknownNetwork},
		{"chats.list", map[string]any{"account": "fake:15555550199"}, protocol.CodeUnknownAccount},
		{"chats.get", map[string]any{"chat": "not-a-chat-id"}, protocol.CodeBadRequest},
		{"chats.get", map[string]any{"chat": otherChatID}, protocol.CodeUnknownChat},
		{"messages.get", map[string]any{"chat": ownChatID, "id": "missing"}, protocol.CodeUnknownMessage},
		{"file.get", map[string]any{"chat": ownChatID, "id": "missing"}, protocol.CodeUnknownMessage},
	}
	for _, c := range cases {
		if _, code := h.call(c.method, c.params); code != c.code {
			t.Errorf("%s %v: want %s, got %q", c.method, c.params, c.code, code)
		}
	}
}

// signInAgain runs a whole sign-in for the fixture account and waits for it.
func (h *harness) signInAgain() {
	h.t.Helper()
	login := h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})["login"]
	h.fake.steps <- &Step{Type: StepComplete, Account: fakeAccount}
	// The sign-in has ended once its last login.step is out: complete, or
	// failed when the program undid it. That event follows everything the
	// end does, an undone sign-in's folder removal among it. The list of
	// sign-ins empties sooner, before that removal, so waiting on the list
	// let a test see the undone folder still there.
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
			ev := item.(map[string]any)
			data, _ := ev["data"].(map[string]any)
			step, _ := data["step"].(map[string]any)
			if ev["event"] == "login.step" && data["login"] == login && (step["type"] == StepComplete || step["type"] == StepFailed) {
				return
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatal("the sign-in did not end")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A key whose send may have gone out stays unsure after the account signs
// in again, which replaces the account's folder, and the retry never
// reaches the Network.
func TestWriteKeySurvivesSigningInAgain(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	fake.sendErr = errors.New("timed out")
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "K", "text": "x"}); st["status"] != StatusUnsure {
		t.Fatalf("first: %v", st)
	}
	fake.sendErr = nil
	h.signInAgain()
	if st := h.ok("send.status", map[string]any{"account": accountKey, "key": "K"}); st["status"] != StatusUnsure {
		t.Errorf("send.status after signing in again: %v", st)
	}
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "K", "text": "x"}); st["status"] != StatusUnsure {
		t.Errorf("retry with the same key: %v", st)
	}
	if n := fake.called("send"); n != 1 {
		t.Errorf("one key reached the Network %d times", n)
	}
	// The folder that was replaced held the old device's keys. It is gone.
	entries, err := os.ReadDir(filepath.Join(dir, "fake"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), asidePrefix) {
			t.Errorf("a replaced account folder was left behind")
		}
	}
	checkModes(t, dir)
}

// Signing out removes the account's folder. Its keys stay, without the
// message text their answers held.
func TestWriteKeySurvivesLogout(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "done", "text": "kept private"}); st["status"] != StatusDone {
		t.Fatalf("send: %v", st)
	}
	fake.sendErr = errors.New("timed out")
	h.ok("send", map[string]any{"chat": ownChatID, "key": "K", "text": "x"})
	fake.sendErr = nil
	h.ok("logout", map[string]any{"account": accountKey})
	if st := h.ok("send.status", map[string]any{"account": accountKey, "key": "K"}); st["status"] != StatusUnsure {
		t.Errorf("send.status after logout: %v", st)
	}
	st := h.ok("send.status", map[string]any{"account": accountKey, "key": "done"})
	if st["status"] != StatusDone || st["result"] != nil {
		t.Errorf("a done key after logout must keep its state and lose its answer: %v", st)
	}
	h.signInAgain()
	for _, key := range []string{"K", "done"} {
		h.ok("send", map[string]any{"chat": ownChatID, "key": key, "text": "x"})
	}
	if n := fake.called("send"); n != 2 {
		t.Errorf("two keys reached the Network %d times in all", n)
	}
}

// When a second sign-in for an account cannot be marked complete, the first
// one's folder must not have been moved aside yet: the next start removes
// every folder set aside and every pending folder with no marker, which
// would leave the account with no sign-in at all.
func TestSignInAgainThatCannotBeMarkedKeepsTheOldFolder(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	fake.blockMarker = true
	h.signInAgain() // returns when the sign-in is no longer listed
	if n := fake.called("cancel"); n != 1 {
		t.Errorf("the sign-in that could not be marked was cancelled %d times, want 1", n)
	}
	old := filepath.Join(dir, "fake", fakeAccount, "bridge.db")
	if _, err := os.Stat(old); err != nil {
		t.Errorf("the old account folder was touched: %v", err)
	}
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "after", "text": "x"}); st["status"] != StatusDone {
		t.Errorf("the account that stayed signed in cannot send: %v", st)
	}
	h.svc.Close()
	h2 := start(t, dir, newFake())
	defer h2.svc.Close()
	accounts := h2.ok("accounts", nil)["accounts"].([]any)
	if len(accounts) != 1 || accounts[0].(map[string]any)["state"] != StateConnected {
		t.Fatalf("after a restart the account is gone: %v", accounts)
	}
	entries, _ := os.ReadDir(filepath.Join(dir, "fake"))
	if len(entries) != 1 || entries[0].Name() != fakeAccount {
		t.Errorf("the Network's folder holds more than the account: %v", entries)
	}
}

// A folder set aside by a sign-in that the program did not live to finish
// is removed at the next start.
func TestStartRemovesFoldersSetAside(t *testing.T) {
	dir, fake := signedIn(t)
	aside := filepath.Join(dir, "fake", asidePrefix+fakeAccount+"-1700000000")
	if err := os.MkdirAll(aside, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(aside, "bridge.db"), []byte(fakeAccount), 0o600); err != nil {
		t.Fatal(err)
	}
	h := start(t, dir, fake)
	defer h.svc.Close()
	if _, err := os.Stat(aside); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the folder set aside is still there: %v", err)
	}
	if accounts := h.ok("accounts", nil)["accounts"].([]any); len(accounts) != 1 {
		t.Errorf("accounts: %v", accounts)
	}
}

// A caller must be able to tell "still opening" from "not there", and an
// account whose folder cannot open must say so and not read as connecting.
func TestAccountsSayWhenEveryFolderHasOpened(t *testing.T) {
	dir, fake := signedIn(t)
	const brokenAccount = "15555550177"
	broken := filepath.Join(dir, "fake", brokenAccount)
	if err := os.MkdirAll(broken, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(broken, "broken"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	svc, err := New(dir, Build{}, nil, nil, fake)
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, dir: dir, fake: fake, svc: svc}
	defer svc.Close()
	if before := h.ok("accounts", nil); before["ready"] != false || len(before["accounts"].([]any)) != 0 {
		t.Fatalf("before the folders open: %v", before)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	after := h.ok("accounts", nil)
	if after["ready"] != true {
		t.Errorf("after the folders opened, ready is %v", after["ready"])
	}
	states := map[string]string{}
	for _, a := range after["accounts"].([]any) {
		row := a.(map[string]any)
		code, _ := row["code"].(string)
		states[row["id"].(string)] = row["state"].(string) + "/" + code
	}
	if len(states) != 2 || states[accountKey] != StateConnected+"/" || states["fake:"+brokenAccount] != StateError+"/"+StateCodeFolderDidNotOpen {
		t.Errorf("accounts: %v", states)
	}
	var sawReady, sawFailure bool
	for _, e := range h.ok("events.since", map[string]any{"seq": 0})["events"].([]any) {
		ev := e.(map[string]any)
		data := ev["data"].(map[string]any)
		switch {
		case ev["event"] == "accounts.ready":
			sawReady = data["accounts"] == float64(1) && data["failed"] == float64(1)
		case ev["event"] == "account.state" && ev["account"] == "fake:"+brokenAccount:
			sawFailure = data["state"] == StateError && data["code"] == StateCodeFolderDidNotOpen
		}
	}
	if !sawReady || !sawFailure {
		t.Errorf("accounts.ready seen: %v, the failure's account.state seen: %v", sawReady, sawFailure)
	}
}

// A library's own words for a failure can hold a number or an ID. The code
// in account.state is one of a fixed list whatever a Session passes.
func TestAccountStateCarriesOnlyFixedCodes(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	sl := h.svc.slotFor("fake", fakeAccount)
	sl.State(StateError, "connection to 15555550123@fake failed: fixture text")
	sl.State(StateReconnecting, StateCodeNetworkUnreachable)
	var codes []string
	for _, e := range h.ok("events.since", map[string]any{"seq": 0})["events"].([]any) {
		if ev := e.(map[string]any); ev["event"] == "account.state" {
			codes = append(codes, ev["data"].(map[string]any)["code"].(string))
		}
	}
	if want := []string{"", StateCodeInternal, StateCodeNetworkUnreachable}; strings.Join(codes, ",") != strings.Join(want, ",") {
		t.Errorf("codes: %q, want %q", codes, want)
	}
	if a := h.ok("accounts", nil)["accounts"].([]any)[0].(map[string]any); a["code"] != StateCodeNetworkUnreachable {
		t.Errorf("accounts: %v", a)
	}
	if strings.Contains(h.out.String(), "fixture text") || strings.Contains(h.out.String(), "15555550123") {
		t.Error("the library's text reached stdout")
	}
}

func TestAccountNamesThatAreRefused(t *testing.T) {
	for _, bad := range []string{"", ".", ".hidden", "a#b", "a##b", "a/b", "/", `a\b`, "a\x00b", "a\nb", "a\tb", "a\x7fb", "a\u0085b", "\xff"} {
		if validAccount(bad) {
			t.Errorf("%q must be refused", bad)
		}
	}
	for _, good := range []string{fakeAccount, "name.with.dots", "lid-155555501009999", "a:b", "user@example.invalid", "name with spaces"} {
		if !validAccount(good) {
			t.Errorf("%q must be allowed", good)
		}
	}
	// A sign-in that completes with such a name fails and leaves no folder.
	dir := filepath.Join(t.TempDir(), "data")
	fake := newFake()
	h := start(t, dir, fake)
	defer h.svc.Close()
	h.ok("login.start", map[string]any{"network": "fake"})
	fake.steps <- &Step{Type: StepComplete, Account: "a#b"}
	deadline := time.Now().Add(5 * time.Second)
	for {
		entries, _ := os.ReadDir(filepath.Join(dir, "fake"))
		if len(entries) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a refused account name left %d folders", len(entries))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if accounts := h.ok("accounts", nil)["accounts"].([]any); len(accounts) != 0 {
		t.Errorf("accounts: %v", accounts)
	}
}

// The instance ID tells a journal that was made new from one that is quiet.
func TestHelloNamesTheJournalInstance(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	first := h.ok("hello", nil)
	if id, _ := first["instance"].(string); len(id) < 16 {
		t.Fatalf("hello has no instance ID: %v", first)
	}
	since := h.ok("events.since", map[string]any{"seq": 0})
	if since["instance"] != first["instance"] || since["latest"] != first["seq"] {
		t.Errorf("events.since and hello disagree: %v %v", since["instance"], since["latest"])
	}
	seq := first["seq"].(float64)
	h.svc.Close()

	h2 := start(t, dir, newFake())
	if again := h2.ok("hello", nil); again["instance"] != first["instance"] {
		t.Error("the instance ID changed across a restart")
	}
	h2.svc.Close()

	for _, name := range []string{"events.db", "events.db-wal", "events.db-shm"} {
		os.Remove(filepath.Join(dir, name))
	}
	h3 := start(t, dir, newFake())
	defer h3.svc.Close()
	if remade := h3.ok("hello", nil); remade["instance"] == first["instance"] || remade["instance"] == "" {
		t.Errorf("a new events.db kept the instance ID: %v", remade["instance"])
	}
	// The old seq is above anything the new journal holds, which is a gap.
	if res := h3.ok("events.since", map[string]any{"seq": seq + 100}); res["gap"] != true {
		t.Errorf("a seq from the lost journal: gap %v", res["gap"])
	}
}

// A writes.db that was lost and made new answers never_started for a key
// that was sent. Only its instance ID in hello tells a caller so.
func TestHelloNamesTheWritesInstance(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	first := h.ok("hello", nil)
	id, _ := first["writes_instance"].(string)
	if len(id) < 16 || id == first["instance"] {
		t.Fatalf("hello has no ID for writes.db of its own: %v", first)
	}
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "sent", "text": "x"}); st["status"] != StatusDone {
		t.Fatalf("send: %v", st)
	}
	h.svc.Close()

	h2 := start(t, dir, newFake())
	if again := h2.ok("hello", nil); again["writes_instance"] != id {
		t.Error("the ID of writes.db changed across a restart")
	}
	h2.svc.Close()

	for _, name := range []string{"writes.db", "writes.db-wal", "writes.db-shm"} {
		os.Remove(filepath.Join(dir, name))
	}
	h3 := start(t, dir, newFake())
	defer h3.svc.Close()
	remade := h3.ok("hello", nil)
	if remade["writes_instance"] == id || remade["writes_instance"] == "" {
		t.Errorf("a new writes.db kept the old ID: %v", remade["writes_instance"])
	}
	if remade["instance"] != first["instance"] {
		t.Error("a new writes.db changed the journal's ID")
	}
	// This answer is why the ID matters: the key was sent, and the new file
	// cannot know it.
	if st := h3.ok("send.status", map[string]any{"account": accountKey, "key": "sent"}); st["status"] != StatusNeverStarted {
		t.Errorf("a key from the lost file: %v", st)
	}
}

// When a Network's own folder does not open, start still ends: accounts says
// ready, the accounts.ready event goes out, and the Network is reported with
// folder_did_not_open. Without that a caller waits on ready for the life of
// the process.
func TestStartEndsReadyWhenANetworkFolderDoesNotOpen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	// A file where the Network's folder goes.
	if err := os.WriteFile(filepath.Join(dir, "fake"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	out := &bytes.Buffer{}
	svc, err := New(dir, Build{Version: "test"}, protocol.NewWriter(out), nil, newFake())
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	if err := svc.Start(context.Background()); err != nil {
		t.Errorf("Start: %v", err)
	}
	h := &harness{t: t, dir: dir, svc: svc, out: out}
	accounts := h.ok("accounts", nil)
	if networks, _ := accounts["failed_networks"].([]any); accounts["ready"] != true || len(networks) != 1 || networks[0] != "fake" || len(accounts["accounts"].([]any)) != 0 {
		t.Errorf("accounts after a Network's folder failed: %v", accounts)
	}
	var sawState, sawReady bool
	for _, e := range h.ok("events.since", map[string]any{"seq": 0})["events"].([]any) {
		ev := e.(map[string]any)
		data := ev["data"].(map[string]any)
		switch ev["event"] {
		case "account.state":
			sawState = !sawReady && ev["network"] == "fake" && ev["account"] == "" && data["state"] == StateError && data["code"] == StateCodeFolderDidNotOpen
		case "accounts.ready":
			sawReady = data["failed_networks"] == float64(1) && data["accounts"] == float64(0)
		}
	}
	if !sawState || !sawReady {
		t.Errorf("want the Network's failure and then accounts.ready: state %v, ready %v: %s", sawState, sawReady, out.String())
	}
	// A Network whose folder opened is not listed as failed.
	okDir, fake := signedIn(t)
	h2 := start(t, okDir, fake)
	defer h2.svc.Close()
	if networks, _ := h2.ok("accounts", nil)["failed_networks"].([]any); len(networks) != 0 {
		t.Errorf("a Network that opened is listed as failed: %v", networks)
	}
}

// Two sign-ins asked for at the same moment must not both start.
func TestTwoSignInsAtOnce(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	fake := newFake()
	h := start(t, dir, fake)
	defer h.svc.Close()
	fake.openGate = make(chan struct{})
	first := make(chan string, 1)
	go func() {
		_, code := h.call("login.start", map[string]any{"network": "fake"})
		first <- code
	}()
	deadline := time.Now().Add(5 * time.Second)
	for fake.called("open") == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the first sign-in never opened its folder")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// The first is between its check and its listing. The second is refused
	// there, not let through to open a second folder.
	second := make(chan string, 1)
	go func() {
		_, code := h.call("login.start", map[string]any{"network": "fake"})
		second <- code
	}()
	select {
	case code := <-second:
		if code != protocol.CodeLoginRunning {
			t.Errorf("the second sign-in: got %q", code)
		}
	case <-time.After(2 * time.Second):
		t.Error("the second sign-in passed the check and is opening a folder too")
	}
	close(fake.openGate)
	if code := <-first; code != "" {
		t.Errorf("the first sign-in: %q", code)
	}
	if n := fake.called("open"); n != 1 {
		t.Errorf("%d folders were opened for one sign-in", n)
	}
	// Once the first is cancelled, a new one may start.
	h.svc.mu.Lock()
	var login string
	for id := range h.svc.logins {
		login = id
	}
	h.svc.mu.Unlock()
	h.ok("login.cancel", map[string]any{"login": login})
	h.ok("login.start", map[string]any{"network": "fake"})
}

// serve starts accounts in the background. A Close that comes while a
// folder is still opening waits for it, then closes the Session it opened.
func TestCloseWaitsForTheBackgroundStart(t *testing.T) {
	dir, fake := signedIn(t)
	fake.openGate = make(chan struct{})
	svc, err := New(dir, Build{}, nil, nil, fake)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan error, 1)
	go func() { started <- svc.Start(context.Background()) }()
	deadline := time.Now().Add(5 * time.Second)
	for fake.called("open") == 0 {
		if time.Now().After(deadline) {
			t.Fatal("Start never opened the folder")
		}
		time.Sleep(5 * time.Millisecond)
	}
	closed := make(chan struct{})
	go func() { svc.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned while a folder was still opening")
	case <-time.After(100 * time.Millisecond):
	}
	close(fake.openGate)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close never returned")
	}
	if err := <-started; err != nil {
		t.Fatalf("Start: %v", err)
	}
	if opened, shut := fake.called("open"), fake.called("close"); opened != 1 || shut != 1 {
		t.Errorf("opened %d Sessions and closed %d", opened, shut)
	}
	// A sign-in asked for after Close opens nothing.
	if _, err := svc.Handle(context.Background(), "login.start", json.RawMessage(`{"network":"fake"}`)); err == nil {
		t.Error("a sign-in started on a closed service")
	}
	if opened, shut := fake.called("open"), fake.called("close"); opened != shut {
		t.Errorf("after Close: opened %d Sessions and closed %d", opened, shut)
	}
}

// Paging follows the answer's next cursor. No cursor means the start, and
// more is true only when another page holds something.
func TestPagingByCursor(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	st := h.svc.slotFor("fake", fakeAccount).st
	var parts []store.Message
	for i := 0; i < 5; i++ {
		// No message has arrived in these Chats, so every last_ts is 0.
		if err := st.EnsureChat("1555555020"+string(rune('0'+i))+"@fake", "", "group"); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, store.Message{Chat: fakeOtherChat, ID: "split", Part: string(rune('a' + i)), TS: 1000})
	}
	st.EnsureChat(fakeOtherChat, "", "dm")
	if _, err := st.InsertMessages(parts, false); err != nil {
		t.Fatal(err)
	}
	walk := func(method, list string, params map[string]any) int {
		t.Helper()
		seen := map[string]bool{}
		for round := 0; ; round++ {
			if round > 10 {
				t.Fatalf("%s never ended", method)
			}
			res := h.ok(method, params)
			for _, item := range res[list].([]any) {
				row := item.(map[string]any)
				key, _ := json.Marshal([]any{row["id"], row["part"]})
				if seen[string(key)] {
					t.Fatalf("%s repeated %s", method, key)
				}
				seen[string(key)] = true
			}
			if res["more"] != true {
				if res["next"] != nil {
					t.Errorf("%s gave a next cursor on its last page", method)
				}
				return len(seen)
			}
			params["cursor"] = res["next"]
		}
	}
	if n := walk("chats.list", "chats", map[string]any{"account": accountKey, "limit": 2}); n != 6 {
		t.Errorf("chats.list by 2 listed %d of 6 Chats", n)
	}
	if n := walk("messages.page", "messages", map[string]any{"chat": otherChatID, "limit": 2}); n != 5 {
		t.Errorf("messages.page by 2 returned %d of 5 parts", n)
	}
	// An exact fit has no next page.
	if res := h.ok("chats.list", map[string]any{"account": accountKey, "limit": 6}); res["more"] != false {
		t.Errorf("a page that holds every Chat says more: %v", res["more"])
	}
	for _, bad := range []map[string]any{
		{"account": accountKey, "cursor": "not a cursor"},
		{"account": accountKey, "before": 0},
	} {
		if _, code := h.call("chats.list", bad); code != protocol.CodeBadRequest {
			t.Errorf("chats.list %v: got %q", bad, code)
		}
	}
	if _, code := h.call("messages.page", map[string]any{"chat": otherChatID, "before_ts": 5}); code != protocol.CodeBadRequest {
		t.Errorf("messages.page with the old cursor: got %q", code)
	}
}

// checkModes fails when anything under dir can be read by someone else.
func checkModes(t *testing.T, dir string) {
	t.Helper()
	count := 0
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		count++
		want := fs.FileMode(0o600)
		if d.IsDir() {
			want = 0o700
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("%s has mode %o, want %o", strings.TrimPrefix(path, dir), got, want)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if count < 5 {
		t.Fatalf("only %d paths checked", count)
	}
}

// A Network whose folder cannot be listed has no account to report, and the
// ready signal must still come, or every account reads as connecting forever.
func TestReadyComesWhenANetworkFolderCannotBeListed(t *testing.T) {
	dir := t.TempDir()
	fake := newFake()
	// A file where the Network's folder belongs.
	if err := os.WriteFile(filepath.Join(dir, fake.Name()), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	svc, err := New(dir, Build{}, nil, nil, fake)
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, dir: dir, fake: fake, svc: svc}
	defer svc.Close()
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if after := h.ok("accounts", nil); after["ready"] != true {
		t.Errorf("ready is %v", after["ready"])
	}
}

// A photo the Owner sends is stored as a photo, with its size and the
// program's own copy, so it shows as one: the Network sends no echo of it.
// Any other file stays a file.
func TestOwnPhotoSendIsStoredAsAPhoto(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	photo := filepath.Join(t.TempDir(), "plan.png")
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 3, 2))); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(photo, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	h.ok("send", map[string]any{"chat": ownChatID, "key": "photo", "file": map[string]any{"path": photo, "name": "plan.png", "mime": "image/png"}})
	page := h.ok("messages.page", map[string]any{"chat": ownChatID})["messages"].([]any)
	if len(page) != 1 {
		t.Fatalf("own photo send stored %d times: %v", len(page), page)
	}
	m := page[0].(map[string]any)
	f, _ := m["file"].(map[string]any)
	if m["kind"] != "image" || f == nil || f["width"] != float64(3) || f["height"] != float64(2) {
		t.Errorf("own photo send is not stored as a 3x2 photo: %v", m)
	}
	if got := h.ok("file.get", map[string]any{"chat": ownChatID, "id": m["id"]}); got["path"] == "" {
		t.Errorf("file.get serves no copy of his own photo: %v", got)
	}
	// The fake gives every send one message ID, so the rest read fileKind.
	for mime, want := range map[string]string{"application/pdf": "file", "video/mp4": "video", "audio/mpeg": "audio", "": "file"} {
		if got := fileKind(mime); got != want {
			t.Errorf("fileKind(%q) = %q, want %q", mime, got, want)
		}
	}
}
