package core

import (
	"context"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// reactNet is the fake Network with no own Chat, whose account may react on
// its own messages in any Chat, as X and LinkedIn may.
type reactNet struct{ *fakeNet }

type reactSess struct{ *fakeSess }

func (reactSess) IsOwnChat(string) bool     { return false }
func (reactSess) OwnChats() []string        { return nil }
func (reactSess) ReactsOnOwnMessages() bool { return true }

func (n reactNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	sess, err := n.fakeNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	return reactSess{sess.(*fakeSess)}, nil
}

// otherChatWithOwnMessage stores, in a Chat with someone else, one message
// the account sent and one it did not.
func otherChatWithOwnMessage(t *testing.T, net Network, fake *fakeNet, dir string) (*harness, *store.Store) {
	t.Helper()
	out := &harness{t: t, dir: dir, fake: fake}
	h := startNet(t, dir, net)
	out.svc, out.out = h.svc, h.out
	t.Cleanup(out.svc.Close)
	st := out.svc.slotFor("fake", fakeAccount).st
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	_, err := st.InsertMessages([]store.Message{
		{Chat: fakeOtherChat, ID: "mine", Ref: "$mine", Sender: fakeAccount, FromMe: true, TS: 1000, Kind: "text", Text: "fixture mine"},
		{Chat: fakeOtherChat, ID: "theirs", Ref: "$theirs", Sender: fakeOther, TS: 2000, Kind: "text", Text: "fixture theirs"},
	}, false)
	must(t, err)
	return out, st
}

func startNet(t *testing.T, dir string, net Network) *harness {
	t.Helper()
	h := &harness{t: t, dir: dir}
	svc, err := New(dir, Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(&discard{}), nil, net)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	return h
}

type discard struct{}

func (*discard) Write(p []byte) (int, error) { return len(p), nil }

// On a Network with no own Chat whose account may react on its own
// messages, the one write the gate lets through is a reaction, and taking
// it back, on a message the account sent. Every other write in a Chat with
// someone else answers not_own_chat, reaches nothing and stores no key.
func TestOnlyAReactionOnTheAccountsOwnMessagePasses(t *testing.T) {
	dir, fake := signedIn(t)
	h, st := otherChatWithOwnMessage(t, reactNet{fake}, fake, dir)

	refused := map[string]map[string]any{
		"send":          {"chat": otherChatID, "key": "k1", "text": "hello"},
		"reply":         {"chat": otherChatID, "key": "k2", "text": "hello", "reply_to": "mine"},
		"file":          {"chat": otherChatID, "key": "k3", "file": map[string]any{"path": "/dev/null"}},
		"markRead":      {"chat": otherChatID, "key": "k4"},
		"markReadUpTo":  {"chat": otherChatID, "key": "k5", "up_to": "mine"},
		"react theirs":  {"chat": otherChatID, "key": "k6", "message": "theirs", "emoji": "+"},
		"react unknown": {"chat": otherChatID, "key": "k7", "message": "nothing", "emoji": "+"},
		"react no chat": {"chat": "fake##" + fakeAccount + "##", "key": "k8", "message": "mine", "emoji": "+"},
		"unreact other": {"chat": otherChatID, "key": "k9", "message": "theirs"},
	}
	method := map[string]string{
		"send": "send", "reply": "send", "file": "send", "markRead": "markRead", "markReadUpTo": "markRead",
		"react theirs": "react", "react unknown": "react", "react no chat": "react", "unreact other": "unreact",
	}
	for name, params := range refused {
		_, code := h.call(method[name], params)
		if code != protocol.CodeNotOwnChat && !(name == "react no chat" && code != "") {
			t.Errorf("%s: want %s, got %q", name, protocol.CodeNotOwnChat, code)
		}
	}
	if n := fake.called("send") + fake.called("react") + fake.called("unreact") + fake.called("read"); n != 0 {
		t.Fatalf("the Network was called %d times for refused writes: %v", n, fake.calls)
	}
	for _, key := range []string{"k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9"} {
		if got := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); got["status"] != StatusNeverStarted {
			t.Errorf("refused key %s was recorded: %v", key, got)
		}
	}

	if got := h.ok("react", map[string]any{"chat": otherChatID, "key": "r1", "message": "mine", "emoji": "+"}); got["status"] != StatusDone {
		t.Fatalf("a reaction on the account's own message: %v", got)
	}
	if fake.called("react "+fakeOtherChat) != 1 || fake.targeted("react") != "mine/" {
		t.Errorf("the reaction did not reach the Network once on the own message: %v", fake.calls)
	}
	m, err := st.FirstPart(fakeOtherChat, "mine")
	must(t, err)
	if len(m.Reactions) != 1 || !m.Reactions[0].FromMe {
		t.Errorf("the reaction was not stored as the account's: %+v", m.Reactions)
	}
	if got := h.ok("unreact", map[string]any{"chat": otherChatID, "key": "u1", "message": "mine"}); got["status"] != StatusDone {
		t.Fatalf("taking back the reaction on the account's own message: %v", got)
	}
	if fake.called("unreact "+fakeOtherChat) != 1 {
		t.Errorf("the removal did not reach the Network once: %v", fake.calls)
	}
}

// A Network that does not say its account may react on its own messages,
// as WhatsApp does not, keeps every write outside the own Chat refused, a
// reaction on the account's own message too.
func TestOwnMessageReactionNeedsTheNetworksSay(t *testing.T) {
	dir, fake := signedIn(t)
	h, _ := otherChatWithOwnMessage(t, fake, fake, dir)
	for _, m := range []string{"react", "unreact"} {
		if _, code := h.call(m, map[string]any{"chat": otherChatID, "key": "n-" + m, "message": "mine", "emoji": "+"}); code != protocol.CodeNotOwnChat {
			t.Errorf("%s on the own message in another Chat: want %s, got %q", m, protocol.CodeNotOwnChat, code)
		}
	}
	if n := fake.called("react") + fake.called("unreact"); n != 0 {
		t.Errorf("the Network was called: %v", fake.calls)
	}
}
