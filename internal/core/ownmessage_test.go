package core

import (
	"bytes"
	"context"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// ownMessageNet is the fake Network on which the account owns no Chat but
// may react to a message it sent itself, as on LinkedIn and X.
type ownMessageNet struct{ *fakeNet }

type ownMessageSess struct{ *fakeSess }

func (n ownMessageNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	s, err := n.fakeNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	return ownMessageSess{s.(*fakeSess)}, nil
}

// No Chat is own on this Network.
func (ownMessageSess) IsOwnChat(string) bool { return false }
func (ownMessageSess) OwnChats() []string    { return nil }

// The fake's record says a message is the account's own when the account
// sent it.
func (s ownMessageSess) IsOwnMessage(_ context.Context, _ string, target store.Message) bool {
	return s.account != "" && target.Sender == fakeAccount
}

// otherChatWithOwnMessage stores, in a Chat with someone else, one message
// the account sent and one the other person sent.
func otherChatWithOwnMessage(t *testing.T, net Network, fake *fakeNet, dir string) (*harness, *store.Store) {
	t.Helper()
	out := &bytes.Buffer{}
	svc, err := New(dir, Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(out), nil, net)
	must(t, err)
	must(t, svc.Start(context.Background()))
	t.Cleanup(svc.Close)
	h := &harness{t: t, dir: dir, fake: fake, svc: svc, out: out}
	st := svc.slotFor("fake", fakeAccount).st
	must(t, st.EnsureChat(fakeOtherChat, fakeAccount, "dm"))
	_, err = st.InsertMessages([]store.Message{
		{Chat: fakeOtherChat, ID: "mine", Ref: "$mine", Sender: fakeAccount, FromMe: true, TS: 1000, Kind: "text", Text: "fixture mine"},
		{Chat: fakeOtherChat, ID: "theirs", Ref: "$theirs", Sender: fakeOther, TS: 2000, Kind: "text", Text: "fixture theirs"},
	}, false)
	must(t, err)
	return h, st
}

// On a Network with no own Chat, the one write the gate lets through is a
// reaction, or taking it back, on a message the account sent itself.
func TestReactionOnOwnMessageIsTheOneWriteOutsideTheOwnChat(t *testing.T) {
	dir, fake := signedIn(t)
	h, st := otherChatWithOwnMessage(t, ownMessageNet{fake}, fake, dir)

	if res := h.ok("react", map[string]any{"chat": otherChatID, "key": "A1", "message": "mine", "emoji": "👍"}); res["status"] != StatusDone {
		t.Fatalf("react on the account's own message: %v", res)
	}
	if fake.called("react "+fakeOtherChat) != 1 || fake.targeted("react") != "mine/" {
		t.Fatalf("the reaction did not reach the Network once: %v", fake.calls)
	}
	if m, _ := st.GetMessage(fakeOtherChat, "mine", ""); m == nil || len(m.Reactions) != 1 || !m.Reactions[0].FromMe {
		t.Errorf("the reaction is not stored: %+v", m)
	}
	if res := h.ok("unreact", map[string]any{"chat": otherChatID, "key": "A2", "message": "mine"}); res["status"] != StatusDone {
		t.Fatalf("unreact on the account's own message: %v", res)
	}
	if fake.called("unreact "+fakeOtherChat) != 1 {
		t.Fatalf("the removal did not reach the Network once: %v", fake.calls)
	}

	refused := map[string]map[string]any{
		"B1": {"method": "react", "chat": otherChatID, "message": "theirs", "emoji": "👍"},
		"B2": {"method": "unreact", "chat": otherChatID, "message": "theirs"},
		"B3": {"method": "react", "chat": otherChatID, "message": "not-stored", "emoji": "👍"},
		"B4": {"method": "unreact", "chat": otherChatID, "message": "not-stored"},
		"B5": {"method": "send", "chat": otherChatID, "text": "fixture"},
		"B6": {"method": "send", "chat": otherChatID, "text": "fixture", "reply_to": "mine"},
		"B7": {"method": "send", "chat": otherChatID, "file": map[string]any{"path": "/dev/null"}},
		"B8": {"method": "markRead", "chat": otherChatID},
		"B9": {"method": "markRead", "chat": otherChatID, "up_to": "mine"},
		"BA": {"method": "react", "chat": otherChatID, "message": "mine", "part": "z", "emoji": "👍"},
	}
	before := len(fake.calls)
	for key, params := range refused {
		method := params["method"].(string)
		p := map[string]any{"key": key}
		for k, v := range params {
			if k != "method" {
				p[k] = v
			}
		}
		if _, code := h.call(method, p); code != protocol.CodeNotOwnChat {
			t.Errorf("%s %v: want %s, got %q", method, p, protocol.CodeNotOwnChat, code)
		}
		if st := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); st["status"] != StatusNeverStarted {
			t.Errorf("refused key %s was recorded: %v", key, st)
		}
	}
	if len(fake.calls) != before {
		t.Errorf("refused writes reached the Network: %v", fake.calls[before:])
	}
}

// A Session that does not say which messages are its own lets no reaction
// out of the own Chat, even on a message stored as the account's.
func TestReactionOutsideTheOwnChatNeedsTheSessionToSaySo(t *testing.T) {
	dir, fake := signedIn(t)
	h, _ := otherChatWithOwnMessage(t, fake, fake, dir)
	for key, method := range map[string]string{"C1": "react", "C2": "unreact"} {
		if _, code := h.call(method, map[string]any{"chat": otherChatID, "key": key, "message": "mine", "emoji": "👍"}); code != protocol.CodeNotOwnChat {
			t.Errorf("%s: want %s, got %q", method, protocol.CodeNotOwnChat, code)
		}
		if st := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); st["status"] != StatusNeverStarted {
			t.Errorf("refused key %s was recorded: %v", key, st)
		}
	}
	if n := fake.called("react") + fake.called("unreact"); n != 0 {
		t.Errorf("refused reactions reached the Network: %v", fake.calls)
	}
}
