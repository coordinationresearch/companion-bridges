package core

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Delete makes the fake a Deleter. It records the message and part it was
// asked to remove.
func (s *fakeSess) Delete(ctx context.Context, chat string, target store.Message) error {
	s.net.note("delete " + chat)
	s.net.target("delete", &target)
	return s.net.sendErr
}

// errSendFixture is a write the fake Network gave no answer to.
var errSendFixture = errors.New("fixture: no answer")

// TakesDeletes is true on the fake, as on every connector the program runs.
func (s *fakeSess) TakesDeletes() bool { return true }

// delete removes the account's own message for everyone, under the rules of
// every write: only in the own Chat, under a key, once per key, and only a
// message the account sent. Every stored part of it is marked removed, with
// its text and file dropped, and each sends message.gone.
func TestDelete(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	_, err := st.InsertMessages([]store.Message{{Chat: fakeOwnChat, ID: "m9", Ref: "$9", Sender: fakeOther, TS: 4000, Kind: "text", Text: "fixture theirs"}}, false)
	must(t, err)
	params := map[string]any{"chat": ownChatID, "key": "D1", "message": "m1", "part": "b"}
	if res := h.ok("delete", params); res["status"] != StatusDone || h.fake.targeted("delete") != "m1/b" {
		t.Fatalf("delete: %v, named %q", res, h.fake.targeted("delete"))
	}
	for _, part := range []string{"a", "b"} {
		m, err := st.GetMessage(fakeOwnChat, "m1", part)
		must(t, err)
		if !m.Gone || m.Text != "" || m.File != nil {
			t.Errorf("part %s was not stored as removed: %+v", part, m)
		}
	}
	gone := 0
	for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
		ev := item.(map[string]any)
		if data, _ := ev["data"].(map[string]any); ev["event"] == "message.gone" && data["id"] == "m1" && data["chat"] == ownChatID {
			gone++
		}
	}
	if gone != 2 {
		t.Errorf("the delete sent %d message.gone events, want one per part", gone)
	}
	// The same key again answers done and reaches nothing.
	if res := h.ok("delete", params); res["status"] != StatusDone || h.fake.called("delete") != 1 {
		t.Errorf("the same key again: %v, %d calls", res, h.fake.called("delete"))
	}
	// A new key on the removed message is not done, and reaches nothing.
	if res := h.ok("delete", map[string]any{"chat": ownChatID, "key": "D2", "message": "m1"}); res["status"] != StatusNotDone || h.fake.called("delete") != 1 {
		t.Errorf("a delete of a removed message: %v, %d calls", res, h.fake.called("delete"))
	}
	// Other messages are untouched.
	if m, err := st.GetMessage(fakeOwnChat, "m2", ""); err != nil || m.Gone || m.Text != "fixture two" {
		t.Errorf("another message changed: %+v, %v", m, err)
	}
	for _, c := range []struct {
		params map[string]any
		code   string
	}{
		{map[string]any{"chat": ownChatID, "key": "D3", "message": "m9"}, protocol.CodeBadRequest},
		{map[string]any{"chat": ownChatID, "key": "D4", "message": "nope"}, protocol.CodeBadRequest},
		{map[string]any{"chat": ownChatID, "key": "D5", "message": "m2", "part": "z"}, protocol.CodeBadRequest},
		{map[string]any{"chat": ownChatID, "key": "D6"}, protocol.CodeBadRequest},
		{map[string]any{"chat": otherChatID, "key": "D7", "message": "m2"}, protocol.CodeNotOwnChat},
		{map[string]any{"chat": ownChatID, "message": "m2"}, protocol.CodeKeyRequired},
	} {
		if _, code := h.call("delete", c.params); code != c.code {
			t.Errorf("delete %v answered %q, want %q", c.params, code, c.code)
		}
		if key, ok := c.params["key"]; ok {
			if res := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); res["status"] != StatusNeverStarted {
				t.Errorf("a refused delete stored its key %v: %v", key, res)
			}
		}
	}
	if h.fake.called("delete") != 1 {
		t.Errorf("refused deletes reached the Network: %d", h.fake.called("delete"))
	}
}

// A delete the Network refuses leaves the message as it was, and one whose
// outcome is unknown stays unsure: the key never sends again.
func TestDeleteTheNetworkRefuses(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	h.fake.sendErr = NotSent(errSendFixture)
	if res := h.ok("delete", map[string]any{"chat": ownChatID, "key": "DR1", "message": "m2"}); res["status"] != StatusNotDone {
		t.Errorf("a refused delete: %v", res)
	}
	h.fake.sendErr = errSendFixture
	if res := h.ok("delete", map[string]any{"chat": ownChatID, "key": "DR2", "message": "m2"}); res["status"] != StatusUnsure {
		t.Errorf("a delete with no answer: %v", res)
	}
	h.fake.sendErr = nil
	if res := h.ok("delete", map[string]any{"chat": ownChatID, "key": "DR2", "message": "m2"}); res["status"] != StatusUnsure || h.fake.called("delete") != 2 {
		t.Errorf("the unsure key again: %v, %d calls", res, h.fake.called("delete"))
	}
	if m, err := st.GetMessage(fakeOwnChat, "m2", ""); err != nil || m.Gone || m.Text != "fixture two" {
		t.Errorf("a delete that was not done changed the message: %+v, %v", m, err)
	}
}

// noDeleteNet is the fake as a Network whose connector removes no message.
type noDeleteNet struct{ *fakeNet }

type noDeleteSess struct{ *fakeSess }

func (noDeleteSess) TakesDeletes() bool { return false }

func (n noDeleteNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	s, err := n.fakeNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	return noDeleteSess{s.(*fakeSess)}, nil
}

// On a Network that takes no deletes, delete in the own Chat answers
// unsupported before its key is used, and nothing reaches the Network.
func TestDeleteOnANetworkThatTakesNoneIsUnsupported(t *testing.T) {
	dir, fake := signedIn(t)
	svc, err := New(dir, Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(&bytes.Buffer{}), nil, noDeleteNet{fake})
	must(t, err)
	must(t, svc.Start(context.Background()))
	t.Cleanup(svc.Close)
	h := &harness{t: t, dir: dir, fake: fake, svc: svc, out: &bytes.Buffer{}}
	st := svc.slotFor("fake", fakeAccount).st
	must(t, st.EnsureChat(fakeOwnChat, "", "dm"))
	_, err = st.InsertMessages([]store.Message{{Chat: fakeOwnChat, ID: "m2", Ref: "$2", Sender: fakeAccount, FromMe: true, TS: 2000, Kind: "text", Text: "fixture two"}}, false)
	must(t, err)
	if _, code := h.call("delete", map[string]any{"chat": ownChatID, "key": "ND1", "message": "m2"}); code != protocol.CodeUnsupported {
		t.Errorf("delete on a Network that takes none answered %q, want %s", code, protocol.CodeUnsupported)
	}
	if fake.called("delete") != 0 {
		t.Errorf("the delete reached the Network: %v", fake.calls)
	}
	if res := h.ok("send.status", map[string]any{"account": accountKey, "key": "ND1"}); res["status"] != StatusNeverStarted {
		t.Errorf("the refused delete used its key: %v", res)
	}
}
