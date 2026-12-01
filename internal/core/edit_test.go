package core

import (
	"bytes"
	"context"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Edit makes the fake an Editor. It records the message and part it was
// asked to change.
func (s *fakeSess) Edit(ctx context.Context, chat string, target store.Message, text string) error {
	s.net.note("edit " + chat)
	s.net.target("edit", &target)
	if s.net.onEdit != nil {
		s.net.onEdit()
	}
	return s.net.sendErr
}

// A delete that removes the message while an edit of it is at the Network
// wins: the edit, done at the Network, stores no text in the removed row and
// sends no message.changed after the delete's message.gone.
func TestEditDoesNotBringBackADeletedMessage(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	h.fake.onEdit = func() {
		if res := h.ok("delete", map[string]any{"chat": ownChatID, "key": "ED1", "message": "m2"}); res["status"] != StatusDone {
			t.Errorf("the delete during the edit: %v", res)
		}
	}
	if res := h.ok("edit", map[string]any{"chat": ownChatID, "key": "EE1", "message": "m2", "text": "fixture edited"}); res["status"] != StatusDone {
		t.Fatalf("edit: %v", res)
	}
	m, err := st.GetMessage(fakeOwnChat, "m2", "")
	must(t, err)
	if !m.Gone || m.Text != "" || m.EditedTS != 0 {
		t.Errorf("the edit wrote into the removed message: %+v", m)
	}
	if !emitted(h, "message.gone", "m2") {
		t.Error("the delete sent no message.gone")
	}
	if emitted(h, "message.changed", "m2") {
		t.Error("the edit sent message.changed for the removed message")
	}
}

// edit changes the text of the account's own message, under the rules of
// every write: only in the own Chat, under a key, once per key, and only a
// message the account sent.
func TestEdit(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	_, err := st.InsertMessages([]store.Message{{Chat: fakeOwnChat, ID: "m9", Ref: "$9", Sender: fakeOther, TS: 4000, Kind: "text", Text: "fixture theirs"}}, false)
	must(t, err)
	params := map[string]any{"chat": ownChatID, "key": "E1", "message": "m2", "text": "fixture edited"}
	if res := h.ok("edit", params); res["status"] != StatusDone || h.fake.targeted("edit") != "m2/" {
		t.Fatalf("edit: %v, named %q", res, h.fake.targeted("edit"))
	}
	m, err := st.GetMessage(fakeOwnChat, "m2", "")
	must(t, err)
	if m.Text != "fixture edited" || m.EditedTS == 0 {
		t.Errorf("the edit was not stored: %+v", m)
	}
	if res := h.ok("edit", params); res["status"] != StatusDone || h.fake.called("edit") != 1 {
		t.Errorf("the same key again: %v, %d calls", res, h.fake.called("edit"))
	}
	if !emitted(h, "message.changed", "m2") {
		t.Error("the edit sent no message.changed")
	}
	// Before the key is used: a message from someone else, a message or a
	// part that is not stored, a part that is not text, and empty text are
	// bad requests; another Chat is not the own Chat.
	for _, c := range []struct {
		params map[string]any
		code   string
	}{
		{map[string]any{"chat": ownChatID, "key": "E2", "message": "m9", "text": "fixture"}, protocol.CodeBadRequest},
		{map[string]any{"chat": ownChatID, "key": "E3", "message": "nope", "text": "fixture"}, protocol.CodeBadRequest},
		{map[string]any{"chat": ownChatID, "key": "E7", "message": "m1", "part": "z", "text": "fixture"}, protocol.CodeBadRequest},
		{map[string]any{"chat": ownChatID, "key": "E8", "message": "m1", "part": "b", "text": "fixture"}, protocol.CodeBadRequest},
		{map[string]any{"chat": otherChatID, "key": "E4", "message": "m2", "text": "fixture"}, protocol.CodeNotOwnChat},
		{map[string]any{"chat": ownChatID, "message": "m2", "text": "fixture"}, protocol.CodeKeyRequired},
		{map[string]any{"chat": ownChatID, "key": "E5", "message": "m2"}, protocol.CodeBadRequest},
		{map[string]any{"chat": ownChatID, "key": "E5", "message": "m2", "text": ""}, protocol.CodeBadRequest},
		{map[string]any{"chat": ownChatID, "key": "E6", "text": "fixture"}, protocol.CodeBadRequest},
	} {
		if _, code := h.call("edit", c.params); code != c.code {
			t.Errorf("edit %v answered %q, want %q", c.params, code, c.code)
		}
		if key, ok := c.params["key"]; ok {
			if res := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); res["status"] != StatusNeverStarted {
				t.Errorf("a refused edit stored its key %v: %v", key, res)
			}
		}
	}
	if h.fake.called("edit") != 1 {
		t.Errorf("refused edits reached the Network: %d", h.fake.called("edit"))
	}
	// The part named is the one edited.
	if res := h.ok("edit", map[string]any{"chat": ownChatID, "key": "E9", "message": "m1", "part": "a", "text": "fixture part"}); res["status"] != StatusDone || h.fake.targeted("edit") != "m1/a" {
		t.Errorf("edit of a part: %v, named %q", res, h.fake.targeted("edit"))
	}
}

// emitted reports whether events.since holds an event named name whose data
// names the message id.
func emitted(h *harness, name, id string) bool {
	h.t.Helper()
	for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
		ev := item.(map[string]any)
		if ev["event"] != name {
			continue
		}
		data, _ := ev["data"].(map[string]any)
		if data["id"] == id {
			return true
		}
		if m, ok := data["message"].(map[string]any); ok && m["id"] == id {
			return true
		}
	}
	return false
}

// TakesEdits is true on the fake, as on Instagram.
func (s *fakeSess) TakesEdits() bool { return true }

// noEditNet is the fake as WhatsApp, LinkedIn and X are: its Session has an
// Edit, as every bridge Session does, but the Network takes no edits.
type noEditNet struct{ *fakeNet }

type noEditSess struct{ *fakeSess }

func (noEditSess) TakesEdits() bool { return false }

func (n noEditNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	s, err := n.fakeNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	return noEditSess{s.(*fakeSess)}, nil
}

// On a Network that takes no edits, edit in the own Chat answers
// unsupported before its key is used, and nothing reaches the Network.
func TestEditOnANetworkThatTakesNoneIsUnsupported(t *testing.T) {
	dir, fake := signedIn(t)
	svc, err := New(dir, Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(&bytes.Buffer{}), nil, noEditNet{fake})
	must(t, err)
	must(t, svc.Start(context.Background()))
	t.Cleanup(svc.Close)
	h := &harness{t: t, dir: dir, fake: fake, svc: svc, out: &bytes.Buffer{}}
	st := svc.slotFor("fake", fakeAccount).st
	must(t, st.EnsureChat(fakeOwnChat, "", "dm"))
	_, err = st.InsertMessages([]store.Message{{Chat: fakeOwnChat, ID: "m2", Ref: "$2", Sender: fakeAccount, FromMe: true, TS: 2000, Kind: "text", Text: "fixture two"}}, false)
	must(t, err)
	if _, code := h.call("edit", map[string]any{"chat": ownChatID, "key": "NE1", "message": "m2", "text": "fixture"}); code != protocol.CodeUnsupported {
		t.Errorf("edit on a Network that takes none answered %q, want %s", code, protocol.CodeUnsupported)
	}
	if fake.called("edit") != 0 {
		t.Errorf("the edit reached the Network: %v", fake.calls)
	}
	if res := h.ok("send.status", map[string]any{"account": accountKey, "key": "NE1"}); res["status"] != StatusNeverStarted {
		t.Errorf("the refused edit used its key: %v", res)
	}
}
