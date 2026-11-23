package core

import (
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
	return s.net.sendErr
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
	// A message from someone else is not the account's to edit.
	if res := h.ok("edit", map[string]any{"chat": ownChatID, "key": "E2", "message": "m9", "text": "fixture"}); res["status"] != StatusNotDone {
		t.Errorf("an edit of another person's message: %v", res)
	}
	if res := h.ok("edit", map[string]any{"chat": ownChatID, "key": "E3", "message": "nope", "text": "fixture"}); res["status"] != StatusNotDone {
		t.Errorf("an edit of a message that is not stored: %v", res)
	}
	if h.fake.called("edit") != 1 {
		t.Errorf("refused edits reached the Network: %d", h.fake.called("edit"))
	}
	for _, c := range []struct {
		params map[string]any
		code   string
	}{
		{map[string]any{"chat": otherChatID, "key": "E4", "message": "m2", "text": "fixture"}, protocol.CodeNotOwnChat},
		{map[string]any{"chat": ownChatID, "message": "m2", "text": "fixture"}, protocol.CodeKeyRequired},
		{map[string]any{"chat": ownChatID, "key": "E5", "message": "m2"}, protocol.CodeBadRequest},
		{map[string]any{"chat": ownChatID, "key": "E6", "text": "fixture"}, protocol.CodeBadRequest},
	} {
		if _, code := h.call("edit", c.params); code != c.code {
			t.Errorf("edit %v answered %q, want %q", c.params, code, c.code)
		}
	}
	if res := h.ok("send.status", map[string]any{"account": accountKey, "key": "E4"}); res["status"] != StatusNeverStarted {
		t.Errorf("a refused edit stored its key: %v", res)
	}
}
