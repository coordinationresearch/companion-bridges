package bridge

import (
	"context"
	"testing"
	"time"

	"go.mau.fi/util/jsontime"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// rulesClient is the fake connector's client with the Chat rules a test
// sets in place of its own.
type rulesClient struct {
	*xClient
	rules func(*event.RoomFeatures)
}

func (c *rulesClient) GetCapabilities(ctx context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	caps := c.xClient.GetCapabilities(ctx, portal)
	c.rules(caps)
	return caps
}

// waWithRules is waSignedInWithChats with the Chat rules rules sets.
func waWithRules(t *testing.T, rules func(*event.RoomFeatures)) *xHarness {
	t.Helper()
	h := startFake(t, "whatsapp", func(conn *xConn) Adapter {
		conn.wrap = func(c *xClient) bridgev2.NetworkAPI { return &rulesClient{xClient: c, rules: rules} }
		return waFake{conn: conn}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	now := time.Now()
	h.message(xDMKey, "x-dm-1", xOther, textMessage("fixture from them"), now.Add(-3*time.Minute))
	h.message(xDMKey, "x-dm-2", xAccount, textMessage("fixture from me"), now.Add(-2*time.Minute))
	return h
}

// pageRow is one message of a Chat's first page, by ID.
func (h *xHarness) pageRow(chat, id string) map[string]any {
	h.t.Helper()
	for _, m := range h.page(chat) {
		if m["id"] == id {
			return m
		}
	}
	h.t.Fatalf("message %s is not in %s", id, chat)
	return nil
}

// On WhatsApp an edit and a delete of the account's own message go to the
// Network through bridgev2, once per key, in a one-to-one Chat and a group,
// and the stored message shows each.
func TestWhatsAppEditsAndDeletesTheAccountsOwnMessages(t *testing.T) {
	h := waSignedInWithChats(t)
	before := len(h.conn.written())
	if res := h.ok("edit", map[string]any{"chat": waDMChat, "key": "e1", "message": "x-dm-2", "text": "fixture edited"}); res["status"] != core.StatusDone {
		t.Fatalf("edit: %v", res)
	}
	if got := h.conn.written()[before:]; len(got) != 1 || got[0] != "edit "+xDM {
		t.Errorf("the edit reached the Network as %v", got)
	}
	if m := h.pageRow(waDMChat, "x-dm-2"); m["text"] != "fixture edited" || m["edited_ts"] == nil {
		t.Errorf("the edit was not stored: %v", m)
	}
	before = len(h.conn.written())
	if res := h.ok("delete", map[string]any{"chat": waGroupChat, "key": "d1", "message": "x-g-2"}); res["status"] != core.StatusDone {
		t.Fatalf("delete: %v", res)
	}
	if got := h.conn.written()[before:]; len(got) != 1 || got[0] != "delete "+xGroup {
		t.Errorf("the delete reached the Network as %v", got)
	}
	if m := h.pageRow(waGroupChat, "x-g-2"); m["gone"] != true || m["text"] != "" {
		t.Errorf("the delete was not stored: %v", m)
	}
	// Each key again answers done and reaches nothing.
	before = len(h.conn.written())
	for method, params := range map[string]map[string]any{
		"edit":   {"chat": waDMChat, "key": "e1", "message": "x-dm-2", "text": "fixture edited"},
		"delete": {"chat": waGroupChat, "key": "d1", "message": "x-g-2"},
	} {
		if res := h.ok(method, params); res["status"] != core.StatusDone {
			t.Errorf("%s with its key again: %v", method, res)
		}
	}
	if got := h.conn.written()[before:]; len(got) != 0 {
		t.Errorf("a key reached the Network twice: %v", got)
	}
	// A new key on the removed message is refused, and reaches nothing.
	if res := h.ok("delete", map[string]any{"chat": waGroupChat, "key": "d2", "message": "x-g-2"}); res["status"] != core.StatusNotDone {
		t.Errorf("a delete of a removed message: %v", res)
	}
	// Someone else's message is refused before the key is used.
	for method, params := range map[string]map[string]any{
		"edit":   {"chat": waDMChat, "key": "e3", "message": "x-dm-1", "text": "fixture"},
		"delete": {"chat": waDMChat, "key": "d3", "message": "x-dm-1"},
	} {
		if _, code := h.call(method, params); code != protocol.CodeBadRequest {
			t.Errorf("%s of someone else's message answered %q", method, code)
		}
		if st := h.ok("send.status", map[string]any{"account": waAccountID, "key": params["key"]}); st["status"] != core.StatusNeverStarted {
			t.Errorf("a refused %s used its key: %v", method, st)
		}
	}
	if got := h.conn.written()[before:]; len(got) != 0 {
		t.Errorf("refused writes reached the Network: %v", got)
	}
}

// A Chat whose rules take no edit or no delete for everyone, as an X Chat
// without its encryption keys, and a message past the Network's time for
// either, answer not_done and reach nothing: bridgev2 does not check a
// delete's rules itself, and X's connector would remove the message only for
// the account.
func TestEditAndDeleteKeepTheChatsRules(t *testing.T) {
	for name, c := range map[string]struct {
		rules func(*event.RoomFeatures)
	}{
		"no edits or deletes": {func(f *event.RoomFeatures) {
			f.Edit, f.Delete = event.CapLevelRejected, event.CapLevelRejected
		}},
		"past the time": {func(f *event.RoomFeatures) {
			f.EditMaxAge, f.DeleteMaxAge = ptr.Ptr(jsontime.S(time.Minute)), ptr.Ptr(jsontime.S(time.Minute))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			h := waWithRules(t, c.rules)
			before := len(h.conn.written())
			if res := h.ok("edit", map[string]any{"chat": waDMChat, "key": "e1", "message": "x-dm-2", "text": "fixture edited"}); res["status"] != core.StatusNotDone {
				t.Errorf("edit: %v", res)
			}
			if res := h.ok("delete", map[string]any{"chat": waDMChat, "key": "d1", "message": "x-dm-2"}); res["status"] != core.StatusNotDone {
				t.Errorf("delete: %v", res)
			}
			if got := h.conn.written()[before:]; len(got) != 0 {
				t.Errorf("refused writes reached the Network: %v", got)
			}
			if m := h.pageRow(waDMChat, "x-dm-2"); m["text"] != "fixture from me" || m["gone"] != nil || m["edited_ts"] != nil {
				t.Errorf("a refused write changed the stored message: %v", m)
			}
		})
	}
}
