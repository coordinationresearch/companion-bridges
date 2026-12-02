package bridge

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/util/jsontime"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/simplevent"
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

// goneEvents counts the message.gone events the program sent for message.
func (h *xHarness) goneEvents(message string) int {
	h.t.Helper()
	n := 0
	for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
		ev := item.(map[string]any)
		if data, _ := ev["data"].(map[string]any); ev["event"] == "message.gone" && data["id"] == message {
			n++
		}
	}
	return n
}

// A delete of one part of the account's own message in two parts removes
// the whole message, bridgev2's record of it included: a reply to its other
// part is refused and reaches nothing, as a reply to a removed message, and
// the Network's own report of the removal sends no second message.gone.
func TestDeleteDropsEveryPartFromTheBridge(t *testing.T) {
	h := waSignedInWithChats(t)
	two := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{
		{Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture part one"}},
		{ID: "p2", Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture part two"}},
	}}
	h.message(xDMKey, "x-dm-3", xAccount, two, time.Now().Add(-time.Minute))
	if res := h.ok("delete", map[string]any{"chat": waDMChat, "key": "d1", "message": "x-dm-3"}); res["status"] != core.StatusDone {
		t.Fatalf("delete: %v", res)
	}
	if n := h.goneEvents("x-dm-3"); n != 2 {
		t.Errorf("the delete sent %d message.gone events, want one per part", n)
	}
	before := len(h.conn.written())
	reply := map[string]any{"chat": waDMChat, "key": "r1", "text": "fixture reply", "reply_to": "x-dm-3", "reply_to_part": "p2"}
	if res := h.ok("send", reply); res["status"] != core.StatusNotDone {
		t.Errorf("a reply to the removed message's other part: %v", res)
	}
	if got := h.conn.written()[before:]; len(got) != 0 {
		t.Errorf("the reply reached the Network: %v", got)
	}
	h.remote(&simplevent.MessageRemove{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventMessageRemove, PortalKey: xDMKey,
			Sender: (&xClient{}).sender(xAccount), Timestamp: time.Now()},
		TargetMessage: "x-dm-3",
	})
	if n := h.goneEvents("x-dm-3"); n != 2 {
		t.Errorf("after the Network reported the removal: %d message.gone events, want 2", n)
	}
}

// An edit or delete of the account's own message sent from another device,
// asked as Companion hears of it while bridgev2 is still delivering it,
// waits for bridgev2 to finish and goes to the Network. Looked up any
// sooner, bridgev2 holds no record of the message, and the key would answer
// not_done for good.
func TestEditAndDeleteWaitForTheOwnMessageBeingDelivered(t *testing.T) {
	for method, params := range map[string]map[string]any{
		"edit":   {"chat": waDMChat, "key": "w1", "message": "x-dm-3", "text": "fixture edited"},
		"delete": {"chat": waDMChat, "key": "w1", "message": "x-dm-3"},
	} {
		t.Run(method, func(t *testing.T) {
			h := waSignedInWithChats(t)
			done := make(chan map[string]any, 1)
			early := false
			var once sync.Once
			h.eventHook(func(ev protocol.Event) {
				var data struct{ Message struct{ ID string } }
				if ev.Event != "message.new" || json.Unmarshal(ev.Data, &data) != nil || data.Message.ID != "x-dm-3" {
					return
				}
				once.Do(func() {
					go func() {
						res, code := h.call(method, params)
						if code != "" {
							res = map[string]any{"code": code}
						}
						done <- res
					}()
					select {
					case res := <-done:
						early = true
						done <- res
					case <-time.After(300 * time.Millisecond):
					}
				})
			})
			before := len(h.conn.written())
			h.message(xDMKey, "x-dm-3", xAccount, textMessage("fixture from another device"), time.Now())
			res := <-done
			if early {
				t.Errorf("%s answered %v while bridgev2 was still delivering the message", method, res)
			}
			if res["status"] != core.StatusDone {
				t.Errorf("%s: %v", method, res)
			}
			if got := h.conn.written()[before:]; len(got) != 1 || got[0] != method+" "+xDM {
				t.Errorf("the %s reached the Network as %v", method, got)
			}
		})
	}
}

// A delete checks the Chat's rules in the same turn of the portal's queue
// that hands the Network the removal: a delete within the Network's time
// when it was asked, held back by a slow event in the Chat until the time
// ran out, answers not_done and reaches nothing. bridgev2 does not check a
// removal's rules itself.
func TestDeleteChecksTheRulesInTheTurnItGoesIn(t *testing.T) {
	var late atomic.Bool
	checked := make(chan struct{}, 1)
	h := waWithRules(t, func(f *event.RoomFeatures) {
		if late.Load() {
			f.DeleteMaxAge = ptr.Ptr(jsontime.S(time.Minute))
		}
		select {
		case checked <- struct{}{}:
		default:
		}
	})
	ctx := context.Background()
	sess := h.session()
	login := sess.login()
	portal, err := sess.portal(ctx, login, xDM)
	if err != nil {
		t.Fatal(err)
	}
	held, release, slow := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		slow <- sess.inTurn(login, portal, func(context.Context, *bridgev2.Portal) error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held
	select {
	case <-checked:
	default:
	}
	before := len(h.conn.written())
	done := make(chan map[string]any, 1)
	go func() {
		res, _ := h.call("delete", map[string]any{"chat": waDMChat, "key": "d1", "message": "x-dm-2"})
		done <- res
	}()
	// Any check the delete makes before its turn, then the time runs out.
	select {
	case <-checked:
	case <-time.After(300 * time.Millisecond):
	}
	late.Store(true)
	close(release)
	if err := <-slow; err != nil {
		t.Fatalf("the slow event: %v", err)
	}
	if res := <-done; res["status"] != core.StatusNotDone {
		t.Errorf("a delete whose time ran out in the queue: %v", res)
	}
	if got := h.conn.written()[before:]; len(got) != 0 {
		t.Errorf("the delete reached the Network: %v", got)
	}
	if m := h.pageRow(waDMChat, "x-dm-2"); m["gone"] != nil || m["text"] != "fixture from me" {
		t.Errorf("a refused delete changed the stored message: %v", m)
	}
}
