package bridge

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Fixture IDs. The 555 numbers are not real.
const (
	fixtureAccount = "15555550100"
	fixtureOther   = "15555550123"
	fixtureChat    = "15555550123@s.whatsapp.net"
	fixtureOwnChat = "15555550100@s.whatsapp.net"
)

// recSink records which events the stand-in sent to Companion.
type recSink struct {
	mu     sync.Mutex
	events []string
	// onNew, when set, runs as each new message is announced, while
	// bridgev2 is still delivering it.
	onNew func(store.Message)
	// onChat, when set, runs as each Chat change is announced.
	onChat func(chat, reason string)
}

func (r *recSink) note(e string) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *recSink) count(e string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, got := range r.events {
		if got == e {
			n++
		}
	}
	return n
}

func (r *recSink) reset() {
	r.mu.Lock()
	r.events = nil
	r.mu.Unlock()
}

func (r *recSink) State(state, code string) { r.note("state " + state) }
func (r *recSink) ChatChanged(chat, reason string) {
	r.note("chat " + reason)
	r.mu.Lock()
	hook := r.onChat
	r.mu.Unlock()
	if hook != nil {
		hook(chat, reason)
	}
}
func (r *recSink) ChatGone(chat string) { r.note("chat gone") }
func (r *recSink) MessageNew(m store.Message) {
	r.note("new")
	r.mu.Lock()
	hook := r.onNew
	r.mu.Unlock()
	if hook != nil {
		hook(m)
	}
}
func (r *recSink) MessageChanged(chat, id, part string) { r.note("changed") }
func (r *recSink) MessageGone(chat, id, part string)    { r.note("gone") }
func (r *recSink) Progress(p core.Progress)             { r.note("progress") }
func (r *recSink) Typing(chat, sender string, typing bool, timeout time.Duration) {
	r.note(fmt.Sprintf("typing %s %s %v %v", chat, sender, typing, timeout))
}

func newStandIn(t *testing.T) (*matrix, *recSink) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	sink := &recSink{}
	m := &matrix{st: st, sink: sink, dir: dir}
	m.percent.Store(-1)
	m.isOwn = func(user networkid.UserID) bool { return user == fixtureAccount }
	return m, sink
}

func textEvent(m *matrix, sender id.UserID, msgID, text string, ts int64) (*event.Event, *bridgev2.MatrixSendExtra) {
	evt := &event.Event{
		Type: event.EventMessage, Sender: sender, Timestamp: ts,
		ID:      m.GenerateDeterministicEventID("", networkid.PortalKey{}, networkid.MessageID(msgID), ""),
		Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: text}},
	}
	user := networkid.UserID(fixtureOther)
	if sender == ownerMXID {
		user = fixtureAccount
	}
	extra := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{
		ID: networkid.MessageID(msgID), SenderID: user, Timestamp: time.UnixMilli(ts),
	}}
	return evt, extra
}

// TestStandInCarriesWhatBridgev2Sends walks the calls a real sign-in makes,
// in the shapes bridgev2 makes them: a room for a Chat, a person's name, a
// run of history, the Owner's read mark, then a live message, an edit, a
// reaction and two removals.
func TestStandInCarriesWhatBridgev2Sends(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	key := networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount}
	room := m.GenerateDeterministicRoomID(key)
	bot, ghost := m.BotIntent(), m.GhostIntent(fixtureOther)
	owner, _, err := m.NewUserIntent(ctx, ownerMXID, "")
	if err != nil || !owner.IsDoublePuppet() || owner.GetMXID() != ownerMXID {
		t.Fatalf("the Owner's intent: %v", err)
	}

	// The room, named in its first state as bridgev2 names it.
	got, err := bot.CreateRoom(ctx, &mautrix.ReqCreateRoom{
		IsDirect: true, BeeperLocalRoomID: room,
		InitialState: []*event.Event{{Type: event.StateRoomName, Content: event.Content{Parsed: &event.RoomNameEventContent{Name: "Fixture Person"}}}},
	})
	if err != nil || got != room {
		t.Fatalf("CreateRoom: %v %v", got, err)
	}
	chat, _ := m.st.GetChat(fixtureChat)
	if chat == nil || chat.Name != "Fixture Person" || chat.Kind != "dm" || chat.Receiver != fixtureAccount {
		t.Fatalf("the Chat after CreateRoom: %+v", chat)
	}
	if err := ghost.SetDisplayName(ctx, "Fixture Person"); err != nil || m.st.ContactName(fixtureOther) != "Fixture Person" {
		t.Fatalf("the person's name was not kept: %v", err)
	}

	// The newest history: two messages from the other person around one
	// from the Owner, and a reaction on the first. bridgev2 has not marked
	// the run read, so the other person's two messages are unread.
	e1, x1 := textEvent(m, ghost.GetMXID(), "m1", "first", 1000)
	e2, x2 := textEvent(m, ownerMXID, "m2", "second", 2000)
	e3, x3 := textEvent(m, ghost.GetMXID(), "m3", "third", 3000)
	react := &event.Event{
		Type: event.EventReaction, Sender: ownerMXID, Timestamp: 1010, ID: "$r1",
		Content: event.Content{Parsed: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: e1.ID, Key: "+"}}},
	}
	xr := &bridgev2.MatrixSendExtra{ReactionMeta: &database.Reaction{MessageID: "m1", SenderID: fixtureAccount}}
	resp, err := m.BatchSend(ctx, room, &mautrix.ReqBeeperBatchSend{Forward: true, Events: []*event.Event{react, e1, e2, e3}},
		[]*bridgev2.MatrixSendExtra{xr, x1, x2, x3})
	if err != nil || len(resp.EventIDs) != 4 {
		t.Fatalf("BatchSend: %v", err)
	}
	page, _ := m.st.Page(fixtureChat, nil, 10)
	if len(page) != 3 || page[0].ID != "m3" || page[2].ID != "m1" || !page[1].FromMe || page[0].FromMe {
		t.Fatalf("history was not stored in order with its senders: %+v", page)
	}
	if len(page[2].Reactions) != 1 || !page[2].Reactions[0].FromMe {
		t.Fatalf("the reaction in the run was not stored: %+v", page[2].Reactions)
	}
	if chat, _ = m.st.GetChat(fixtureChat); chat.Unread != 2 || chat.LastTS != 3000 {
		t.Fatalf("after unread history: unread %d, last %d", chat.Unread, chat.LastTS)
	}
	if sink.count("new") != 0 || sink.count("chat history") != 1 {
		t.Fatalf("history must send one Chat event and no message events: %v", sink.events)
	}

	// The phone says the Owner read up to the first message.
	if err := owner.MarkRead(ctx, room, e1.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if chat, _ = m.st.GetChat(fixtureChat); chat.Unread != 1 {
		t.Fatalf("after the Owner's read mark: unread %d, want 1", chat.Unread)
	}
	// Someone else's read receipt changes nothing.
	ghost.MarkRead(ctx, room, e3.ID, time.Now())
	if chat, _ = m.st.GetChat(fixtureChat); chat.Unread != 1 {
		t.Fatalf("another person's receipt changed unread to %d", chat.Unread)
	}

	// Older history, and a run bridgev2 marked read, never count as unread.
	e0, x0 := textEvent(m, ghost.GetMXID(), "m0", "older", 500)
	if _, err := m.BatchSend(ctx, room, &mautrix.ReqBeeperBatchSend{Events: []*event.Event{e0}}, []*bridgev2.MatrixSendExtra{x0}); err != nil {
		t.Fatal(err)
	}
	e00, x00 := textEvent(m, ghost.GetMXID(), "m00", "oldest", 400)
	if _, err := m.BatchSend(ctx, room, &mautrix.ReqBeeperBatchSend{Forward: true, MarkReadBy: ownerMXID, Events: []*event.Event{e00}}, []*bridgev2.MatrixSendExtra{x00}); err != nil {
		t.Fatal(err)
	}
	if chat, _ = m.st.GetChat(fixtureChat); chat.Unread != 1 {
		t.Fatalf("older history changed unread to %d", chat.Unread)
	}

	// A live message from the other person.
	e4, x4 := textEvent(m, ghost.GetMXID(), "m4", "fourth", 4000)
	sent, err := ghost.SendMessage(ctx, room, e4.Type, &e4.Content, x4)
	if err != nil {
		t.Fatal(err)
	}
	if chat, _ = m.st.GetChat(fixtureChat); chat.Unread != 2 || sink.count("new") != 1 {
		t.Fatalf("live message: unread %d, events %v", chat.Unread, sink.events)
	}
	// The same message again is not stored or announced twice.
	ghost.SendMessage(ctx, room, e4.Type, &e4.Content, x4)
	if sink.count("new") != 1 {
		t.Fatal("one message was announced twice")
	}

	// An edit of it, the way bridgev2 sends one.
	edit := &event.MessageEventContent{MsgType: event.MsgText, Body: "fourth, edited"}
	edit.SetEdit(sent.EventID)
	if _, err := ghost.SendMessage(ctx, room, event.EventMessage, &event.Content{Parsed: edit}, x4); err != nil {
		t.Fatal(err)
	}
	if msg, _ := m.st.GetMessage(fixtureChat, "m4", ""); msg == nil || msg.Text != "fourth, edited" || msg.EditedTS == 0 || sink.count("changed") != 1 {
		t.Fatalf("the edit was not applied: %+v", msg)
	}

	// A live reaction, then its removal, then the message's removal.
	live, err := ghost.SendMessage(ctx, room, event.EventReaction, &event.Content{Parsed: &event.ReactionEventContent{
		RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: sent.EventID, Key: "+"},
	}}, &bridgev2.MatrixSendExtra{ReactionMeta: &database.Reaction{MessageID: "m4", SenderID: fixtureOther}})
	if err != nil {
		t.Fatal(err)
	}
	if msg, _ := m.st.GetMessage(fixtureChat, "m4", ""); len(msg.Reactions) != 1 || msg.Reactions[0].FromMe {
		t.Fatalf("the live reaction was not stored: %+v", msg.Reactions)
	}
	redact := func(target id.EventID) {
		t.Helper()
		if _, err := ghost.SendMessage(ctx, room, event.EventRedaction, &event.Content{Parsed: &event.RedactionEventContent{Redacts: target}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	redact(live.EventID)
	if msg, _ := m.st.GetMessage(fixtureChat, "m4", ""); len(msg.Reactions) != 0 || msg.Gone {
		t.Fatalf("removing the reaction: %+v", msg)
	}
	redact(sent.EventID)
	if msg, _ := m.st.GetMessage(fixtureChat, "m4", ""); !msg.Gone || msg.Text != "" || sink.count("gone") != 1 {
		t.Fatalf("removing the message: %+v", msg)
	}

	// A notice from the bridge itself carries no message ID and is not a message.
	bot.SendMessage(ctx, room, event.EventMessage, &event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgNotice, Body: "notice"}}, nil)
	if _, messages, _ := m.st.Counts(); messages != 6 {
		t.Fatalf("want 6 messages stored, got %d", messages)
	}

	// The counts name each call and nothing else.
	line, changed := m.calls.line()
	for _, want := range []string{"BatchSend=3", "BatchSend forward=2", "BatchSend events=6", "BatchSend messages stored=5", "CreateRoom dm=1",
		"MarkRead by the Owner=1", "SendMessage m.room.message=4", "SendMessage m.reaction=1", "SendMessage m.room.redaction=2",
		"message stored=1", "message already stored=1", "edit applied=1", "reaction stored=2", "reaction removed=1", "message removed=1",
		"message dropped: no message ID from the connector=1", "SetDisplayName=1"} {
		if !strings.Contains(line, want) {
			t.Errorf("the call counts lack %q: %s", want, line)
		}
	}
	for _, never := range []string{"555", "Fixture", "first", "$", "@"} {
		if strings.Contains(line, never) {
			t.Errorf("the call counts hold %q: %s", never, line)
		}
	}
	if _, again := m.calls.line(); !changed || again {
		t.Error("line must report a change once")
	}
}

// ownOnly is the WhatsApp adapter with a fixed own Chat and its writes
// kept to that Chat, as every Network but WhatsApp has them, so the closed
// gate can be tested without a signed-in account.
type ownOnly struct{ WhatsApp }

func (ownOnly) WritesAnyChat() bool { return false }

func (ownOnly) IsOwnChat(_ *bridgev2.UserLogin, portal networkid.PortalID) bool {
	return portal == fixtureOwnChat
}

// TestDeliverRefusesEveryRoomButTheOwnChat fails if the gate in deliver is
// removed: the Session has no bridge, so an event that got past the gate
// would stop the test with a nil bridge.
func TestDeliverRefusesEveryRoomButTheOwnChat(t *testing.T) {
	s := &Session{ad: ownOnly{}}
	rooms := []id.RoomID{
		roomIDFor(networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount}),
		roomIDFor(networkid.PortalKey{ID: "15555550100-1600000000@g.us"}),
		"!not-a-chat:companion.local",
		"",
	}
	for _, room := range rooms {
		for _, evtType := range []event.Type{event.EventMessage, event.EventReaction, event.EventRedaction, event.EphemeralEventReceipt} {
			err := s.deliver(context.Background(), nil, &event.Event{Type: evtType, RoomID: room, Sender: ownerMXID})
			if !core.IsNotSent(err) {
				t.Errorf("%s to room %q: want a sure refusal, got %v", evtType.Type, room, err)
			}
		}
	}
	// With the real adapter and no signed-in account, the own Chat's room is refused too.
	real := &Session{ad: WhatsApp{}}
	own := roomIDFor(networkid.PortalKey{ID: fixtureOwnChat, Receiver: fixtureAccount})
	if err := real.deliver(context.Background(), nil, &event.Event{Type: event.EventMessage, RoomID: own}); !core.IsNotSent(err) {
		t.Errorf("signed out: want a sure refusal, got %v", err)
	}
}

func TestConnectorSettings(t *testing.T) {
	built, err := WhatsApp{Device: DeviceName("Test Mac")}.Connector()
	if err != nil {
		t.Fatal(err)
	}
	conn := built.(*connector.WhatsAppConnector)
	if conn.Config.OSName != "Companion (Test Mac)" {
		t.Errorf("device name: %q", conn.Config.OSName)
	}
	hs := conn.Config.HistorySync
	if !hs.RequestFullSync || hs.FullSyncConfig.DaysLimit <= 0 || hs.FullSyncConfig.SizeLimit <= 0 || hs.FullSyncConfig.StorageQuota <= 0 {
		t.Errorf("full history is not asked for: %+v", hs)
	}
	if hs.MaxInitialConversations != -1 || !hs.BackwardsOnDemand {
		t.Errorf("history settings: %+v", hs)
	}
	jid := types.NewJID(fixtureOther, types.DefaultUserServer)
	if name := conn.Config.FormatDisplayname(jid, "+"+fixtureOther, types.ContactInfo{PushName: "Fixture Person"}); name != "Fixture Person" {
		t.Errorf("a person's name: %q", name)
	}
}
