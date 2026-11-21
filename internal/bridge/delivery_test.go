package bridge

import (
	"context"
	"strings"
	"testing"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

var fixtureRoom = roomIDFor(networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount})

// When the store fails, SendMessage must fail too. An event ID in the
// answer makes bridgev2 record the message as delivered and never hand it
// over again.
func TestStoreFailureIsNotReportedAsDelivered(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	ghost := m.GhostIntent(fixtureOther)
	m.st.Close() // the store now fails every call
	e, x := textEvent(m, ghost.GetMXID(), "m1", "fixture text", 1000)
	resp, err := ghost.SendMessage(ctx, fixtureRoom, e.Type, &e.Content, x)
	if err == nil {
		t.Errorf("a message the store lost was reported as delivered: %v", resp)
	}
	if sink.count("new") != 0 {
		t.Error("a message that was not stored was announced")
	}
	poll := &event.Content{Parsed: &event.PollStartEventContent{}}
	if _, err := ghost.SendMessage(ctx, fixtureRoom, event.EventUnstablePollStart, poll, x); err == nil {
		t.Error("an unsupported message the store lost was reported as delivered")
	}
	edit := &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture edit"}
	edit.SetEdit("$unknown")
	if _, err := ghost.SendMessage(ctx, fixtureRoom, event.EventMessage, &event.Content{Parsed: edit}, x); err == nil {
		t.Error("an edit the store lost was reported as delivered")
	}
	if _, err := m.BatchSend(ctx, fixtureRoom, &mautrix.ReqBeeperBatchSend{Events: []*event.Event{e}}, []*bridgev2.MatrixSendExtra{x}); err == nil {
		t.Error("a run of history the store lost was reported as delivered")
	}
}

// A poll, or any other content the stand-in does not read, leaves a row
// that says something arrived and holds none of its content.
func TestUnsupportedContentLeavesARow(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	ghost := m.GhostIntent(fixtureOther)
	poll := &event.Content{Parsed: &event.PollStartEventContent{}}
	poll.Parsed.(*event.PollStartEventContent).PollStart.Question.Text = "fixture question"
	meta := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: "p1", SenderID: fixtureOther}}
	resp, err := ghost.SendMessage(ctx, fixtureRoom, event.EventUnstablePollStart, poll, meta)
	if err != nil || resp.EventID == "" {
		t.Fatalf("SendMessage: %v", err)
	}
	msg, _ := m.st.GetMessage(fixtureChat, "p1", "")
	if msg == nil || msg.Kind != KindUnsupported || msg.Text != "" || msg.File != nil || msg.Sender != fixtureOther {
		t.Fatalf("the row for a poll: %+v", msg)
	}
	if chat, _ := m.st.GetChat(fixtureChat); chat == nil || chat.Unread != 1 || sink.count("new") != 1 {
		t.Errorf("the Chat does not show that something arrived: %+v, %v", chat, sink.events)
	}
	// The same in a run of history.
	old := &event.Event{Type: event.EventUnstablePollStart, Timestamp: 500, ID: "$p0", Sender: ghost.GetMXID(),
		Content: event.Content{Parsed: &event.PollStartEventContent{}}}
	oldMeta := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: "p0", SenderID: fixtureOther}}
	if _, err := m.BatchSend(ctx, fixtureRoom, &mautrix.ReqBeeperBatchSend{Events: []*event.Event{old}}, []*bridgev2.MatrixSendExtra{oldMeta}); err != nil {
		t.Fatal(err)
	}
	if msg, _ := m.st.GetMessage(fixtureChat, "p0", ""); msg == nil || msg.Kind != KindUnsupported || msg.TS != 500 {
		t.Fatalf("the row for a poll in history: %+v", msg)
	}
	// With no message ID there is nothing to store, and nothing was lost.
	if _, err := m.BotIntent().SendMessage(ctx, fixtureRoom, event.EventUnstablePollStart, poll, nil); err != nil {
		t.Fatal(err)
	}
	if _, messages, _ := m.st.Counts(); messages != 2 {
		t.Errorf("want 2 rows, got %d", messages)
	}
}

// The connector sends a poll vote as an event of the poll-response type
// whose content is a message with no body. It is not a message.
func TestPollVoteIsNotAMessage(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	ghost := m.GhostIntent(fixtureOther)
	vote := func() *event.Content {
		return &event.Content{
			Parsed: &event.MessageEventContent{RelatesTo: &event.RelatesTo{Type: event.RelReference, EventID: "$poll"}},
			Raw:    map[string]any{"org.matrix.msc3381.poll.response": map[string]any{"answers": []string{"fixture"}}},
		}
	}
	meta := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: "v1", SenderID: fixtureOther}}
	resp, err := ghost.SendMessage(ctx, fixtureRoom, event.EventUnstablePollResponse, vote(), meta)
	if err != nil || resp.EventID == "" {
		t.Fatalf("SendMessage: %v", err)
	}
	// The same in a run of the newest history, where a message would count as unread.
	old := &event.Event{Type: event.EventUnstablePollResponse, Timestamp: 500, ID: "$v0", Sender: ghost.GetMXID(), Content: *vote()}
	oldMeta := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: "v0", SenderID: fixtureOther}}
	if _, err := m.BatchSend(ctx, fixtureRoom, &mautrix.ReqBeeperBatchSend{Forward: true, Events: []*event.Event{old}}, []*bridgev2.MatrixSendExtra{oldMeta}); err != nil {
		t.Fatal(err)
	}
	if _, messages, _ := m.st.Counts(); messages != 0 {
		t.Errorf("a vote was stored as a message: %d rows", messages)
	}
	if chat, _ := m.st.GetChat(fixtureChat); chat != nil && chat.Unread != 0 {
		t.Errorf("a vote counted as unread: %d", chat.Unread)
	}
	if sink.count("new") != 0 {
		t.Errorf("a vote was announced as a new message: %v", sink.events)
	}
}

// The connector renders a poll's start as text. With its default settings
// the event has the plain message type and one extra field says it is a
// poll; with extensible events on, the type says so.
func TestPollStartKeepsItsTextAndSaysItIsAPoll(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	ghost := m.GhostIntent(fixtureOther)
	body := &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture question\n\n1. fixture option\n"}
	byField := &event.Content{Parsed: body, Raw: map[string]any{pollStartKey: map[string]any{"max_selections": 1}}}
	byType := &event.Content{Parsed: body}
	for i, c := range []struct {
		evtType event.Type
		content *event.Content
	}{{event.EventMessage, byField}, {event.EventUnstablePollStart, byType}} {
		msgID := networkid.MessageID([]string{"p1", "p2"}[i])
		meta := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: msgID, SenderID: fixtureOther}}
		if _, err := ghost.SendMessage(ctx, fixtureRoom, c.evtType, c.content, meta); err != nil {
			t.Fatal(err)
		}
		msg, _ := m.st.GetMessage(fixtureChat, string(msgID), "")
		if msg == nil || msg.Kind != KindPoll || msg.Text != body.Body {
			t.Errorf("%s: the row for a poll's start: %+v", c.evtType.Type, msg)
		}
	}
	if chat, _ := m.st.GetChat(fixtureChat); chat == nil || chat.Unread != 2 || sink.count("new") != 2 {
		t.Errorf("a poll's start must show as a new message: %+v, %v", chat, sink.events)
	}
	// A plain text message stays text.
	e, x := textEvent(m, ghost.GetMXID(), "m1", "fixture text", 1000)
	ghost.SendMessage(ctx, fixtureRoom, e.Type, &e.Content, x)
	if msg, _ := m.st.GetMessage(fixtureChat, "m1", ""); msg == nil || msg.Kind != "text" {
		t.Errorf("a text message: %+v", msg)
	}
}

// bridgev2's backfill passes a nil target when a reaction names a part that
// the run does not hold. A nil dereference there loses the whole run.
func TestReactionIDWithNoTarget(t *testing.T) {
	m, _ := newStandIn(t)
	first := m.GenerateReactionEventID(fixtureRoom, nil, fixtureOther, "+")
	second := m.GenerateReactionEventID(fixtureRoom, nil, fixtureOther, "+")
	if first == "" || first == second {
		t.Errorf("two reactions with no target got IDs %q and %q", first, second)
	}
	target := &database.Message{ID: "m1"}
	if a, b := m.GenerateReactionEventID(fixtureRoom, target, fixtureOther, "+"), m.GenerateReactionEventID(fixtureRoom, target, fixtureOther, "+"); a != b {
		t.Error("a reaction with a target must get the same ID each time")
	}
}

// An edit whose message never reached the store is kept as that message.
func TestEditOfAMessageNotStoredIsKept(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	ghost := m.GhostIntent(fixtureOther)
	edit := &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture edit"}
	edit.SetEdit("$never-stored")
	meta := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: "m9", SenderID: fixtureOther}}
	if _, err := ghost.SendMessage(ctx, fixtureRoom, event.EventMessage, &event.Content{Parsed: edit}, meta); err != nil {
		t.Fatal(err)
	}
	msg, _ := m.st.GetMessage(fixtureChat, "m9", "")
	if msg == nil || msg.Text != "fixture edit" || msg.EditedTS == 0 || sink.count("new") != 1 {
		t.Fatalf("the edit was dropped: %+v, %v", msg, sink.events)
	}
	// A second edit finds the row by the message's own ID.
	again := &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture edit two"}
	again.SetEdit("$never-stored")
	if _, err := ghost.SendMessage(ctx, fixtureRoom, event.EventMessage, &event.Content{Parsed: again}, meta); err != nil {
		t.Fatal(err)
	}
	if msg, _ = m.st.GetMessage(fixtureChat, "m9", ""); msg.Text != "fixture edit two" || sink.count("changed") != 1 {
		t.Fatalf("the second edit: %+v, %v", msg, sink.events)
	}
	if _, messages, _ := m.st.Counts(); messages != 1 {
		t.Errorf("want 1 row, got %d", messages)
	}
}

// bridgev2 sends an edit with the stored part as its MessageMeta and the
// part's event ID as the one replaced. It keeps that ID as the message's
// handle, so a later "delete for everyone" names it.
func TestEditKeptAsAMessageIsRemovedByTheOriginalID(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	ghost := m.GhostIntent(fixtureOther)
	edit := &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture edit"}
	edit.SetEdit("$orig")
	meta := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: "m9", SenderID: fixtureOther, MXID: "$orig"}}
	if _, err := ghost.SendMessage(ctx, fixtureRoom, event.EventMessage, &event.Content{Parsed: edit}, meta); err != nil {
		t.Fatal(err)
	}
	if msg, _ := m.st.GetMessage(fixtureChat, "m9", ""); msg == nil || msg.Ref != "$orig" || msg.Text != "fixture edit" {
		t.Fatalf("the edit kept as a message: %+v", msg)
	}
	removal := &event.Content{Parsed: &event.RedactionEventContent{Redacts: "$orig"}}
	if _, err := ghost.SendMessage(ctx, fixtureRoom, event.EventRedaction, removal, nil); err != nil {
		t.Fatal(err)
	}
	if msg, _ := m.st.GetMessage(fixtureChat, "m9", ""); msg == nil || !msg.Gone || msg.Text != "" || sink.count("gone") != 1 {
		t.Errorf("removing the original event did not remove the row: %+v, %v", msg, sink.events)
	}
}

// In a run of history an edit can come before or after the message it
// changes. Either way it finds the message.
func TestBatchAppliesAnEditToAMessageInTheSameRun(t *testing.T) {
	ctx := context.Background()
	m, _ := newStandIn(t)
	ghost := m.GhostIntent(fixtureOther)
	e1, x1 := textEvent(m, ghost.GetMXID(), "m1", "fixture first", 1000)
	body := &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture first, edited"}
	body.SetEdit(e1.ID)
	edit := &event.Event{Type: event.EventMessage, Sender: ghost.GetMXID(), Timestamp: 1500, ID: "$edit1", Content: event.Content{Parsed: body}}
	_, err := m.BatchSend(ctx, fixtureRoom, &mautrix.ReqBeeperBatchSend{Events: []*event.Event{edit, e1}}, []*bridgev2.MatrixSendExtra{x1, x1})
	if err != nil {
		t.Fatal(err)
	}
	msg, _ := m.st.GetMessage(fixtureChat, "m1", "")
	if msg == nil || msg.Text != "fixture first, edited" || msg.EditedTS != 1500 || msg.TS != 1000 {
		t.Fatalf("the edit in the run was not applied: %+v", msg)
	}
	// The row alone does not show the order: an edit read before its message
	// is kept as the message, and the row ends up the same. The counts show
	// that the edit found the message already stored.
	line, _ := m.calls.line()
	if !strings.Contains(line, "edit applied=1") || strings.Contains(line, "edit stored as a message") {
		t.Errorf("the edit was read before the message it changes: %s", line)
	}
	// An edit that names its message only by the event it replaces has no
	// other way to find it, so read too early it is dropped.
	e2, x2 := textEvent(m, ghost.GetMXID(), "m2", "fixture second", 2000)
	body2 := &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture second, edited"}
	body2.SetEdit(e2.ID)
	edit2 := &event.Event{Type: event.EventMessage, Sender: ghost.GetMXID(), Timestamp: 2500, ID: "$edit2", Content: event.Content{Parsed: body2}}
	if _, err := m.BatchSend(ctx, fixtureRoom, &mautrix.ReqBeeperBatchSend{Events: []*event.Event{edit2, e2}}, []*bridgev2.MatrixSendExtra{nil, x2}); err != nil {
		t.Fatal(err)
	}
	if msg, _ := m.st.GetMessage(fixtureChat, "m2", ""); msg == nil || msg.Text != "fixture second, edited" || msg.EditedTS != 2500 {
		t.Errorf("an edit with no message ID, ahead of its message in the run: %+v", msg)
	}
	if _, messages, _ := m.st.Counts(); messages != 2 {
		t.Errorf("want 2 rows, got %d", messages)
	}
	if chat, _ := m.st.GetChat(fixtureChat); chat.Unread != 0 {
		t.Errorf("older history counted as unread: %d", chat.Unread)
	}
}
