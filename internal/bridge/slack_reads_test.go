package bridge

import (
	"context"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// A read of a Slack thread (thread_marked, a receipt with a thread root)
// never moves its Chat's read point, back or forward, and its unread count
// stays as the Chat's own read left it. A thread reply counts toward the
// Chat's unread as any message does. This runs through bridgev2's own
// receipt handling, as the connector's receipts do.
func TestSlackThreadReadLeavesTheChatsReadPoint(t *testing.T) {
	sess, _, st := openSlack(t)
	login := sess.login()
	key := networkid.PortalKey{ID: slChannel}
	remote := func(evt bridgev2.RemoteEvent) {
		t.Helper()
		if res := login.QueueRemoteEvent(evt); !res.Success && !res.Ignored {
			t.Fatalf("%T was not handled: %+v", evt, res)
		}
	}
	message := func(msgID string, ms int64, thread string, mentions *event.Mentions) {
		t.Helper()
		conv := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
			Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "invented", Mentions: mentions},
		}}}
		if thread != "" {
			root := networkid.MessageID(thread)
			conv.ThreadRoot = &root
		}
		remote(&simplevent.Message[*bridgev2.ConvertedMessage]{
			EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventMessage, PortalKey: key,
				Sender: bridgev2.EventSender{Sender: slOther}, Timestamp: time.UnixMilli(ms)},
			ID: networkid.MessageID(msgID), Data: conv,
			ConvertMessageFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data *bridgev2.ConvertedMessage) (*bridgev2.ConvertedMessage, error) {
				return data, nil
			},
		})
	}
	read := func(target, thread string, ms int64) {
		t.Helper()
		remote(&simplevent.Receipt{
			EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventReadReceipt, PortalKey: key,
				Sender: bridgev2.EventSender{IsFromMe: true, SenderLogin: slAccount, Sender: slSelf}, Timestamp: time.UnixMilli(ms)},
			LastTarget: networkid.MessageID(target), ThreadRoot: networkid.MessageID(thread),
		})
	}
	state := func() (unread, mentions int, readID string, readTS int64) {
		t.Helper()
		c, err := st.GetChat(slChannel)
		if err != nil || c == nil {
			t.Fatalf("the channel: %+v, %v", c, err)
		}
		n, err := st.UnreadMentions(slChannel)
		if err != nil {
			t.Fatal(err)
		}
		return c.Unread, n, c.ReadID, c.ReadTS
	}

	message("root", 1000, "", nil)
	message("reply-old", 2000, "root", nil)
	message("main-mention", 3000, "", &event.Mentions{Room: true})
	message("main-last", 4000, "", nil)
	if unread, mentions, _, _ := state(); unread != 4 || mentions != 1 {
		t.Fatalf("before any read: unread %d, mentions %d", unread, mentions)
	}
	read("main-last", "", 4100)
	if unread, mentions, readID, readTS := state(); unread != 0 || mentions != 0 || readID != "main-last" || readTS != 4000 {
		t.Fatalf("after reading the channel: unread %d, mentions %d, read %s at %d", unread, mentions, readID, readTS)
	}
	// Reading the old thread leaves the channel read.
	read("reply-old", "root", 5000)
	if unread, mentions, readID, readTS := state(); unread != 0 || mentions != 0 || readID != "main-last" || readTS != 4000 {
		t.Errorf("after reading an old thread: unread %d, mentions %d, read %s at %d", unread, mentions, readID, readTS)
	}
	// A new reply and a new channel message are unread, and reading the
	// thread up to its new reply reads neither.
	message("reply-new", 6000, "root", nil)
	message("main-new", 5500, "", &event.Mentions{Room: true})
	read("reply-new", "root", 6100)
	if unread, mentions, readID, readTS := state(); unread != 2 || mentions != 1 || readID != "main-last" || readTS != 4000 {
		t.Errorf("after reading the thread to its new reply: unread %d, mentions %d, read %s at %d", unread, mentions, readID, readTS)
	}
	sess.mx.calls.mu.Lock()
	got := sess.mx.calls.n["MarkThreadRead (dropped)"]
	sess.mx.calls.mu.Unlock()
	if got != 2 {
		t.Errorf("thread reads reached the stand-in %d times", got)
	}
}

// An edit says again whom its message mentions: an edit that takes the
// mention away clears mentions_me, one that adds a mention sets it, and an
// edit stored as the message, whose message never reached the store, sets
// it from its own content. The unread mention count follows.
func TestStandInEditsUpdateMentions(t *testing.T) {
	ctx := context.Background()
	m, _ := newStandIn(t)
	m.mentions = true
	key := networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount}
	room := m.GenerateDeterministicRoomID(key)
	if _, err := m.BotIntent().CreateRoom(ctx, &mautrix.ReqCreateRoom{BeeperLocalRoomID: room}); err != nil {
		t.Fatal(err)
	}
	ghost := m.GhostIntent(fixtureOther)
	send := func(msgID string, ts int64, mentions *event.Mentions) {
		t.Helper()
		evt, extra := textEvent(m, ghost.GetMXID(), msgID, "invented", ts)
		evt.Content.Parsed.(*event.MessageEventContent).Mentions = mentions
		if _, err := ghost.SendMessage(ctx, room, evt.Type, &evt.Content, extra); err != nil {
			t.Fatal(err)
		}
	}
	// edit sends an edit in bridgev2's shape (SetEdit): the outer content
	// names no one, the new content everyone the message mentions now.
	edit := func(msgID string, ts int64, mentions *event.Mentions) {
		t.Helper()
		content := &event.MessageEventContent{MsgType: event.MsgText, Body: "invented, edited", Mentions: mentions}
		content.SetEdit(m.GenerateDeterministicEventID("", networkid.PortalKey{}, networkid.MessageID(msgID), ""))
		evt, extra := textEvent(m, ghost.GetMXID(), msgID, "", ts)
		evt.Content.Parsed = content
		if _, err := ghost.SendMessage(ctx, room, evt.Type, &evt.Content, extra); err != nil {
			t.Fatal(err)
		}
	}
	mentions := func(msgID string) bool {
		t.Helper()
		msg, err := m.st.GetMessage(fixtureChat, msgID, "")
		if err != nil || msg == nil {
			t.Fatalf("%s: %+v, %v", msgID, msg, err)
		}
		return msg.MentionsMe
	}
	unread := func() int {
		t.Helper()
		n, err := m.st.UnreadMentions(fixtureChat)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	send("tagged", 1000, &event.Mentions{Room: true})
	send("plain", 2000, &event.Mentions{})
	if !mentions("tagged") || mentions("plain") || unread() != 1 {
		t.Fatalf("as sent: tagged %v, plain %v, unread %d", mentions("tagged"), mentions("plain"), unread())
	}
	edit("tagged", 3000, &event.Mentions{})
	if mentions("tagged") || unread() != 0 {
		t.Errorf("an edit that takes the mention away: %v, unread %d", mentions("tagged"), unread())
	}
	edit("plain", 4000, &event.Mentions{UserIDs: []id.UserID{m.FormatGhostMXID(fixtureAccount)}})
	if !mentions("plain") || unread() != 1 {
		t.Errorf("an edit that adds a mention: %v, unread %d", mentions("plain"), unread())
	}
	// The message itself never arrived, so its edit is stored as it.
	edit("missed", 5000, &event.Mentions{UserIDs: []id.UserID{ownerMXID}})
	if !mentions("missed") {
		t.Error("an edit stored as its message lost its mention")
	}
	// The account's own message never mentions it, edited or not.
	owner, _, _ := m.NewUserIntent(ctx, ownerMXID, "")
	evt, extra := textEvent(m, ownerMXID, "own", "invented", 6000)
	if _, err := owner.SendMessage(ctx, room, evt.Type, &evt.Content, extra); err != nil {
		t.Fatal(err)
	}
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: "invented", Mentions: &event.Mentions{Room: true}}
	content.SetEdit(m.GenerateDeterministicEventID("", networkid.PortalKey{}, "own", ""))
	evt, extra = textEvent(m, ownerMXID, "own", "", 7000)
	evt.Content.Parsed = content
	if _, err := owner.SendMessage(ctx, room, evt.Type, &evt.Content, extra); err != nil {
		t.Fatal(err)
	}
	if mentions("own") {
		t.Error("the account's own edit mentions it")
	}
}
