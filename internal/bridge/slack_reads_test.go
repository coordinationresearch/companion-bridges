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

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// slackChannel sends a Slack channel's events through bridgev2's own
// handling of remote events, as the connector does.
type slackChannel struct {
	t     *testing.T
	login *bridgev2.UserLogin
	st    *store.Store
	key   networkid.PortalKey
}

func slackChannelEvents(t *testing.T, sess *Session, st *store.Store) *slackChannel {
	return &slackChannel{t: t, login: sess.login(), st: st, key: networkid.PortalKey{ID: slChannel}}
}

func (c *slackChannel) remote(evt bridgev2.RemoteEvent) {
	c.t.Helper()
	if res := c.login.QueueRemoteEvent(evt); !res.Success && !res.Ignored {
		c.t.Fatalf("%T was not handled: %+v", evt, res)
	}
}

// message sends a message from someone else. With a thread it is a reply
// in that thread, and broadcast also sends it to the channel.
func (c *slackChannel) message(msgID string, ms int64, thread string, broadcast bool, mentions *event.Mentions) {
	c.t.Helper()
	conv := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "invented",
			Mentions: mentions, BeeperBroadcastOutsideThread: broadcast},
	}}}
	if thread != "" {
		root := networkid.MessageID(thread)
		conv.ThreadRoot = &root
	}
	c.remote(&simplevent.Message[*bridgev2.ConvertedMessage]{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventMessage, PortalKey: c.key,
			Sender: bridgev2.EventSender{Sender: slOther}, Timestamp: time.UnixMilli(ms)},
		ID: networkid.MessageID(msgID), Data: conv,
		ConvertMessageFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data *bridgev2.ConvertedMessage) (*bridgev2.ConvertedMessage, error) {
			return data, nil
		},
	})
}

// read sends the account's own read, of the channel or of one thread.
func (c *slackChannel) read(target, thread string, ms int64) {
	c.t.Helper()
	c.remote(&simplevent.Receipt{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventReadReceipt, PortalKey: c.key,
			Sender: bridgev2.EventSender{IsFromMe: true, SenderLogin: slAccount, Sender: slSelf}, Timestamp: time.UnixMilli(ms)},
		LastTarget: networkid.MessageID(target), ThreadRoot: networkid.MessageID(thread),
	})
}

func (c *slackChannel) state() (unread, mentions int, readID string, readTS int64) {
	c.t.Helper()
	chat, err := c.st.GetChat(slChannel)
	if err != nil || chat == nil {
		c.t.Fatalf("the channel: %+v, %v", chat, err)
	}
	n, err := c.st.UnreadMentions(slChannel)
	if err != nil {
		c.t.Fatal(err)
	}
	return chat.Unread, n, chat.ReadID, chat.ReadTS
}

// A reply kept in its thread newer than the channel's last message never
// makes the channel unread, so reading the thread and then the channel in
// Slack, whose channel read names the channel's last message, leaves it
// read. A reply also sent to the channel is unread, mention and all, until
// the channel is read.
func TestSlackThreadReplyKeptInItsThreadIsNotUnread(t *testing.T) {
	sess, _, st := openSlack(t)
	ch := slackChannelEvents(t, sess, st)
	ch.message("root", 1000, "", false, nil)
	ch.read("root", "", 1100)
	ch.message("reply", 2000, "root", false, &event.Mentions{Room: true})
	if unread, mentions, _, _ := ch.state(); unread != 0 || mentions != 0 {
		t.Errorf("a reply kept in its thread: unread %d, mentions %d", unread, mentions)
	}
	ch.read("reply", "root", 2100)
	ch.read("root", "", 2200)
	if unread, mentions, readID, _ := ch.state(); unread != 0 || mentions != 0 || readID != "root" {
		t.Errorf("after reading the thread and the channel: unread %d, mentions %d, read %s", unread, mentions, readID)
	}
	ch.message("broadcast", 3000, "root", true, &event.Mentions{Room: true})
	if unread, mentions, _, _ := ch.state(); unread != 1 || mentions != 1 {
		t.Errorf("a reply also sent to the channel: unread %d, mentions %d", unread, mentions)
	}
	ch.read("broadcast", "root", 3100)
	if unread, mentions, _, _ := ch.state(); unread != 1 || mentions != 1 {
		t.Errorf("a thread read cleared the channel: unread %d, mentions %d", unread, mentions)
	}
	ch.read("broadcast", "", 3200)
	if unread, mentions, readID, _ := ch.state(); unread != 0 || mentions != 0 || readID != "broadcast" {
		t.Errorf("after reading the channel: unread %d, mentions %d, read %s", unread, mentions, readID)
	}
}

// A Network whose Chats have no threads counts a message with a thread
// root as any other: only Slack keeps thread replies out of the unread.
func TestStandInCountsThreadRepliesOffSlack(t *testing.T) {
	ctx := context.Background()
	m, _ := newStandIn(t)
	key := networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount}
	room := m.GenerateDeterministicRoomID(key)
	if _, err := m.BotIntent().CreateRoom(ctx, &mautrix.ReqCreateRoom{BeeperLocalRoomID: room}); err != nil {
		t.Fatal(err)
	}
	ghost := m.GhostIntent(fixtureOther)
	for i, msgID := range []string{"root", "reply"} {
		evt, extra := textEvent(m, ghost.GetMXID(), msgID, "invented", int64(1000*(i+1)))
		if msgID == "reply" {
			extra.MessageMeta.ThreadRoot = "root"
		}
		if _, err := ghost.SendMessage(ctx, room, evt.Type, &evt.Content, extra); err != nil {
			t.Fatal(err)
		}
	}
	if c, err := m.st.GetChat(fixtureChat); err != nil || c == nil || c.Unread != 2 {
		t.Errorf("off Slack: %+v, %v, want unread 2", c, err)
	}
	if n, err := m.st.UnreadAfter(fixtureChat, 0); err != nil || n != 2 {
		t.Errorf("off Slack, unread after: %d, %v", n, err)
	}
}

// A read of a Slack thread (thread_marked, a receipt with a thread root)
// never moves its Chat's read point, back or forward, and its unread count
// stays as the Chat's own read left it. A reply kept in its thread counts
// toward neither the Chat's unread nor its mentions. This runs through
// bridgev2's own receipt handling, as the connector's receipts do.
func TestSlackThreadReadLeavesTheChatsReadPoint(t *testing.T) {
	sess, _, st := openSlack(t)
	ch := slackChannelEvents(t, sess, st)
	message := func(msgID string, ms int64, thread string, mentions *event.Mentions) {
		t.Helper()
		ch.message(msgID, ms, thread, false, mentions)
	}
	read, state := ch.read, ch.state

	message("root", 1000, "", nil)
	message("reply-old", 2000, "root", &event.Mentions{Room: true})
	message("main-mention", 3000, "", &event.Mentions{Room: true})
	message("main-last", 4000, "", nil)
	if unread, mentions, _, _ := state(); unread != 3 || mentions != 1 {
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
	// A new channel message is unread and a new reply is not, and reading
	// the thread up to its new reply leaves the channel message unread.
	message("reply-new", 6000, "root", nil)
	message("main-new", 5500, "", &event.Mentions{Room: true})
	read("reply-new", "root", 6100)
	if unread, mentions, readID, readTS := state(); unread != 1 || mentions != 1 || readID != "main-last" || readTS != 4000 {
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
