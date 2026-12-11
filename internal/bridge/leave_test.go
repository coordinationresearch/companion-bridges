package bridge

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/messagix/dgw"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	metatypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// HandleMatrixMembership records a membership change the program hands
// the fake connector, as LinkedIn's and Slack's connectors take a leave.
func (c *liClient) HandleMatrixMembership(_ context.Context, msg *bridgev2.MatrixMembershipChange) (*bridgev2.MatrixMembershipResult, error) {
	c.conn.mu.Lock()
	c.conn.members = append(c.conn.members, msg)
	err := c.conn.leaveErr
	gate, started := c.conn.leaveGate, c.conn.leaveStarted
	c.conn.leaveStarted = nil
	c.conn.mu.Unlock()
	c.conn.note("membership " + string(msg.Portal.ID))
	if started != nil {
		close(started)
	}
	if gate != nil {
		<-gate
	}
	return nil, err
}

// HandleMatrixDeleteChat records a chat delete the program hands the fake
// connector, as X's connector takes a leave.
func (c *liClient) HandleMatrixDeleteChat(_ context.Context, msg *bridgev2.MatrixDeleteChat) error {
	c.conn.mu.Lock()
	c.conn.chatDeletes = append(c.conn.chatDeletes, msg)
	err := c.conn.leaveErr
	c.conn.mu.Unlock()
	c.conn.note("delete chat " + string(msg.Portal.ID))
	return err
}

// xLeaveFixture is the LinkedIn fixture with X's rule and X's leave, so X's
// path runs over the fake connector.
type xLeaveFixture struct{ liFixture }

func (xLeaveFixture) Leavable(portal *bridgev2.Portal) bool { return X{}.Leavable(portal) }
func (xLeaveFixture) LeavesOneToOne() bool                  { return X{}.LeavesOneToOne() }
func (xLeaveFixture) Leave(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) error {
	return X{}.Leave(ctx, login, portal)
}

// addGroup gives bridgev2 a group portal with a room, which also stores the
// Chat as a group, as the Network sending it would.
func addGroup(t *testing.T, sess *Session, key networkid.PortalKey, typ database.RoomType) *bridgev2.Portal {
	t.Helper()
	ctx := context.Background()
	portal, err := sess.br.GetPortalByKey(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	portal.RoomType = typ
	if err := portal.CreateMatrixRoom(ctx, sess.login(), nil); err != nil {
		t.Fatal(err)
	}
	if c, _ := sess.st.GetChat(string(key.ID)); c == nil || c.Kind != "group" {
		t.Fatalf("the group's Chat: %+v", c)
	}
	return portal
}

// On LinkedIn the account may leave a group and no one-to-one Chat. The
// leave reaches the connector as the account's own leave, past deliver's
// gate, which on LinkedIn lets only messages, reactions and read marks into
// a Chat the Network sent. bridgev2's portal stays.
func TestLinkedInLeavesAGroup(t *testing.T) {
	ctx := context.Background()
	sess, conn, _ := openLinkedIn(t)
	key := networkid.PortalKey{ID: liGroup, Receiver: liAccount}
	addGroup(t, sess, key, database.RoomTypeGroupDM)
	if !(&Network{Adapter: LinkedIn{}}).Leaves() {
		t.Fatal("LinkedIn says it leaves nothing")
	}
	if !sess.CanLeave(liGroup) || sess.CanLeave(liChat) || sess.CanLeave("") || sess.CanLeave("urn:li:msg_conversation:unknown") {
		t.Fatalf("CanLeave: group %v, one-to-one %v", sess.CanLeave(liGroup), sess.CanLeave(liChat))
	}
	if err := leaveChat(ctx, sess, liChat); !core.IsNotSent(err) {
		t.Errorf("leaving a one-to-one Chat: %v", err)
	}
	// deliver's gate would refuse the leave as an event in a Chat LinkedIn
	// sent, so the leave must not go through it.
	portal := sess.exactPortal(ctx, key)
	if sess.allows(ctx, sess.login(), selfEvent(portal, event.StateMember, &event.MemberEventContent{Membership: event.MembershipLeave})) {
		t.Error("deliver's gate lets a membership change into a LinkedIn group")
	}
	if err := leaveChat(ctx, sess, liGroup); err != nil {
		t.Fatalf("leave: %v", err)
	}
	conn.mu.Lock()
	members := conn.members
	conn.mu.Unlock()
	if len(members) != 1 {
		t.Fatalf("the connector got %d membership changes: %v", len(members), conn.seen())
	}
	m := members[0]
	if m.Type != bridgev2.Leave || m.Portal.PortalKey != key || m.OrigSender != nil || m.Content.Membership != event.MembershipLeave {
		t.Errorf("the change: type %+v, portal %v, content %+v", m.Type, m.Portal.PortalKey, m.Content)
	}
	if target, ok := m.Target.(*bridgev2.UserLogin); !ok || target.ID != liAccount {
		t.Errorf("the change's target: %T %v", m.Target, m.Target)
	}
	if sess.exactPortal(ctx, key) == nil {
		t.Error("the leave deleted bridgev2's portal")
	}
}

// A refusal the connector is sure of is sure, any other error is unsure,
// and a Chat marked left or held as a message request can't be left.
func TestLeaveRefusals(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openLinkedIn(t)
	key := networkid.PortalKey{ID: liGroup, Receiver: liAccount}
	portal := addGroup(t, sess, key, database.RoomTypeGroupDM)
	conn.leaveErr = bridgev2.WrapErrorInStatus(errors.New("fixture refusal")).WithIsCertain(true)
	if err := leaveChat(ctx, sess, liGroup); !core.IsNotSent(err) {
		t.Errorf("a sure refusal: %v", err)
	}
	if st.LeaveState(liGroup) != store.LeaveNone {
		t.Errorf("a sure refusal kept the mark it made: %q", st.LeaveState(liGroup))
	}
	conn.leaveErr = errors.New("fixture: no answer")
	if err := leaveChat(ctx, sess, liGroup); err == nil || core.IsNotSent(err) {
		t.Errorf("no answer: %v", err)
	}
	if st.LeaveState(liGroup) != store.Leaving || !sess.CanLeave(liGroup) {
		t.Errorf("after no answer: state %q, can leave %v", st.LeaveState(liGroup), sess.CanLeave(liGroup))
	}
	// A sure refusal of a retry keeps the mark the unsure leave made.
	conn.leaveErr = bridgev2.WrapErrorInStatus(errors.New("fixture refusal")).WithIsCertain(true)
	if err := leaveChat(ctx, sess, liGroup); !core.IsNotSent(err) || st.LeaveState(liGroup) != store.Leaving {
		t.Errorf("a refused retry: %v, state %q", err, st.LeaveState(liGroup))
	}
	conn.leaveErr = nil
	markLeft(t, st, liGroup, 1)
	if sess.CanLeave(liGroup) {
		t.Error("a Chat marked left can be left")
	}
	if err := leaveChat(ctx, sess, liGroup); !core.IsNotSent(err) {
		t.Errorf("leaving a Chat marked left: %v", err)
	}
	clearMark(t, st, liGroup)
	portal.MessageRequest = true
	if err := portal.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if sess.CanLeave(liGroup) {
		t.Error("a message request can be left")
	}
	if err := leaveChat(ctx, sess, liGroup); !core.IsNotSent(err) {
		t.Errorf("leaving a message request: %v", err)
	}
	if n := len(conn.seen()); n != 3 {
		t.Errorf("the connector saw %d leaves, want the 3 before the refusals: %v", n, conn.seen())
	}
}

// X leaves a group of its older direct messages, and a one-to-one Chat (the
// Owner's decision of 2026-12-10), by the connector's chat delete for the
// account alone, past deliver's gate. bridgev2's portal and room stay, so
// the Chat's history is not deleted by the program's own call. A message
// request stays shut.
func TestXLeavesAGroupAndAOneToOneChatByDeletingThemForTheAccount(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openLinkedIn(t)
	sess.ad = xLeaveFixture{liFixture{conn: conn}}
	const group = "5550000099"
	key := networkid.PortalKey{ID: group, Receiver: liAccount}
	addGroup(t, sess, key, database.RoomTypeGroupDM)
	dmKey := networkid.PortalKey{ID: liChat, Receiver: liAccount}
	if !sess.CanLeave(group) || !sess.CanLeave(liChat) {
		t.Fatalf("CanLeave: group %v, one-to-one %v", sess.CanLeave(group), sess.CanLeave(liChat))
	}
	for _, chat := range []string{group, liChat} {
		if err := leaveChat(ctx, sess, chat); err != nil {
			t.Fatalf("leave %s: %v", chat, err)
		}
	}
	conn.mu.Lock()
	deletes := conn.chatDeletes
	conn.mu.Unlock()
	if len(deletes) != 2 || deletes[0].Content.DeleteForEveryone || deletes[1].Content.DeleteForEveryone ||
		deletes[0].Portal.PortalKey != key || deletes[1].Portal.PortalKey != dmKey {
		t.Fatalf("the connector got %+v", deletes)
	}
	for _, k := range []networkid.PortalKey{key, dmKey} {
		if sess.exactPortal(ctx, k) == nil {
			t.Errorf("the leave deleted bridgev2's portal %s", k.ID)
		}
		if c, _ := st.GetChat(string(k.ID)); c == nil {
			t.Errorf("the leave deleted the Chat %s", k.ID)
		}
	}
	dm := sess.exactPortal(ctx, dmKey)
	dm.MessageRequest = true
	if err := dm.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if sess.CanLeave(liChat) {
		t.Error("a one-to-one message request can be left")
	}
	for typ, want := range map[database.RoomType]bool{database.RoomTypeGroupDM: true, database.RoomTypeDM: true, database.RoomTypeDefault: true, database.RoomTypeSpace: false} {
		if xLeavable(&bridgev2.Portal{Portal: &database.Portal{RoomType: typ}}) != want {
			t.Errorf("X's rule for %q: want %v", typ, want)
		}
	}
	if !(X{}).LeavesOneToOne() {
		t.Error("X leaves no one-to-one Chat")
	}
	for id, want := range map[networkid.PortalID]bool{"g2009030976899289452": true, "g1": true, "g": false, "gx1": false, "2009030976899289452": false, liChat: false} {
		if xChatGroup(id) != want {
			t.Errorf("xChatGroup(%q): want %v", id, want)
		}
	}
	for _, ad := range []Adapter{WhatsApp{}, NewInstagram(), LinkedIn{}, Slack{}} {
		if leavesOneToOne(ad) {
			t.Errorf("%s leaves one-to-one Chats", ad.Name())
		}
	}
}

// On Slack the account may leave a channel, and no DM or group DM.
func TestSlackLeavesAChannelOnly(t *testing.T) {
	ctx := context.Background()
	sess, conn, _ := openSlack(t)
	addGroup(t, sess, networkid.PortalKey{ID: slGroupDM, Receiver: slAccount}, database.RoomTypeGroupDM)
	for chat, want := range map[string]bool{slChannel: true, slGroupDM: false, slOtherDM: false, slSelfDM: false, slTeam: false} {
		if got := sess.CanLeave(chat); got != want {
			t.Errorf("CanLeave(%s) = %v, want %v", chat, got, want)
		}
	}
	if err := leaveChat(ctx, sess, slGroupDM); !core.IsNotSent(err) {
		t.Errorf("leaving a group DM: %v", err)
	}
	if err := leaveChat(ctx, sess, slChannel); err != nil {
		t.Fatalf("leave: %v", err)
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if len(conn.members) != 1 || conn.members[0].Type != bridgev2.Leave || conn.members[0].Portal.ID != slChannel {
		t.Errorf("the connector got %v", conn.calls)
	}
}

// WhatsApp leaves a group or a Channel, and sorts whatsmeow's answers: only
// its own check before asking, and a client that isn't there, are sure.
// ErrNotConnected and an IQError can follow a leave WhatsApp took, so they
// stay unsure, and a Channel's unfollow the Network then reports keeps the
// Chat's history.
func TestWhatsAppLeaveRules(t *testing.T) {
	for portalID, want := range map[string]bool{
		"120363000000000005@g.us":       true,
		"120363000000000006@newsletter": true,
		fixtureChat:                     false,
		"lid-123@lid":                   false,
	} {
		if got := (WhatsApp{}).Leavable(&bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: networkid.PortalID(portalID)}}}); got != want {
			t.Errorf("Leavable(%s) = %v, want %v", portalID, got, want)
		}
	}
	for _, c := range []struct {
		err  error
		sure bool
	}{
		{whatsmeow.ErrClientIsNil, true},
		{whatsmeow.ErrNotConnected, false},
		{&whatsmeow.IQError{RawNode: &waBinary.Node{Tag: "iq"}}, false},
		{whatsmeow.ErrIQForbidden, false},
		{fmt.Errorf("leave: %w", whatsmeow.ErrIQNotFound), false},
		{&whatsmeow.IQError{Code: 500, Text: "internal-server-error"}, false},
		{whatsmeow.ErrIQTimedOut, false},
		{errors.New("fixture: dropped"), false},
	} {
		got := whatsAppLeaveError(c.err)
		if got == nil || core.IsNotSent(got) != c.sure {
			t.Errorf("%v: %v, want sure %v", c.err, got, c.sure)
		}
	}
	if whatsAppLeaveError(nil) != nil {
		t.Error("no error became one")
	}
	if err := whatsAppReady(&whatsmeow.Client{}); !core.IsNotSent(err) {
		t.Errorf("a client with no connection: %v", err)
	}

	ctx := context.Background()
	m, _ := newStandIn(t)
	const channel = "120363000000000006@newsletter"
	room := standInGroup(t, m, channel)
	if _, err := m.st.MarkLeaving(channel, 1); err != nil {
		t.Fatal(err)
	}
	if err := m.BotIntent().DeleteRoom(ctx, room, false); err != nil {
		t.Fatal(err)
	}
	if msg, _ := m.st.GetMessage(channel, "g1", ""); msg == nil || m.st.LeaveState(channel) != store.Left {
		t.Errorf("a Channel's delete after an unsure leave: %+v, %q", msg, m.st.LeaveState(channel))
	}
}

// Every Network leaves some Chats; only X leaves a one-to-one Chat.
func TestWhichNetworksLeave(t *testing.T) {
	for _, ad := range []Adapter{WhatsApp{}, NewInstagram(), LinkedIn{}, Slack{}, X{}, Roam{}} {
		if !(&Network{Adapter: ad}).Leaves() {
			t.Errorf("%s leaves nothing", ad.Name())
		}
	}
	if leavesOneToOne(Roam{}) {
		t.Error("Roam leaves one-to-one Chats")
	}
}

// standInGroup makes a group room in the stand-in with the account and one
// other member, a message from the other person and a reaction on it.
func standInGroup(t *testing.T, m *matrix, chat string) id.RoomID {
	t.Helper()
	ctx := context.Background()
	m.self = func() networkid.UserID { return fixtureAccount }
	room := m.GenerateDeterministicRoomID(networkid.PortalKey{ID: networkid.PortalID(chat)})
	ghost := m.GhostIntent(fixtureOther)
	if _, err := m.BotIntent().CreateRoom(ctx, &mautrix.ReqCreateRoom{
		BeeperLocalRoomID: room, Name: "Fixture Group", BeeperInitialMembers: []id.UserID{ownerMXID, ghost.GetMXID()},
	}); err != nil {
		t.Fatal(err)
	}
	e1, x1 := textEvent(m, ghost.GetMXID(), "g1", "fixture one", 1000)
	react := &event.Event{
		Type: event.EventReaction, Sender: ownerMXID, Timestamp: 1010, ID: "$gr1",
		Content: event.Content{Parsed: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: e1.ID, Key: "+"}}},
	}
	xr := &bridgev2.MatrixSendExtra{ReactionMeta: &database.Reaction{MessageID: "g1", SenderID: fixtureAccount}}
	if _, err := m.BatchSend(ctx, room, &mautrix.ReqBeeperBatchSend{Forward: true, Events: []*event.Event{react, e1}}, []*bridgev2.MatrixSendExtra{xr, x1}); err != nil {
		t.Fatal(err)
	}
	return room
}

// The acceptance test for history after a leave: a leave whose answer was
// lost stays unsure, and X then reports the Chat deleted, as it does after
// a leave. The Chat keeps its messages, members and reactions, is marked
// left, and goes once. A Chat no leave began still goes whole.
func TestHistoryKeptAfterALeaveWhoseAnswerWasLost(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	const group = "g5550000098"
	room := standInGroup(t, m, group)
	// chats.leave marks the Chat leaving before it asks the Network, and an
	// unsure answer keeps the mark.
	if _, err := m.st.MarkLeaving(group, 1); err != nil {
		t.Fatal(err)
	}
	sink.reset()
	for i := 0; i < 2; i++ {
		if err := m.BotIntent().DeleteRoom(ctx, room, false); err != nil {
			t.Fatal(err)
		}
	}
	msg, _ := m.st.GetMessage(group, "g1", "")
	if msg == nil || msg.Text != "fixture one" || len(msg.Reactions) != 1 {
		t.Fatalf("the message after the delete: %+v", msg)
	}
	if n, _ := m.st.MemberCount(group); n != 1 {
		t.Errorf("members after the delete: %d", n)
	}
	members, _ := m.st.Members(group)
	for _, mem := range members {
		if mem.Self {
			t.Error("the account is still a member of the Chat it left")
		}
	}
	if c, _ := m.st.GetChat(group); c == nil || c.Name != "Fixture Group" {
		t.Errorf("the Chat after the delete: %+v", c)
	}
	if m.st.LeaveState(group) != store.Left || sink.count("chat gone") != 1 {
		t.Errorf("state %q, events %v", m.st.LeaveState(group), sink.events)
	}

	// The Network reporting the account out of the group, rather than
	// deleting it, also takes the leave.
	const outGroup = "g5550000096"
	otherRoom := standInGroup(t, m, outGroup)
	if _, err := m.st.MarkLeaving(outGroup, 1); err != nil {
		t.Fatal(err)
	}
	sink.reset()
	for i := 0; i < 2; i++ {
		if _, err := m.BotIntent().SendState(ctx, otherRoom, event.StateMember, ownerMXID.String(), &event.Content{Parsed: &event.MemberEventContent{Membership: event.MembershipLeave}}, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	if m.st.LeaveState(outGroup) != store.Left || sink.count("chat gone") != 1 {
		t.Errorf("a self leave from the Network: state %q, events %v", m.st.LeaveState(outGroup), sink.events)
	}
	if msg, _ := m.st.GetMessage(outGroup, "g1", ""); msg == nil {
		t.Error("a self leave from the Network took the history")
	}

	// The same holds for a one-to-one Chat X deleted for the account.
	dmRoom := m.GenerateDeterministicRoomID(networkid.PortalKey{ID: "5550000001-5550000002"})
	if _, err := m.BotIntent().CreateRoom(ctx, &mautrix.ReqCreateRoom{IsDirect: true, BeeperLocalRoomID: dmRoom}); err != nil {
		t.Fatal(err)
	}
	e1, x1 := textEvent(m, m.GhostIntent(fixtureOther).GetMXID(), "d1", "fixture dm", 1000)
	if _, err := m.BatchSend(ctx, dmRoom, &mautrix.ReqBeeperBatchSend{Forward: true, Events: []*event.Event{e1}}, []*bridgev2.MatrixSendExtra{x1}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.st.MarkLeaving("5550000001-5550000002", 1); err != nil {
		t.Fatal(err)
	}
	if err := m.BotIntent().DeleteRoom(ctx, dmRoom, false); err != nil {
		t.Fatal(err)
	}
	if msg, _ := m.st.GetMessage("5550000001-5550000002", "d1", ""); msg == nil || m.st.LeaveState("5550000001-5550000002") != store.Left {
		t.Errorf("the one-to-one Chat after the delete: %+v, %q", msg, m.st.LeaveState("5550000001-5550000002"))
	}

	// Without a leave the Network's delete still deletes the Chat.
	other := standInGroup(t, m, "g5550000097")
	if err := m.BotIntent().DeleteRoom(ctx, other, false); err != nil {
		t.Fatal(err)
	}
	if c, _ := m.st.GetChat("g5550000097"); c != nil {
		t.Errorf("a Chat no leave began survived its delete: %+v", c)
	}
}

// The Network putting the account back in a left Chat clears the mark,
// puts the account back among the members and announces the Chat as
// created, and only evidence newer than the mark does: the account's join
// with a later time, or a message sent later. A join with an older time or
// none, such as bridgev2 ensuring the account is in the room after a
// restart, and a room made again, which carries no time, change nothing.
func TestALeftChatReturnsWhenTheNetworkPutsTheAccountBack(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	const group = "g5550000096"
	room := standInGroup(t, m, group)
	markLeft(t, m.st, group, 5000)
	selfIn := func() bool {
		members, _ := m.st.Members(group)
		for _, mem := range members {
			if mem.Self {
				return true
			}
		}
		return false
	}
	sink.reset()
	// Someone else joining is no return.
	m.setMember(group, m.FormatGhostMXID("15555550145"), true, time.Time{})
	// Nor is bridgev2 ensuring the account is in the room.
	owner, _, _ := m.NewUserIntent(ctx, ownerMXID, "")
	if err := owner.EnsureJoined(ctx, room); err != nil {
		t.Fatal(err)
	}
	// Nor a join of the account older than the leave.
	join := &event.Content{Parsed: &event.MemberEventContent{Membership: event.MembershipJoin}}
	if _, err := m.BotIntent().SendState(ctx, room, event.StateMember, ownerMXID.String(), join, time.UnixMilli(4000)); err != nil {
		t.Fatal(err)
	}
	if m.st.LeaveState(group) != store.Left || sink.count("chat created") != 0 || selfIn() {
		t.Fatalf("joins with no time or an older one: state %q, events %v, account a member %v", m.st.LeaveState(group), sink.events, selfIn())
	}
	// Nor a room made again.
	if _, err := m.BotIntent().CreateRoom(ctx, &mautrix.ReqCreateRoom{BeeperLocalRoomID: room, BeeperInitialMembers: []id.UserID{ownerMXID}}); err != nil {
		t.Fatal(err)
	}
	if m.st.LeaveState(group) != store.Left || selfIn() {
		t.Fatalf("a room made again: state %q, account a member %v", m.st.LeaveState(group), selfIn())
	}
	// The account's join after the leave is. (A room made again announces
	// itself as created, which core drops for a left Chat.)
	sink.reset()
	if _, err := m.BotIntent().SendState(ctx, room, event.StateMember, ownerMXID.String(), join, time.UnixMilli(6000)); err != nil {
		t.Fatal(err)
	}
	if m.st.LeaveState(group) != store.LeaveNone || sink.count("chat created") != 1 || !selfIn() {
		t.Errorf("the account's join: state %q, events %v, account a member %v", m.st.LeaveState(group), sink.events, selfIn())
	}
	if msg, _ := m.st.GetMessage(group, "g1", ""); msg == nil {
		t.Error("the returned Chat lost its history")
	}

	// A message sent before the leave, stored late, brings nothing back.
	markLeft(t, m.st, group, 7000)
	sink.reset()
	ghost := m.GhostIntent(fixtureOther)
	e3, x3 := textEvent(m, ghost.GetMXID(), "g3", "fixture three", 6500)
	if _, err := ghost.SendMessage(ctx, room, e3.Type, &e3.Content, x3); err != nil {
		t.Fatal(err)
	}
	if m.st.LeaveState(group) != store.Left || selfIn() {
		t.Errorf("an older message brought the Chat back: %q", m.st.LeaveState(group))
	}
	// One sent after it does.
	e4, x4 := textEvent(m, ghost.GetMXID(), "g4", "fixture four", 8000)
	if _, err := ghost.SendMessage(ctx, room, e4.Type, &e4.Content, x4); err != nil {
		t.Fatal(err)
	}
	if m.st.LeaveState(group) != store.LeaveNone || sink.count("chat created") != 1 || !selfIn() {
		t.Errorf("a new message: state %q, events %v, account a member %v", m.st.LeaveState(group), sink.events, selfIn())
	}

	// An unsure leave's mark keeps history from a message sent before its
	// last try, and the Network's delete that follows keeps it.
	if _, err := m.st.MarkLeaving(group, 9000); err != nil {
		t.Fatal(err)
	}
	e5, x5 := textEvent(m, ghost.GetMXID(), "g5", "fixture five", 8500)
	if _, err := ghost.SendMessage(ctx, room, e5.Type, &e5.Content, x5); err != nil {
		t.Fatal(err)
	}
	if err := m.BotIntent().DeleteRoom(ctx, room, false); err != nil {
		t.Fatal(err)
	}
	if msg, _ := m.st.GetMessage(group, "g1", ""); msg == nil || m.st.LeaveState(group) != store.Left {
		t.Errorf("a message during a leave, then the delete: %+v, %q", msg, m.st.LeaveState(group))
	}
}

// An X one-to-one Chat the account left comes back when the other person
// writes again, by a live message or in a forward run, with the account
// among its members again, so chats.get and the created event count it.
func TestAnXOneToOneChatComesBackWithTheAccountInIt(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	m.self = func() networkid.UserID { return fixtureAccount }
	const dm = "5550000001-5550000002"
	room := m.GenerateDeterministicRoomID(networkid.PortalKey{ID: dm})
	ghost := m.GhostIntent(fixtureOther)
	if _, err := m.BotIntent().CreateRoom(ctx, &mautrix.ReqCreateRoom{IsDirect: true, BeeperLocalRoomID: room, BeeperInitialMembers: []id.UserID{ownerMXID, ghost.GetMXID()}}); err != nil {
		t.Fatal(err)
	}
	for i, forward := range []bool{false, true} {
		markLeft(t, m.st, dm, int64(5000+i*5000))
		if n, _ := m.st.MemberCount(dm); n != 1 {
			t.Fatalf("members after the leave: %d", n)
		}
		sink.reset()
		e, x := textEvent(m, ghost.GetMXID(), fmt.Sprintf("d%d", i), "fixture again", int64(6000+i*5000))
		if forward {
			if _, err := m.BatchSend(ctx, room, &mautrix.ReqBeeperBatchSend{Forward: true, Events: []*event.Event{e}}, []*bridgev2.MatrixSendExtra{x}); err != nil {
				t.Fatal(err)
			}
		} else if _, err := ghost.SendMessage(ctx, room, e.Type, &e.Content, x); err != nil {
			t.Fatal(err)
		}
		members, _ := m.st.Members(dm)
		if m.st.LeaveState(dm) != store.LeaveNone || sink.count("chat created") != 1 || len(members) != 2 {
			t.Errorf("a message (forward run %v): state %q, events %v, members %+v", forward, m.st.LeaveState(dm), sink.events, members)
		}
	}
}

// gateLeaver is the Instagram fixture with a leave that waits on gate, and
// closes started as it reaches the Network, then answers the next of
// answers, or nil once they run out.
type gateLeaver struct {
	igAdapter
	started, gate chan struct{}
	answers       chan error
}

func (gateLeaver) Leavable(*bridgev2.Portal) bool { return true }

func (g gateLeaver) Leave(context.Context, *bridgev2.UserLogin, *bridgev2.Portal) error {
	g.f.note("leave")
	select {
	case <-g.started:
	default:
		close(g.started)
	}
	<-g.gate
	select {
	case err := <-g.answers:
		return err
	default:
		return nil
	}
}

// openGateLeaver is an Instagram account with a group it sent and a message
// of its own there, whose leaves wait on the returned gate.
func openGateLeaver(t *testing.T) (*Session, *store.Store, *igFake, gateLeaver, store.Message) {
	t.Helper()
	ctx := context.Background()
	f := newIGFake()
	f.dms[igGroup] = false
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	sess, st := openIG(t, ad, filepath.Join(t.TempDir(), igMain), igMain)
	t.Cleanup(sess.Close)
	addChat(t, sess, igGroup)
	sent, err := sess.Send(ctx, igGroup, core.Outgoing{Text: "fixture text"})
	if err != nil {
		t.Fatal(err)
	}
	mine := store.Message{Chat: igGroup, ID: sent.ID, Part: sent.Part, Ref: sent.Ref, Sender: sent.Sender, FromMe: true, TS: sent.TS, Kind: "text", Text: "fixture text"}
	if _, err := st.InsertMessages([]store.Message{mine}, false); err != nil {
		t.Fatal(err)
	}
	g := gateLeaver{igAdapter: ad, started: make(chan struct{}), gate: make(chan struct{}), answers: make(chan error, 4)}
	sess.ad = g
	return sess, st, f, g, mine
}

// Every write that comes in while a leave waits on the Network goes after
// it, and not at all once the account is out: a send, a reaction, an edit,
// a delete and a read mark, the last two of which reach the connector
// without deliver. On X a send would bring back the conversation the leave
// deleted.
func TestWritesWaitingOnALeaveAreRefused(t *testing.T) {
	ctx := context.Background()
	sess, st, f, g, mine := openGateLeaver(t)
	before := len(f.written())
	left := make(chan error, 1)
	go func() { left <- leaveChat(ctx, sess, igGroup) }()
	<-g.started
	writes := map[string]func() error{
		"send":   func() error { _, err := sess.Send(ctx, igGroup, core.Outgoing{Text: "fixture after"}); return err },
		"react":  func() error { _, err := sess.React(ctx, igGroup, mine, "+"); return err },
		"edit":   func() error { return sess.Edit(ctx, igGroup, mine, "fixture edit") },
		"delete": func() error { return sess.Delete(ctx, igGroup, mine) },
		"read":   func() error { return sess.MarkRead(ctx, igGroup, &mine, true) },
	}
	answers := make(chan string, len(writes))
	for name, write := range writes {
		go func() {
			if err := write(); !core.IsNotSent(err) {
				answers <- fmt.Sprintf("%s: %v", name, err)
				return
			}
			answers <- ""
		}()
	}
	// Time for each write to reach bridgev2's queue behind the leave, as
	// the ones nothing held did.
	time.Sleep(150 * time.Millisecond)
	close(g.gate)
	if err := <-left; err != nil {
		t.Fatalf("the leave: %v", err)
	}
	for range writes {
		if a := <-answers; a != "" {
			t.Errorf("a write after the leave went through: %s", a)
		}
	}
	if got := f.written()[before:]; len(got) != 1 {
		t.Errorf("the connector got %v after the leave began", got)
	}
	if st.LeaveState(igGroup) != store.Left {
		t.Errorf("the leave's mark: %q", st.LeaveState(igGroup))
	}
}

// A leave whose answer was lost leaves the Chat writable (the lead's
// decision of 2026-12-10): only a Chat the account surely left refuses
// writes.
func TestAWriteAfterAnUnsureLeaveGoesThrough(t *testing.T) {
	ctx := context.Background()
	sess, st, f, g, _ := openGateLeaver(t)
	g.answers <- errors.New("fixture: no answer")
	close(g.gate)
	if err := leaveChat(ctx, sess, igGroup); err == nil || core.IsNotSent(err) {
		t.Fatalf("the leave: %v", err)
	}
	if st.LeaveState(igGroup) != store.Leaving {
		t.Fatalf("the mark: %q", st.LeaveState(igGroup))
	}
	before := len(f.written())
	if _, err := sess.Send(ctx, igGroup, core.Outgoing{Text: "fixture after"}); err != nil {
		t.Errorf("a send after an unsure leave: %v", err)
	}
	if len(f.written()) != before+1 {
		t.Errorf("the connector got %v", f.written()[before:])
	}
}

// Two leaves of one Chat take turns: the first one's sure refusal clears
// only its own mark, never one the second is counting on, so the second,
// which the Network takes, marks the Chat left and sends gone once.
func TestTwoLeavesOfAChatTakeTurns(t *testing.T) {
	ctx := context.Background()
	sess, st, _, g, _ := openGateLeaver(t)
	sink := sess.mx.sink.(*recSink)
	sink.reset()
	g.answers <- core.NotSent(errors.New("fixture refusal"))
	first := make(chan error, 1)
	go func() { first <- leaveChat(ctx, sess, igGroup) }()
	<-g.started
	second := make(chan error, 1)
	go func() { second <- leaveChat(ctx, sess, igGroup) }()
	time.Sleep(100 * time.Millisecond)
	close(g.gate)
	if err := <-first; !core.IsNotSent(err) {
		t.Fatalf("the first leave: %v", err)
	}
	if err := <-second; err != nil {
		t.Fatalf("the second leave: %v", err)
	}
	if st.LeaveState(igGroup) != store.Left || sink.count("chat gone") != 1 {
		t.Errorf("after the two leaves: state %q, events %v", st.LeaveState(igGroup), sink.events)
	}
}

// The account's join that the Network sends in a turn ahead of the leave's
// takes nothing from the leave: the mark is made in the leave's own turn,
// so the leave ends left with gone once, and X's delete that follows keeps
// the history.
func TestAJoinAheadOfTheLeavesTurnTakesNothingFromIt(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openLinkedIn(t)
	sess.ad = xLeaveFixture{liFixture{conn: conn}}
	sink := sess.mx.sink.(*recSink)
	const group = "5550000092"
	key := networkid.PortalKey{ID: group, Receiver: liAccount}
	portal := addGroup(t, sess, key, database.RoomTypeGroupDM)
	if _, err := st.InsertMessages([]store.Message{{Chat: group, ID: "x1", Sender: "5550000003", TS: 1000, Kind: "text", Text: "fixture"}}, false); err != nil {
		t.Fatal(err)
	}
	held, release := make(chan struct{}), make(chan struct{})
	go sess.inTurn(sess.login(), portal, func(ctx context.Context, portal *bridgev2.Portal) error {
		close(held)
		<-release
		// The Network's removal and join of the account, handled ahead of
		// the leave.
		sess.mx.setMember(group, ownerMXID, false, time.Now())
		sess.mx.setMember(group, ownerMXID, true, time.Now())
		return nil
	})
	<-held
	sink.reset()
	left := make(chan error, 1)
	go func() { left <- leaveChat(ctx, sess, group) }()
	time.Sleep(100 * time.Millisecond)
	close(release)
	if err := <-left; err != nil {
		t.Fatalf("the leave: %v", err)
	}
	if st.LeaveState(group) != store.Left || sink.count("chat gone") != 1 {
		t.Fatalf("after the leave: state %q, events %v", st.LeaveState(group), sink.events)
	}
	if err := sess.mx.BotIntent().DeleteRoom(ctx, portal.MXID, false); err != nil {
		t.Fatal(err)
	}
	if msg, _ := st.GetMessage(group, "x1", ""); msg == nil {
		t.Error("X's delete after the leave took the history")
	}
}

// An X Chat group can't be left: the connector's delete only takes it out
// of the account's inbox, and the account stays a member (the User's first
// live leave, 2026-12-11). CanLeave says no, so chats.leave answers
// unsupported before it reads the key, and Leave refuses it before the
// connector. A group of X's older direct messages still can be left.
func TestAnXChatGroupCannotBeLeft(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openLinkedIn(t)
	sess.ad = xLeaveFixture{liFixture{conn: conn}}
	const xchat, rest = "g2009030976899289452", "2009030976899289453"
	for _, id := range []string{xchat, rest} {
		addGroup(t, sess, networkid.PortalKey{ID: networkid.PortalID(id), Receiver: liAccount}, database.RoomTypeGroupDM)
	}
	if sess.CanLeave(xchat) || !sess.CanLeave(rest) {
		t.Fatalf("CanLeave: X Chat group %v, older group %v", sess.CanLeave(xchat), sess.CanLeave(rest))
	}
	if err := leaveChat(ctx, sess, xchat); !core.IsNotSent(err) {
		t.Errorf("leaving an X Chat group: %v", err)
	}
	conn.mu.Lock()
	n := len(conn.chatDeletes)
	conn.mu.Unlock()
	if n != 0 || st.LeaveState(xchat) != store.LeaveNone {
		t.Errorf("after the refusal: %d deletes, mark %q", n, st.LeaveState(xchat))
	}
}

// CanLeave says what Leave would: no for a shared Chat this sign-in has no
// record in, which Leave refuses before the Network (readLogin).
func TestCanLeaveAsksForTheSignInLeaveUses(t *testing.T) {
	ctx := context.Background()
	sess, conn, _ := openLinkedIn(t)
	shared := networkid.PortalKey{ID: "urn:li:msg_conversation:shared"}
	addGroup(t, sess, shared, database.RoomTypeGroupDM)
	if !sess.CanLeave(string(shared.ID)) {
		t.Fatal("a shared group this sign-in is in can't be left")
	}
	up, err := sess.br.DB.UserPortal.Get(ctx, sess.login().UserLogin, shared)
	if err != nil || up == nil {
		t.Fatalf("this sign-in's record of the Chat: %v, %v", up, err)
	}
	if err := sess.br.DB.UserPortal.Delete(ctx, up); err != nil {
		t.Fatal(err)
	}
	if sess.CanLeave(string(shared.ID)) {
		t.Error("CanLeave says yes to a Chat Leave refuses")
	}
	if err := leaveChat(ctx, sess, string(shared.ID)); !core.IsNotSent(err) {
		t.Errorf("Leave in a Chat with no record for this sign-in: %v", err)
	}
	if n := len(conn.seen()); n != 0 {
		t.Errorf("the connector saw %v", conn.seen())
	}
}

// CanLeave counts a room the stand-in made a moment ago, before bridgev2
// records it, as writable does (heldPortal), so the event that announces a
// new group says it can be left. Leave itself waits for the record.
func TestCanLeaveCountsARoomJustMade(t *testing.T) {
	ctx := context.Background()
	sess, _, _ := openLinkedIn(t)
	const fresh = "urn:li:msg_conversation:fresh"
	key := networkid.PortalKey{ID: fresh, Receiver: liAccount}
	portal, err := sess.br.GetPortalByKey(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	portal.RoomType = database.RoomTypeGroupDM
	if err := portal.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sess.st.EnsureChat(fresh, liAccount, "group"); err != nil {
		t.Fatal(err)
	}
	if sess.CanLeave(fresh) {
		t.Fatal("a group with no room can be left")
	}
	sess.mx.made.Store(key, time.Now())
	if !sess.CanLeave(fresh) {
		t.Error("a group whose room was just made can't be left")
	}
	if err := leaveChat(ctx, sess, fresh); !core.IsNotSent(err) {
		t.Errorf("Leave before bridgev2 records the room: %v", err)
	}
}

// Instagram's direct LeaveGroup sorts its errors as the connector does.
func TestInstagramLeaveErrors(t *testing.T) {
	for _, c := range []struct {
		err  error
		sure bool
	}{
		{instameow.ErrClientIsNil, true},
		{dgw.ErrSocketNotOpen, true},
		{httpclient.ErrTokenInvalidated, true},
		{httpclient.ErrChallengeRequired, true},
		{httpclient.ErrAccountSuspended, true},
		{fmt.Errorf("wrapped: %w", metatypes.ErrContentUnavailable), true},
		{instameow.ErrThreadNotFound, true},
		{dgw.ErrAckTimeout, false},
		{context.DeadlineExceeded, false},
		{httpclient.ErrRequestFailed, false},
		{errors.New("fixture: something else"), false},
	} {
		got := instagramLeaveError(c.err)
		if got == nil || core.IsNotSent(got) != c.sure {
			t.Errorf("%v: %v, want sure %v", c.err, got, c.sure)
		}
	}
	if instagramLeaveError(nil) != nil {
		t.Error("no error became one")
	}
}

// When the leave mark can't be read, the Network's delete keeps the
// Chat's history. The mark's column is renamed, so its read fails and a
// delete of the Chat would still go through.
func TestDeleteRoomKeepsHistoryWhenTheLeaveMarkCannotBeRead(t *testing.T) {
	ctx := context.Background()
	m, _ := newStandIn(t)
	const group = "g5550000095"
	room := standInGroup(t, m, group)
	raw, err := sql.Open("sqlite", filepath.Join(m.dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.Exec(`ALTER TABLE left_chats RENAME COLUMN state TO state_gone`); err != nil {
		t.Fatal(err)
	}
	if err := m.BotIntent().DeleteRoom(ctx, room, false); err != nil {
		t.Fatal(err)
	}
	if msg, _ := m.st.GetMessage(group, "g1", ""); msg == nil {
		t.Error("the delete took the history of a Chat whose leave mark can't be read")
	}
}

// A run brings a left Chat back only by a message it stores that was sent
// after the leave: one stored before doesn't count again. A leave the
// Network reports by the account's own member change is timed by the
// Network's clock, so a message sent after it, which the program handles
// later, still brings the Chat back.
func TestAReturnCountsOnlyMessagesSentAfterTheLeave(t *testing.T) {
	ctx := context.Background()
	m, _ := newStandIn(t)
	const group = "g5550000094"
	room := standInGroup(t, m, group)
	markLeft(t, m.st, group, 5000)
	ghost := m.GhostIntent(fixtureOther).GetMXID()
	// A newer message the store got another way, as kept history brings.
	if _, err := m.st.InsertMessages([]store.Message{{Chat: group, ID: "n1", Sender: string(fixtureOther), TS: 6000, Kind: "text", Text: "fixture newer"}}, false); err != nil {
		t.Fatal(err)
	}
	older, xOlder := textEvent(m, ghost, "o1", "fixture older", 100)
	newer, xNewer := textEvent(m, ghost, "n1", "fixture newer", 6000)
	if _, err := m.BatchSend(ctx, room, &mautrix.ReqBeeperBatchSend{Forward: true, Events: []*event.Event{older, newer}}, []*bridgev2.MatrixSendExtra{xOlder, xNewer}); err != nil {
		t.Fatal(err)
	}
	if m.st.LeaveState(group) != store.Left {
		t.Errorf("a forward run that stored only an older message brought the Chat back")
	}

	const other = "g5550000093"
	otherRoom := standInGroup(t, m, other)
	if _, err := m.st.MarkLeaving(other, 1); err != nil {
		t.Fatal(err)
	}
	leftAt := time.Now().Add(-time.Hour)
	leave := &event.Content{Parsed: &event.MemberEventContent{Membership: event.MembershipLeave}}
	if _, err := m.BotIntent().SendState(ctx, otherRoom, event.StateMember, ownerMXID.String(), leave, leftAt); err != nil {
		t.Fatal(err)
	}
	if at := leaveTime(m.st, other); m.st.LeaveState(other) != store.Left || at != leftAt.UnixMilli() {
		t.Fatalf("the leave's time: %d; want %d", at, leftAt.UnixMilli())
	}
	later, xLater := textEvent(m, ghost, "l1", "fixture later", leftAt.Add(time.Minute).UnixMilli())
	if _, err := m.GhostIntent(fixtureOther).SendMessage(ctx, otherRoom, later.Type, &later.Content, xLater); err != nil {
		t.Fatal(err)
	}
	if m.st.LeaveState(other) != store.LeaveNone {
		t.Errorf("a message sent after the Network's leave left the Chat %q", m.st.LeaveState(other))
	}
}
