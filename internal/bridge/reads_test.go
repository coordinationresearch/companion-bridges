package bridge

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-whatsapp/pkg/connector"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/wadb"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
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

// More fixture IDs. The 555 numbers are not real and the hidden ID is made up.
const (
	fixtureThird  = "15555550145"
	fixtureHidden = "lid-900000000000001"
	fixtureGroup  = "15555550100-1600000000@g.us"
)

func memberIDs(t *testing.T, m *matrix, chat string) []store.Member {
	t.Helper()
	members, err := m.st.Members(chat)
	if err != nil {
		t.Fatal(err)
	}
	return members
}

func sameMemberSet(got []store.Member, want ...store.Member) bool {
	if len(got) != len(want) {
		return false
	}
	seen := map[store.Member]bool{}
	for _, g := range got {
		seen[g] = true
	}
	for _, w := range want {
		if !seen[w] {
			return false
		}
	}
	return true
}

// The stand-in keeps a Chat's members in the shapes bridgev2 reports them:
// a whole list with a new room, then one member at a time.
func TestStandInKeepsMembers(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	m.self = func() networkid.UserID { return fixtureAccount }
	key := networkid.PortalKey{ID: fixtureGroup}
	room := m.GenerateDeterministicRoomID(key)
	bot := m.BotIntent()
	ghost := func(user string) id.UserID { return m.FormatGhostMXID(networkid.UserID(user)) }
	self := store.Member{ID: fixtureAccount, Self: true}

	// The account comes both as the Owner and as its own ghost: one member.
	if _, err := bot.CreateRoom(ctx, &mautrix.ReqCreateRoom{
		BeeperLocalRoomID:    room,
		BeeperInitialMembers: []id.UserID{botMXID, ghost(fixtureOther), ghost(fixtureAccount), ownerMXID},
	}); err != nil {
		t.Fatal(err)
	}
	if got := memberIDs(t, m, fixtureGroup); !sameMemberSet(got, store.Member{ID: fixtureOther}, self) {
		t.Fatalf("members after CreateRoom: %+v", got)
	}
	m.flushMembers()
	if sink.count("chat members") != 0 || sink.count("chat created") != 1 {
		t.Fatalf("a new Chat's members come with its created event: %v", sink.events)
	}

	state := func(user id.UserID, membership event.Membership) {
		t.Helper()
		if _, err := bot.SendState(ctx, room, event.StateMember, user.String(), &event.Content{Parsed: &event.MemberEventContent{Membership: membership}}, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	// Two people join, the way bridgev2 reports each: an invite, then a join.
	state(ghost(fixtureThird), event.MembershipInvite)
	state(ghost(fixtureThird), event.MembershipJoin)
	if err := m.GhostIntent(fixtureHidden).EnsureJoined(ctx, room); err != nil {
		t.Fatal(err)
	}
	state(botMXID, event.MembershipJoin)
	if got := memberIDs(t, m, fixtureGroup); !sameMemberSet(got, store.Member{ID: fixtureOther}, store.Member{ID: fixtureThird}, store.Member{ID: fixtureHidden}, self) {
		t.Fatalf("members after two joins: %+v", got)
	}
	m.flushMembers()
	if sink.count("chat members") != 1 {
		t.Fatalf("changes close together make one event: %v", sink.events)
	}

	// bridgev2 learns who is in the Chat from the stand-in, so that it can
	// report who left.
	listed, err := m.GetMembers(ctx, room)
	if err != nil || len(listed) != 4 || listed[ownerMXID] == nil || listed[ghost(fixtureHidden)] == nil || listed[ghost(fixtureAccount)] != nil {
		t.Fatalf("GetMembers: %d members, %v", len(listed), err)
	}
	for _, content := range listed {
		if content.Membership != event.MembershipJoin {
			t.Errorf("a stored member is listed as %q", content.Membership)
		}
	}

	state(ghost(fixtureOther), event.MembershipLeave)
	state(ghost(fixtureOther), event.MembershipLeave) // again: no change, no event
	m.flushMembers()
	if got := memberIDs(t, m, fixtureGroup); !sameMemberSet(got, store.Member{ID: fixtureThird}, store.Member{ID: fixtureHidden}, self) {
		t.Fatalf("members after one left: %+v", got)
	}
	state(ownerMXID, event.MembershipLeave)
	m.flushMembers()
	if got := memberIDs(t, m, fixtureGroup); !sameMemberSet(got, store.Member{ID: fixtureThird}, store.Member{ID: fixtureHidden}) || sink.count("chat members") != 3 {
		t.Fatalf("after the account left: %+v, %v", got, sink.events)
	}

	// Without a flush, the event still arrives by itself.
	old := memberNoteDelay
	memberNoteDelay = 10 * time.Millisecond
	defer func() { memberNoteDelay = old }()
	state(ghost(fixtureOther), event.MembershipJoin)
	deadline := time.Now().Add(5 * time.Second)
	for sink.count("chat members") != 4 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if sink.count("chat members") != 4 {
		t.Fatalf("a member change was never announced: %v", sink.events)
	}
}

// A hidden ID is digits like a phone number. Only the connector's prefix
// tells them apart, and a hidden ID must never be given as a number.
func TestWhatsAppHandles(t *testing.T) {
	for user, want := range map[string]core.Handle{
		"15555550123":         {Kind: "phone", Value: "+15555550123"},
		"lid-900000000000001": {Kind: "network_id", Value: "lid-900000000000001"},
		"lid-15555550123":     {Kind: "network_id", Value: "lid-15555550123"},
		"bot-15555550123":     {Kind: "network_id", Value: "bot-15555550123"},
		"05555550123":         {Kind: "network_id", Value: "05555550123"},
		"555":                 {Kind: "network_id", Value: "555"},
		"1555555012345678":    {Kind: "network_id", Value: "1555555012345678"},
		"1555555x123":         {Kind: "network_id", Value: "1555555x123"},
		"":                    {Kind: "network_id", Value: ""},
	} {
		if got := (WhatsApp{}).Handle(networkid.UserID(user)); got != want {
			t.Errorf("%q: got %+v, want %+v", user, got, want)
		}
	}
}

// A folder with kept history opens with no bridge. Its Session gives Handles
// by the Network's rule, finds files fetched before the sign-out, and
// reaches nothing on the Network.
func TestKeptSessionReadsWithoutABridge(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	n := &Network{Adapter: WhatsApp{}}
	sess, err := n.OpenKept(ctx, dir, st, fixtureAccount)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "bridge.db")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("OpenKept made a bridge database: %v", err)
	}
	if sess.Account() != fixtureAccount || sess.Handle(fixtureOther).Kind != core.HandlePhone || sess.Handle("lid-900000000000001").Kind != core.HandleNetworkID {
		t.Errorf("account or Handles: %q %+v", sess.Account(), sess.Handle(fixtureOther))
	}
	files := filepath.Join(dir, "files")
	if err := store.EnsureDir(files); err != nil {
		t.Fatal(err)
	}
	uploaded := "mxc://" + serverName + "/u0011"
	fetched := "mxc://" + serverName + "/00aa"
	for _, path := range []string{filepath.Join(files, "u0011"), fetchedPath(fetched, files)} {
		if err := os.WriteFile(path, []byte("fixture"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for uri, want := range map[string]bool{uploaded: true, fetched: true, "mxc://" + serverName + "/00bb": false} {
		path, err := sess.File(ctx, store.Message{ID: "m1", File: &store.File{URI: uri}}, files)
		if want != (err == nil && path != "") {
			t.Errorf("%s: %q %v", uri, path, err)
		}
		if !want && !errors.Is(err, core.ErrSignedOut) {
			t.Errorf("a file never fetched: %v", err)
		}
	}
	if _, err := sess.Send(ctx, fixtureOwnChat, core.Outgoing{Text: "fixture"}); !core.IsNotSent(err) {
		t.Errorf("send: %v", err)
	}
	if sess.IsOwnChat(fixtureOwnChat) || sess.FetchOlder(ctx, fixtureChat) == nil || sess.Logout(ctx) == nil {
		t.Error("a kept Session reached for the Network")
	}
}

// A reaction stays on the part of a split message the connector names, in
// history and live, and its removal is announced for that part.
func TestReactionsKeepTheirPart(t *testing.T) {
	ctx := context.Background()
	m, _ := newStandIn(t)
	key := networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount}
	room := m.GenerateDeterministicRoomID(key)
	ghost := m.GhostIntent(fixtureOther)
	if _, err := m.BotIntent().CreateRoom(ctx, &mautrix.ReqCreateRoom{IsDirect: true, BeeperLocalRoomID: room}); err != nil {
		t.Fatal(err)
	}
	part := func(partID, text string) (*event.Event, *bridgev2.MatrixSendExtra) {
		evt, extra := textEvent(m, ghost.GetMXID(), "split", text, 1000)
		evt.ID = m.GenerateDeterministicEventID(room, key, "split", networkid.PartID(partID))
		extra.MessageMeta.PartID = networkid.PartID(partID)
		return evt, extra
	}
	ea, xa := part("a", "caption")
	eb, xb := part("b", "second")
	reaction := func(ref id.EventID, target id.EventID, partID string, sender networkid.UserID) (*event.Event, *bridgev2.MatrixSendExtra) {
		return &event.Event{
			Type: event.EventReaction, Sender: ghost.GetMXID(), Timestamp: 1010, ID: ref,
			Content: event.Content{Parsed: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: target, Key: "+"}}},
		}, &bridgev2.MatrixSendExtra{ReactionMeta: &database.Reaction{MessageID: "split", MessagePartID: networkid.PartID(partID), SenderID: sender}}
	}
	rb, xrb := reaction("$rb", eb.ID, "b", fixtureOther)
	if _, err := m.BatchSend(ctx, room, &mautrix.ReqBeeperBatchSend{Forward: true, Events: []*event.Event{ea, eb, rb}},
		[]*bridgev2.MatrixSendExtra{xa, xb, xrb}); err != nil {
		t.Fatal(err)
	}
	on := func(partID string) []store.Reaction {
		t.Helper()
		msg, err := m.st.GetMessage(fixtureChat, "split", partID)
		if err != nil || msg == nil {
			t.Fatalf("part %q: %v", partID, err)
		}
		return msg.Reactions
	}
	if len(on("a")) != 0 || len(on("b")) != 1 {
		t.Fatalf("a reaction on the second part in history: first part %+v, second part %+v", on("a"), on("b"))
	}
	// Live, on the first part, from someone else.
	ra, xra := reaction("", ea.ID, "a", fixtureThird)
	live, err := ghost.SendMessage(ctx, room, event.EventReaction, &ra.Content, xra)
	if err != nil {
		t.Fatal(err)
	}
	if len(on("a")) != 1 || on("a")[0].Sender != fixtureThird || len(on("b")) != 1 || on("b")[0].Sender != fixtureOther {
		t.Fatalf("live reaction on the first part: first part %+v, second part %+v", on("a"), on("b"))
	}
	if _, err := ghost.SendMessage(ctx, room, event.EventRedaction, &event.Content{Parsed: &event.RedactionEventContent{Redacts: live.EventID}}, nil); err != nil {
		t.Fatal(err)
	}
	if len(on("a")) != 0 || len(on("b")) != 1 {
		t.Fatalf("after removing the first part's reaction: first part %+v, second part %+v", on("a"), on("b"))
	}
}

// selfAdapter is hangAdapter for an account whose own ID is known.
type selfAdapter struct{ hangAdapter }

func (selfAdapter) Self(*bridgev2.UserLogin) networkid.UserID { return fixtureAccount }

func openFixtureSession(t *testing.T, dir string, st *store.Store) *Session {
	t.Helper()
	ctx := context.Background()
	conn := &hangConnector{entered: make(chan struct{}), release: make(chan struct{})}
	close(conn.release) // this Network's disconnect returns at once
	opened, err := (&Network{Adapter: selfAdapter{hangAdapter{conn: conn}}}).Open(ctx, dir, st, &recSink{})
	if err != nil {
		t.Fatal(err)
	}
	sess := opened.(*Session)
	if sess.Account() == "" {
		user, err := sess.br.GetUserByMXID(ctx, ownerMXID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := user.NewLogin(ctx, &database.UserLogin{ID: fixtureAccount, RemoteName: "fixture"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	return sess
}

// Every resync of a Chat invites and joins the account again, as the Owner
// and as the account's own ghost. None of it is a change, so none sends an
// event.
func TestResyncOfTheAccountSendsNothing(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	m.self = func() networkid.UserID { return fixtureAccount }
	key := networkid.PortalKey{ID: fixtureGroup}
	room := m.GenerateDeterministicRoomID(key)
	bot := m.BotIntent()
	own := m.FormatGhostMXID(fixtureAccount)
	if _, err := bot.CreateRoom(ctx, &mautrix.ReqCreateRoom{
		BeeperLocalRoomID:    room,
		BeeperInitialMembers: []id.UserID{botMXID, m.FormatGhostMXID(fixtureOther), ownerMXID},
	}); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 3; round++ {
		for _, who := range []id.UserID{ownerMXID, own, m.FormatGhostMXID(fixtureOther)} {
			for _, membership := range []event.Membership{event.MembershipInvite, event.MembershipJoin} {
				if _, err := bot.SendState(ctx, room, event.StateMember, who.String(), &event.Content{Parsed: &event.MemberEventContent{Membership: membership}}, time.Time{}); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := m.GhostIntent(fixtureAccount).EnsureJoined(ctx, room); err != nil {
			t.Fatal(err)
		}
	}
	m.flushMembers()
	if n := sink.count("chat members"); n != 0 {
		t.Errorf("a resync that changed nothing sent %d member events", n)
	}
	m.calls.mu.Lock()
	stored := m.calls.n["member change stored"]
	m.calls.mu.Unlock()
	if stored != 0 {
		t.Errorf("a resync that changed nothing stored %d member changes", stored)
	}
	if got := memberIDs(t, m, fixtureGroup); !sameMemberSet(got, store.Member{ID: fixtureOther}, store.Member{ID: fixtureAccount, Self: true}) {
		t.Errorf("members after the resync: %+v", got)
	}
}

// bridgev2 can report a member of a Chat that was deleted, or that it never
// made a room for. That must not bring the Chat back, store a member or send
// an event.
func TestMemberChangeNeverMakesAChat(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	m.self = func() networkid.UserID { return fixtureAccount }
	key := networkid.PortalKey{ID: fixtureGroup}
	room := m.GenerateDeterministicRoomID(key)
	bot := m.BotIntent()
	late := func() {
		t.Helper()
		for _, membership := range []event.Membership{event.MembershipInvite, event.MembershipJoin, event.MembershipLeave, event.MembershipJoin} {
			if _, err := bot.SendState(ctx, room, event.StateMember, m.FormatGhostMXID(fixtureThird).String(), &event.Content{Parsed: &event.MemberEventContent{Membership: membership}}, time.Time{}); err != nil {
				t.Fatal(err)
			}
		}
		if err := m.GhostIntent(fixtureOther).EnsureJoined(ctx, room); err != nil {
			t.Fatal(err)
		}
		m.flushMembers()
		if c, _ := m.st.GetChat(fixtureGroup); c != nil {
			t.Fatalf("a member change made a Chat: %+v", c)
		}
		if n, _ := m.st.MemberCount(fixtureGroup); n != 0 {
			t.Fatalf("a Chat that is not stored has %d members", n)
		}
		if n := sink.count("chat members"); n != 0 {
			t.Fatalf("a member change for a Chat that is not stored sent %d events", n)
		}
	}
	late() // a Chat that was never made
	if _, err := bot.CreateRoom(ctx, &mautrix.ReqCreateRoom{
		BeeperLocalRoomID:    room,
		BeeperInitialMembers: []id.UserID{botMXID, m.FormatGhostMXID(fixtureOther), ownerMXID},
	}); err != nil {
		t.Fatal(err)
	}
	if n, _ := m.st.MemberCount(fixtureGroup); n != 2 {
		t.Fatalf("a new Chat has %d members, want 2", n)
	}
	if err := bot.DeleteRoom(ctx, room, false); err != nil {
		t.Fatal(err)
	}
	late() // a Chat that was deleted
}

// A room name, like a member change, must not bring back a Chat that was
// deleted or make one that was never made. A stored Chat still takes it.
func TestRoomNameNeverMakesAChat(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	key := networkid.PortalKey{ID: fixtureGroup}
	room := m.GenerateDeterministicRoomID(key)
	bot := m.BotIntent()
	name := func(text string) {
		t.Helper()
		if _, err := bot.SendState(ctx, room, event.StateRoomName, "", &event.Content{Parsed: &event.RoomNameEventContent{Name: text}}, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	late := func() {
		t.Helper()
		name("Fixture Late Name")
		if c, _ := m.st.GetChat(fixtureGroup); c != nil {
			t.Fatalf("a room name made a Chat: %+v", c)
		}
		if n := sink.count("chat name"); n != 0 {
			t.Fatalf("a room name for a Chat that is not stored sent %d events", n)
		}
	}
	late() // a Chat that was never made
	if _, err := bot.CreateRoom(ctx, &mautrix.ReqCreateRoom{BeeperLocalRoomID: room}); err != nil {
		t.Fatal(err)
	}
	name("Fixture Group")
	if c, _ := m.st.GetChat(fixtureGroup); c == nil || c.Name != "Fixture Group" || c.Kind != "group" {
		t.Fatalf("a stored Chat did not take its name: %+v", c)
	}
	if n := sink.count("chat name"); n != 1 {
		t.Fatalf("a stored Chat's name sent %d events, want 1", n)
	}
	sink.reset()
	if err := bot.DeleteRoom(ctx, room, false); err != nil {
		t.Fatal(err)
	}
	late() // a Chat that was deleted
}

// A Chat keeps the avatar bridgev2 gives with the room and later, never for
// a Chat that is not stored, and how far the Owner read on any device.
func TestStandInKeepsAvatarAndReadMark(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	key := networkid.PortalKey{ID: fixtureGroup}
	room := m.GenerateDeterministicRoomID(key)
	bot := m.BotIntent()
	first, second := m.FormatGhostMXID(fixtureOther), id.ContentURIString("mxc://"+serverName+"/00bb")
	avatar := func(uri id.ContentURIString) {
		t.Helper()
		if _, err := bot.SendState(ctx, room, event.StateRoomAvatar, "", &event.Content{Parsed: &event.RoomAvatarEventContent{URL: uri}}, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	avatar(second)
	if c, _ := m.st.GetChat(fixtureGroup); c != nil || sink.count("chat avatar") != 0 {
		t.Fatalf("an avatar made a Chat: %+v", c)
	}
	if _, err := bot.CreateRoom(ctx, &mautrix.ReqCreateRoom{
		BeeperLocalRoomID: room,
		InitialState: []*event.Event{{Type: event.StateRoomAvatar, Content: event.Content{
			Parsed: &event.RoomAvatarEventContent{URL: "mxc://" + serverName + "/00aa"},
		}}},
	}); err != nil {
		t.Fatal(err)
	}
	if c, _ := m.st.GetChat(fixtureGroup); c == nil || c.Avatar != "mxc://"+serverName+"/00aa" {
		t.Fatalf("the avatar with the room: %+v", c)
	}
	avatar(second)
	if c, _ := m.st.GetChat(fixtureGroup); c.Avatar != string(second) || sink.count("chat avatar") != 1 {
		t.Fatalf("the new avatar: %+v, %d events", c, sink.count("chat avatar"))
	}

	evt, extra := textEvent(m, first, "m1", "fixture", 1000)
	if _, err := m.GhostIntent(fixtureOther).SendMessage(ctx, room, evt.Type, &evt.Content, extra); err != nil {
		t.Fatal(err)
	}
	stored, _ := m.st.GetMessage(fixtureGroup, "m1", "")
	owner, _, _ := m.NewUserIntent(ctx, ownerMXID, "")
	if err := m.GhostIntent(fixtureOther).MarkRead(ctx, room, id.EventID(stored.Ref), time.Now()); err != nil {
		t.Fatal(err)
	}
	if c, _ := m.st.GetChat(fixtureGroup); c.ReadID != "" {
		t.Fatalf("someone else's receipt moved the read mark: %+v", c)
	}
	if err := owner.MarkRead(ctx, room, id.EventID(stored.Ref), time.Now()); err != nil {
		t.Fatal(err)
	}
	if c, _ := m.st.GetChat(fixtureGroup); c.ReadID != "m1" || c.ReadTS != 1000 {
		t.Fatalf("the Owner's read mark: %+v", c)
	}
}

// saidAdapter answers what the Network said about a Chat's history.
type saidAdapter struct {
	Adapter
	complete *bool
}

func (a saidAdapter) HistoryComplete(context.Context, *bridgev2.UserLogin, networkid.PortalID) bool {
	return *a.complete
}

// WhatsApp says a Chat's history is complete with one value only. No row, no
// value, "more remains on the phone" and both on-demand answers that leave
// more on the phone are all not complete.
func TestOnlyOneEndOfHistoryTypeIsComplete(t *testing.T) {
	if historyComplete(nil) {
		t.Error("a Chat the history never included is complete")
	}
	if historyComplete(&wadb.Conversation{}) {
		t.Error("a conversation with no end-of-history type is complete")
	}
	for value := range waHistorySync.Conversation_EndOfHistoryTransferType_name {
		kind := waHistorySync.Conversation_EndOfHistoryTransferType(value)
		want := kind == waHistorySync.Conversation_COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY
		if got := historyComplete(&wadb.Conversation{EndOfHistoryTransferType: &kind}); got != want {
			t.Errorf("end-of-history type %d: complete is %v, want %v", value, got, want)
		}
	}
	if len(waHistorySync.Conversation_EndOfHistoryTransferType_name) != 4 {
		t.Errorf("the library has a new end-of-history type; decide what it means for start")
	}
	// A login that is not WhatsApp's own client has said nothing.
	if (WhatsApp{}).HistoryComplete(context.Background(), &bridgev2.UserLogin{}, fixtureChat) {
		t.Error("a login with no WhatsApp client says the history is complete")
	}
}

// HistoryComplete reads the connector's own table, through the connector's
// own query, for the Chat the portal names.
func TestHistoryCompleteReadsTheConnectorsConversation(t *testing.T) {
	ctx := context.Background()
	raw, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "bridge.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	db, err := dbutil.NewWithDB(raw, "sqlite")
	if err != nil {
		t.Fatal(err)
	}
	conn := &connector.WhatsAppConnector{DB: wadb.New("fixture", db, zerolog.Nop())}
	if err := conn.DB.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	login := &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: fixtureAccount}}
	login.Client = &connector.WhatsAppClient{Main: conn, UserLogin: login}
	chats := map[waHistorySync.Conversation_EndOfHistoryTransferType]types.JID{
		waHistorySync.Conversation_COMPLETE_BUT_MORE_MESSAGES_REMAIN_ON_PRIMARY:                   types.NewJID("15555550120", types.DefaultUserServer),
		waHistorySync.Conversation_COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY:                 types.NewJID("15555550121", types.DefaultUserServer),
		waHistorySync.Conversation_COMPLETE_ON_DEMAND_SYNC_BUT_MORE_MSG_REMAIN_ON_PRIMARY:         types.NewJID("15555550122", types.DefaultUserServer),
		waHistorySync.Conversation_COMPLETE_ON_DEMAND_SYNC_WITH_MORE_MSG_ON_PRIMARY_BUT_NO_ACCESS: types.NewJID("15555550124", types.DefaultUserServer),
	}
	for kind, jid := range chats {
		row := wadb.NewConversation(fixtureAccount, jid, &waHistorySync.Conversation{EndOfHistoryTransferType: &kind}, time.Unix(1700000000, 0))
		if err := conn.DB.Conversation.Put(ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	for kind, jid := range chats {
		want := kind == waHistorySync.Conversation_COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY
		if got := (WhatsApp{}).HistoryComplete(ctx, login, waid.MakePortalID(jid)); got != want {
			t.Errorf("a Chat stored with end-of-history type %d: complete is %v, want %v", kind, got, want)
		}
	}
	never := waid.MakePortalID(types.NewJID("15555550125", types.DefaultUserServer))
	if (WhatsApp{}).HistoryComplete(ctx, login, never) {
		t.Error("a Chat the history never included is complete")
	}
}

// The first message is reached only when bridgev2's history task for the
// Chat says the Network has no more, and stops being reached when the
// Network takes that back.
func TestReachedStartFollowsTheHistoryTask(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	sess := openFixtureSession(t, dir, st)
	defer sess.Close()
	key := networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount}
	if _, err := sess.br.GetPortalByKey(ctx, key); err != nil {
		t.Fatal(err)
	}
	if sess.ReachedStart(ctx, fixtureChat) {
		t.Error("a Chat the store does not hold has reached its start")
	}
	st.EnsureChat(fixtureChat, fixtureAccount, "dm")
	if sess.ReachedStart(ctx, fixtureChat) {
		t.Error("a Chat with no history task has reached its start")
	}
	tasks := sess.br.DB.BackfillTask
	if err := tasks.EnsureExists(ctx, key, fixtureAccount); err != nil {
		t.Fatal(err)
	}
	if sess.ReachedStart(ctx, fixtureChat) {
		t.Error("a history task that is not done has reached the start")
	}
	if err := tasks.Upsert(ctx, &database.BackfillTask{PortalKey: key, UserLoginID: fixtureAccount, BatchCount: 1, IsDone: true,
		NextDispatchMinTS: database.BackfillNextDispatchNever}); err != nil {
		t.Fatal(err)
	}
	// The task is done when the connector answers "no more", which it also
	// does for a Chat the history never included and when the phone still
	// holds more. Only the Network's own word makes it the start.
	if sess.ReachedStart(ctx, fixtureChat) {
		t.Error("the history task is done, the Network did not say the history is complete, and start is reached")
	}
	said := true
	sess.ad = saidAdapter{Adapter: sess.ad, complete: &said}
	if !sess.ReachedStart(ctx, fixtureChat) {
		t.Error("the Network said there is no older history, and start is not reached")
	}
	if err := tasks.MarkNotDone(ctx, key, fixtureAccount); err != nil {
		t.Fatal(err)
	}
	if sess.ReachedStart(ctx, fixtureChat) {
		t.Error("the Network sent more history, and start is still reached")
	}
}

// A folder from before members were stored gets each one-to-one Chat's two
// members when it opens, from what bridgev2 already keeps.
func TestOpenGivesOldOneToOneChatsTheirMembers(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	sess := openFixtureSession(t, dir, st)
	key := networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount}
	portal, err := sess.br.GetPortalByKey(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = sess.mx.GenerateDeterministicRoomID(key)
	portal.RoomType = database.RoomTypeDM
	portal.OtherUserID = fixtureOther
	if err := portal.Save(ctx); err != nil {
		t.Fatal(err)
	}
	st.EnsureChat(fixtureChat, fixtureAccount, "dm")
	st.EnsureChat(fixtureGroup, "", "group")
	sess.Close()
	if n, _ := st.MemberCount(fixtureChat); n != 0 {
		t.Fatalf("the Chat has %d members before the folder opens again", n)
	}

	sink := &recSink{}
	conn := &hangConnector{entered: make(chan struct{}), release: make(chan struct{})}
	close(conn.release)
	again, err := (&Network{Adapter: selfAdapter{hangAdapter{conn: conn}}}).Open(ctx, dir, st, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	members, _ := st.Members(fixtureChat)
	if !sameMemberSet(members, store.Member{ID: fixtureOther}, store.Member{ID: fixtureAccount, Self: true}) {
		t.Errorf("the one-to-one Chat's members: %+v", members)
	}
	if n, _ := st.MemberCount(fixtureGroup); n != 0 {
		t.Errorf("a group got %d members from nothing", n)
	}
	if sink.count("chat members") != 0 {
		t.Errorf("filling in old members sent events: %v", sink.events)
	}
}

// A member's new name is in the answers of the Chats the person is in, and
// a Chat a reader holds learns it only from an event: the program stores the
// name with none of its own. Each such Chat is told once, as a member change
// is; the same name again, or a person in no Chat, tells nothing.
func TestNameChangeTellsThePersonsChats(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	m.self = func() networkid.UserID { return fixtureAccount }
	bot := m.BotIntent()
	for _, chat := range []networkid.PortalID{fixtureGroup, fixtureChat} {
		room := m.GenerateDeterministicRoomID(networkid.PortalKey{ID: chat})
		if _, err := bot.CreateRoom(ctx, &mautrix.ReqCreateRoom{
			BeeperLocalRoomID:    room,
			BeeperInitialMembers: []id.UserID{botMXID, m.FormatGhostMXID(fixtureOther), ownerMXID},
		}); err != nil {
			t.Fatal(err)
		}
	}
	m.flushMembers()
	sink.reset()
	ghost := m.GhostIntent(fixtureOther)
	if err := ghost.SetDisplayName(ctx, "Fixture Person"); err != nil {
		t.Fatal(err)
	}
	m.flushMembers()
	if n := sink.count("chat members"); n != 2 {
		t.Fatalf("a new name told %d Chats, want 2", n)
	}
	sink.reset()
	if err := ghost.SetDisplayName(ctx, "Fixture Person"); err != nil {
		t.Fatal(err)
	}
	if err := m.GhostIntent(fixtureThird).SetDisplayName(ctx, "Fixture Third"); err != nil {
		t.Fatal(err)
	}
	m.flushMembers()
	if n := sink.count("chat members"); n != 0 {
		t.Fatalf("the same name, or a person in no Chat, told %d Chats", n)
	}
	// A different name for a person already named tells both Chats again.
	if err := ghost.SetDisplayName(ctx, "Fixture Renamed"); err != nil {
		t.Fatal(err)
	}
	m.flushMembers()
	if n := sink.count("chat members"); n != 2 || m.st.ContactName(fixtureOther) != "Fixture Renamed" {
		t.Fatalf("a rename told %d Chats and kept %q", n, m.st.ContactName(fixtureOther))
	}
	if m.st.ContactName(fixtureThird) != "Fixture Third" {
		t.Fatal("a person in no Chat lost their name")
	}
}
