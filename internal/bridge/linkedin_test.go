package bridge

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	slackgo "github.com/slack-go/slack"
	linkedin "go.mau.fi/mautrix-linkedin/pkg/connector"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Invented LinkedIn IDs, in the connector's shapes.
const (
	liAccount = "ACoAAFixtureAccount555"
	liOther   = "ACoAAFixturePerson555"
	liChat    = "urn:li:msg_conversation:(urn:li:fsd_profile:ACoAAFixtureAccount555,2-Zml4dHVyZS1jaGF0LTU1NQ==)"
	liGroup   = "urn:li:msg_conversation:(urn:li:fsd_profile:ACoAAFixtureAccount555,2-Zml4dHVyZS1ncm91cC01NTU=)"
	liMine    = "urn:li:msg_message:(urn:li:fsd_profile:ACoAAFixtureAccount555,2-bWluZQ==)"
	liTheirs  = "urn:li:msg_message:(urn:li:fsd_profile:ACoAAFixturePerson555,2-dGhlaXJz)"
)

// liConnector is a LinkedIn-shaped Network that records every write the
// bridge hands it and sends nothing anywhere.
type liConnector struct {
	*hangConnector
	mu    sync.Mutex
	calls []string
	// caps, when set, are the room features every portal reports.
	caps *event.RoomFeatures
	// msgs and reads are what the bridge handed over, whole.
	msgs  []*bridgev2.MatrixMessage
	reads []*bridgev2.MatrixReadReceipt
	// readErr, when set, is how the Network answers a read receipt.
	readErr error
	// chatType is the type the Network's chat info gives, and chatErr, when
	// set, how it refuses chat info, as Slack does for a channel the account
	// is not in.
	chatType *database.RoomType
	chatErr  error
	// left makes Slack's own answer about a channel, asked afresh, say the
	// account is not in it, whatever chat info says.
	left bool
	// asked counts those fresh answers.
	asked int
	// slow, when set, is how long each send and read receipt takes, and
	// busy and overlaps count those running at once.
	slow     time.Duration
	busy     int
	overlaps int
	// onCaps, when set, runs as bridgev2 asks a portal's room features,
	// which it does for a send before it looks up the reply's target.
	onCaps func()
}

// working marks a send or receipt running until the returned func runs,
// after slow, and counts one that runs beside another.
func (c *liConnector) working() func() {
	c.mu.Lock()
	c.busy++
	if c.busy > 1 {
		c.overlaps++
	}
	slow := c.slow
	c.mu.Unlock()
	time.Sleep(slow)
	return func() {
		c.mu.Lock()
		c.busy--
		c.mu.Unlock()
	}
}

func (c *liConnector) note(call string) {
	c.mu.Lock()
	c.calls = append(c.calls, call)
	c.mu.Unlock()
}

func (c *liConnector) seen() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...)
}

func (c *liConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	login.Client = &liClient{hangClient: &hangClient{conn: c.hangConnector}, conn: c}
	return nil
}

type liClient struct {
	*hangClient
	conn *liConnector
}

func (c *liClient) IsThisUser(_ context.Context, user networkid.UserID) bool {
	return user == liAccount
}

func (c *liClient) GetChatInfo(context.Context, *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	c.conn.mu.Lock()
	defer c.conn.mu.Unlock()
	if c.conn.chatErr != nil {
		return nil, c.conn.chatErr
	}
	return &bridgev2.ChatInfo{Type: c.conn.chatType}, nil
}

// AskConversation implements conversationAsker as Slack's
// conversations.info would answer for a channel.
func (c *liClient) AskConversation(_ context.Context, channelID string) (*slackgo.Channel, error) {
	c.conn.mu.Lock()
	defer c.conn.mu.Unlock()
	c.conn.asked++
	if c.conn.chatErr != nil {
		return nil, c.conn.chatErr
	}
	ch := &slackgo.Channel{IsChannel: true, IsMember: !c.conn.left}
	ch.ID = channelID
	return ch, nil
}

func (c *liClient) GetCapabilities(context.Context, *bridgev2.Portal) *event.RoomFeatures {
	c.conn.mu.Lock()
	hook := c.conn.onCaps
	c.conn.mu.Unlock()
	if hook != nil {
		hook()
	}
	if c.conn.caps != nil {
		return c.conn.caps
	}
	return &event.RoomFeatures{}
}

func (c *liClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	defer c.conn.working()()
	c.conn.mu.Lock()
	c.conn.msgs = append(c.conn.msgs, msg)
	c.conn.mu.Unlock()
	c.conn.note("send")
	return &bridgev2.MatrixMessageResponse{DB: &database.Message{ID: "urn:li:msg_message:sent", SenderID: liAccount, Timestamp: time.Now()}}, nil
}

func (c *liClient) PreHandleMatrixReaction(_ context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	key := msg.Content.RelatesTo.Key
	return bridgev2.MatrixReactionPreResponse{SenderID: liAccount, EmojiID: networkid.EmojiID(key), Emoji: key}, nil
}

func (c *liClient) HandleMatrixReaction(_ context.Context, msg *bridgev2.MatrixReaction) (*database.Reaction, error) {
	c.conn.note("react " + string(msg.TargetMessage.ID))
	return &database.Reaction{}, nil
}

func (c *liClient) HandleMatrixReactionRemove(_ context.Context, msg *bridgev2.MatrixReactionRemove) error {
	c.conn.note("unreact " + string(msg.TargetReaction.MessageID))
	return nil
}

func (c *liClient) HandleMatrixReadReceipt(_ context.Context, msg *bridgev2.MatrixReadReceipt) error {
	defer c.conn.working()()
	c.conn.mu.Lock()
	c.conn.reads = append(c.conn.reads, msg)
	err := c.conn.readErr
	c.conn.mu.Unlock()
	c.conn.note("read")
	return err
}

// liFixture is the LinkedIn Adapter over liConnector.
type liFixture struct {
	LinkedIn
	conn *liConnector
}

func (a liFixture) Connector() (bridgev2.NetworkConnector, error) { return a.conn, nil }

// openLinkedIn opens a signed-in LinkedIn-shaped account whose one Chat with
// someone else holds a message the account sent and one the other person
// sent, in bridgev2's record and in the store alike.
func openLinkedIn(t *testing.T) (*Session, *liConnector, *store.Store) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	hc := &hangConnector{entered: make(chan struct{}), release: make(chan struct{})}
	close(hc.release)
	conn := &liConnector{hangConnector: hc}
	opened, err := (&Network{Adapter: liFixture{conn: conn}}).Open(ctx, dir, st, &recSink{})
	if err != nil {
		t.Fatal(err)
	}
	sess := opened.(*Session)
	t.Cleanup(sess.Close)
	user, err := sess.br.GetUserByMXID(ctx, ownerMXID)
	if err != nil {
		t.Fatal(err)
	}
	login, err := user.NewLogin(ctx, &database.UserLogin{ID: liAccount, RemoteName: "Test Person"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := networkid.PortalKey{ID: liChat, Receiver: liAccount}
	portal, err := sess.br.GetPortalByKey(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := portal.CreateMatrixRoom(ctx, login, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureChat(liChat, liAccount, "dm"); err != nil {
		t.Fatal(err)
	}
	// bridgev2 keeps a message's sender as a Ghost.
	for _, user := range []networkid.UserID{liAccount, liOther} {
		if _, err := sess.br.GetGhostByID(ctx, user); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range []struct {
		id     networkid.MessageID
		sender networkid.UserID
		mxid   id.EventID
	}{{liMine, liAccount, "$fixture-mine"}, {liTheirs, liOther, "$fixture-theirs"}} {
		if err := sess.br.DB.Message.Insert(ctx, &database.Message{ID: m.id, MXID: m.mxid, Room: key, SenderID: m.sender, Timestamp: time.UnixMilli(1000)}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.InsertMessages([]store.Message{{Chat: liChat, ID: string(m.id), Ref: string(m.mxid), Sender: string(m.sender), FromMe: m.sender == liAccount, TS: 1000, Kind: "text", Text: "fixture"}}, false); err != nil {
			t.Fatal(err)
		}
	}
	return sess, conn, st
}

func stored(t *testing.T, st *store.Store, msgID string) store.Message {
	t.Helper()
	m, err := st.GetMessage(liChat, msgID, "")
	if err != nil || m == nil {
		t.Fatalf("message %s is not stored: %v", msgID, err)
	}
	return *m
}

// On LinkedIn the account owns no Chat. A reaction on its own message, and
// taking that reaction back, reach the Network; every other write in the
// Chat is refused before the bridge sees it.
func TestLinkedInReactsOnlyOnItsOwnMessages(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openLinkedIn(t)
	mine, theirs := stored(t, st, liMine), stored(t, st, liTheirs)

	if sess.IsOwnChat(liChat) || len(sess.OwnChats()) != 0 {
		t.Fatal("a LinkedIn Chat is never own")
	}
	if !sess.IsOwnMessage(ctx, liChat, mine) {
		t.Fatal("the account's own message is not its own")
	}
	if sess.IsOwnMessage(ctx, liChat, theirs) {
		t.Fatal("another person's message is the account's")
	}
	// The store's from_me does not decide: bridgev2's sender does.
	lying := theirs
	lying.FromMe, lying.Sender = true, liAccount
	if sess.IsOwnMessage(ctx, liChat, lying) {
		t.Fatal("a stored row that says from_me made another person's message the account's")
	}
	if sess.IsOwnMessage(ctx, liGroup, mine) {
		t.Fatal("the account's message counts in a Chat it is not in")
	}

	if _, err := sess.React(ctx, liChat, mine, "👍"); err != nil {
		t.Fatalf("react on the account's own message: %v", err)
	}
	if _, err := sess.Unreact(ctx, liChat, mine); err != nil {
		t.Fatalf("unreact on the account's own message: %v", err)
	}
	want := []string{"react " + liMine, "unreact " + liMine}
	if got := conn.seen(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("the Network saw %v, want %v", got, want)
	}

	before := len(conn.seen())
	if _, err := sess.React(ctx, liChat, theirs, "👍"); !core.IsNotSent(err) {
		t.Errorf("react on another person's message: want a sure refusal, got %v", err)
	}
	if _, err := sess.Send(ctx, liChat, core.Outgoing{Text: "fixture"}); !core.IsNotSent(err) {
		t.Errorf("send: want a sure refusal, got %v", err)
	}
	if _, err := sess.Send(ctx, liChat, core.Outgoing{Text: "fixture", ReplyTo: &mine}); !core.IsNotSent(err) {
		t.Errorf("reply to the account's own message: want a sure refusal, got %v", err)
	}
	if err := sess.MarkRead(ctx, liChat, &theirs, true); !core.IsNotSent(err) {
		t.Errorf("mark read: want a sure refusal, got %v", err)
	}
	if got := conn.seen(); len(got) != before {
		t.Errorf("refused writes reached the Network: %v", got[before:])
	}
}

// deliver holds the same rule without core: of the events it could hand
// bridgev2 in a LinkedIn Chat, only a reaction on the account's own message
// and the removal of the account's own reaction on it pass.
func TestLinkedInDeliverRefusesEverythingButAReactionOnTheAccountsMessage(t *testing.T) {
	ctx := context.Background()
	sess, conn, _ := openLinkedIn(t)
	login := sess.login()
	key := networkid.PortalKey{ID: liChat, Receiver: liAccount}
	room := roomIDFor(key)
	other := roomIDFor(networkid.PortalKey{ID: liGroup})
	react := func(room id.RoomID, target id.EventID) *event.Event {
		return &event.Event{Type: event.EventReaction, ID: sess.mx.newEventID(), RoomID: room, Sender: ownerMXID, Timestamp: time.Now().UnixMilli(),
			Content: event.Content{Parsed: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: target, Key: "👍"}}}}
	}
	redact := func(target id.EventID) *event.Event {
		return &event.Event{Type: event.EventRedaction, ID: sess.mx.newEventID(), RoomID: room, Sender: ownerMXID, Timestamp: time.Now().UnixMilli(),
			Redacts: target, Content: event.Content{Parsed: &event.RedactionEventContent{Redacts: target}}}
	}
	refused := map[string]*event.Event{
		"a reaction on another person's message": react(room, "$fixture-theirs"),
		"a reaction on an unknown message":       react(room, "$fixture-unknown"),
		"a reaction in another room":             react(other, "$fixture-mine"),
		"the removal of the account's message":   redact("$fixture-mine"),
		"an edit": {Type: event.EventMessage, ID: sess.mx.newEventID(), RoomID: room, Sender: ownerMXID,
			Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture",
				NewContent: &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture"}, RelatesTo: (&event.RelatesTo{}).SetReplace("$fixture-mine")}}},
		"a message": {Type: event.EventMessage, ID: sess.mx.newEventID(), RoomID: room, Sender: ownerMXID,
			Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture"}}},
	}
	for name, evt := range refused {
		if err := sess.deliver(ctx, login, evt); !core.IsNotSent(err) {
			t.Errorf("%s: want a sure refusal, got %v", name, err)
		}
	}
	if got := conn.seen(); len(got) != 0 {
		t.Fatalf("refused events reached the Network: %v", got)
	}
	own := react(room, "$fixture-mine")
	if err := sess.deliver(ctx, login, own); err != nil {
		t.Fatalf("a reaction on the account's own message: %v", err)
	}
	// Another person's reaction on the account's message is theirs to take back.
	if err := sess.br.DB.Reaction.Upsert(ctx, &database.Reaction{Room: key, MessageID: liMine, SenderID: liOther, EmojiID: "x", MXID: "$fixture-their-reaction", Timestamp: time.UnixMilli(2000)}); err != nil {
		t.Fatal(err)
	}
	if err := sess.deliver(ctx, login, redact("$fixture-their-reaction")); !core.IsNotSent(err) {
		t.Errorf("removing another person's reaction: want a sure refusal, got %v", err)
	}
	if err := sess.deliver(ctx, login, redact(own.ID)); err != nil {
		t.Fatalf("removing the account's own reaction: %v", err)
	}
	want := []string{"react " + liMine, "unreact " + liMine}
	if got := conn.seen(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("the Network saw %v, want %v", got, want)
	}
}

// With no adapter that opts in, the bridge's reaction rule lets nothing
// through: WhatsApp keeps its own-Chat gate alone. LinkedIn and X opt in.
func TestOwnMessageReactionsAreLinkedInsAndXsAlone(t *testing.T) {
	for _, ad := range []Adapter{WhatsApp{}, Instagram{}} {
		if reactsOnOwnMessages(ad) {
			t.Errorf("%s reacts outside its own Chat", ad.Name())
		}
	}
	for _, ad := range []Adapter{LinkedIn{}, X{}} {
		if !reactsOnOwnMessages(ad) {
			t.Errorf("%s does not react on its own messages", ad.Name())
		}
	}
	s := &Session{ad: WhatsApp{}}
	if s.IsOwnMessage(context.Background(), liChat, store.Message{ID: liMine, Sender: liAccount, FromMe: true}) {
		t.Error("WhatsApp says a message is its own outside its own Chat")
	}
}

// LinkedIn's connector settings: a person's name comes alone, a user ID is
// never a phone number, and the account's own ID is its login ID.
func TestLinkedInSettings(t *testing.T) {
	built, err := LinkedIn{}.Connector()
	if err != nil {
		t.Fatal(err)
	}
	conn := built.(*linkedin.LinkedInConnector)
	if name := conn.Config.FormatDisplayname(linkedin.DisplaynameParams{FirstName: "Test", LastName: "Person"}); name != "Test Person" {
		t.Errorf("a person's name: %q", name)
	}
	if h := (LinkedIn{}).Handle("5555550123"); h != core.NetworkIDHandle("5555550123") {
		t.Errorf("a digits-only profile ID is %+v", h)
	}
	if self := (LinkedIn{}).Self(&bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: liAccount}}); self != liAccount {
		t.Errorf("Self: %q", self)
	}
	if (LinkedIn{}).Self(nil) != "" {
		t.Error("Self of no login")
	}
}

// The connector reads every inbox page when its limit is 0. A sign-in reads
// and lists the 200 most recent conversations, the Owner's cap of 2026-11-23.
func TestLinkedInReadsTheTwoHundredMostRecentChats(t *testing.T) {
	built, err := LinkedIn{}.Connector()
	if err != nil {
		t.Fatal(err)
	}
	sync := built.(*linkedin.LinkedInConnector).Config.Sync
	if sync.UpdateLimit != 200 || sync.CreateLimit != 200 {
		t.Errorf("sync limits: %+v", sync)
	}
}
