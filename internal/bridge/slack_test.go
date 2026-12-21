package bridge

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	slack "go.mau.fi/mautrix-slack/pkg/connector"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Invented Slack IDs, in the connector's shapes: the account and a Chat in
// Slack's upper case, a person in the connector's lower case.
const (
	slTeam    = "T0INVENTED"
	slAccount = slTeam + "-U0INVENTED"
	slSelf    = "t0invented-u0invented"
	slOther   = "t0invented-u0someone"
	slSelfDM  = slTeam + "-D0SELF"
	slOtherDM = slTeam + "-D0OTHER"
	slChannel = slTeam + "-C0INVENTED"
	slGroupDM = slTeam + "-G0INVENTED"
)

// The token flow is Slack's one sign-in, and its first step reaches the
// protocol whole: the page, the script that reads the token, and both
// fields with every source and pattern. Starting it makes no request.
func TestSlackSignInIsTheTokenCookiesStep(t *testing.T) {
	flows := Slack{}.Flows()
	if len(flows) != 1 || flows[0].ID != slack.LoginFlowIDAuthToken {
		t.Fatalf("flows %v, want the token flow alone", flows)
	}
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	sess, err := (&Network{Adapter: Slack{}}).Open(context.Background(), dir, st, &recSink{})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	step, err := sess.LoginStart(context.Background(), "token")
	if err != nil {
		t.Fatal(err)
	}
	defer sess.LoginCancel()
	if step.Type != core.StepCookies || step.Cookies == nil {
		t.Fatalf("first step %+v", step)
	}
	want := &core.Cookies{
		URL: "https://slack.com/signin",
		Fields: []core.CookieField{{
			ID: "auth_token", Required: true, Pattern: `^xoxc-.+$`,
			Sources: []core.CookieSource{
				{Type: core.SourceSpecial, Name: "fi.mau.slack.auth_token"},
				{Type: "request_body", Name: "token", RequestURLRegex: `^https://.+?\.slack\.com/api/(client|experiments|api|users|teams|conversations)\..+$`},
			},
		}, {
			ID: "cookie_token", Required: true, Pattern: `^xoxd-[a-zA-Z0-9/+=]+$`,
			Sources: []core.CookieSource{{Type: "cookie", Name: "d", CookieDomain: "slack.com"}},
		}},
		ExtractJS: slack.ExtractSlackTokenJS,
	}
	if step.Cookies.ExtractJS == "" {
		t.Error("the step lost its script")
	}
	if !reflect.DeepEqual(step.Cookies, want) {
		t.Errorf("the cookies step:\n got %+v\nwant %+v", step.Cookies, want)
	}
	if sess.Account() != "" || len(sess.OwnChats()) != 0 {
		t.Error("a sign-in that has not finished has no account and no own Chat")
	}
}

// The connector runs a full sync of every DM, group DM and channel, unmuted,
// brings in each thread's replies with history, and paces Slack's history
// calls. Its sign-in refusals get the wire's codes.
func TestSlackSettings(t *testing.T) {
	nc, err := Slack{}.Connector()
	if err != nil {
		t.Fatal(err)
	}
	cfg := nc.(slackConnector).Config
	if cfg.DMOnly || cfg.Backfill.ConversationCount < 1<<20 || cfg.MuteChannelsByDefault {
		t.Errorf("dm_only %v, conversation_count %d, mute %v", cfg.DMOnly, cfg.Backfill.ConversationCount, cfg.MuteChannelsByDefault)
	}
	if cfg.TeamNameTemplate != "{{ .Name }}" {
		t.Errorf("the team name template %q is not the bare name", cfg.TeamNameTemplate)
	}
	if _, ok := http.DefaultTransport.(*http.Transport); !ok {
		t.Errorf("the default transport is a %T", http.DefaultTransport)
	}
	if got := bridgeConfigFor(Slack{}).Backfill.Threads.MaxInitialMessages; got != slackThreadMessages {
		t.Errorf("thread replies per run: %d", got)
	}
	if got := bridgeConfigFor(WhatsApp{}).Backfill.Threads.MaxInitialMessages; got != 0 {
		t.Errorf("another Network's threads changed: %d", got)
	}
	if !(&Network{Adapter: Slack{}}).MarksMentions() || (&Network{Adapter: WhatsApp{}}).MarksMentions() || (&Network{Adapter: LinkedIn{}}).MarksMentions() {
		t.Error("only Slack marks mentions")
	}
	if (&Network{Adapter: Slack{}}).Writes() != (&Network{Adapter: NewInstagram()}).Writes() {
		t.Error("Slack writes to any Chat it sent, as Instagram does")
	}
	for _, c := range []struct {
		err  bridgev2.RespError
		want string
	}{
		{slack.ErrLoginInvalidAuth, protocol.CodeCookiesRejected},
		{slack.ErrLoginTokenRevoked, protocol.CodeCookiesRejected},
		{slack.ErrLoginRateLimited, protocol.CodeRateLimited},
		{slack.ErrLoginAccountInactive, protocol.CodeAccountSuspended},
		{slack.ErrLoginTeamDisabled, protocol.CodeAccountSuspended},
		{slack.ErrLoginMissingScope, protocol.CodeLoginFailed},
	} {
		if got := refusalCode(c.err); got != c.want {
			t.Errorf("%s: %q, want %q", c.err.ErrCode, got, c.want)
		}
	}
}

// Every way the connector says Slack ended the session reads as signed out
// by the Network: invalid_auth and not_authed, token_revoked and
// token_expired, the socket's invalid-auth event, and the cases that wait
// for a restart.
func TestSlackSignOutStatesReadAsSignedOut(t *testing.T) {
	for _, s := range []status.BridgeState{
		{StateEvent: status.StateBadCredentials, Error: "slack-invalid-auth"},
		{StateEvent: status.StateBadCredentials, Error: "slack-token-revoked"},
		{StateEvent: status.StateBadCredentials, Error: "slack-not-logged-in"},
		{StateEvent: status.StateBadCredentials, Error: "slack-account-inactive", UserAction: status.UserActionRestart},
		{StateEvent: status.StateBadCredentials, Error: "slack-user-removed-from-team", UserAction: status.UserActionRestart},
	} {
		state, code, ok := accountState(&s)
		if state != core.StateSignedOutByNetwork || code != core.StateCodeSignedOutByNetwork || !ok {
			t.Errorf("%s: %q %q %v", s.Error, state, code, ok)
		}
	}
}

// slFixture is the Slack Adapter over a connector that records every write
// and sends nothing anywhere.
type slFixture struct {
	Slack
	conn *liConnector
}

func (a slFixture) Connector() (bridgev2.NetworkConnector, error) { return a.conn, nil }

// openSlack opens a signed-in Slack-shaped account with its DM with itself,
// a DM with someone else, a channel and the workspace's space.
func openSlack(t *testing.T) (*Session, *liConnector, *store.Store) {
	t.Helper()
	return openSlackWith(t, &recSink{})
}

// openSlackWith is openSlack with the sink given.
func openSlackWith(t *testing.T, sink core.Sink) (*Session, *liConnector, *store.Store) {
	t.Helper()
	return openSlackIn(t, t.TempDir(), sink)
}

// openSlackIn is openSlackWith in the account folder dir.
func openSlackIn(t *testing.T, dir string, sink core.Sink) (*Session, *liConnector, *store.Store) {
	t.Helper()
	ctx := context.Background()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	hc := &hangConnector{entered: make(chan struct{}), release: make(chan struct{})}
	close(hc.release)
	conn := &liConnector{hangConnector: hc}
	opened, err := (&Network{Adapter: slFixture{conn: conn}}).Open(ctx, dir, st, sink)
	if err != nil {
		t.Fatal(err)
	}
	sess := opened.(*Session)
	t.Cleanup(sess.Close)
	user, err := sess.br.GetUserByMXID(ctx, ownerMXID)
	if err != nil {
		t.Fatal(err)
	}
	login, err := user.NewLogin(ctx, &database.UserLogin{ID: slAccount, RemoteName: "Invented Person"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows := []struct {
		key   networkid.PortalKey
		typ   database.RoomType
		other networkid.UserID
		name  string
	}{
		{networkid.PortalKey{ID: slSelfDM, Receiver: slAccount}, database.RoomTypeDM, slSelf, ""},
		{networkid.PortalKey{ID: slOtherDM, Receiver: slAccount}, database.RoomTypeDM, slOther, ""},
		{networkid.PortalKey{ID: slChannel}, database.RoomTypeDefault, "", "invented-channel"},
		{networkid.PortalKey{ID: slTeam}, database.RoomTypeSpace, "", "Invented Workspace"},
	}
	for _, r := range rows {
		portal, err := sess.br.GetPortalByKey(ctx, r.key)
		if err != nil {
			t.Fatal(err)
		}
		portal.RoomType, portal.OtherUserID, portal.Name = r.typ, r.other, r.name
		if r.typ == database.RoomTypeSpace {
			if err := portal.Save(ctx); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := portal.CreateMatrixRoom(ctx, login, nil); err != nil {
			t.Fatal(err)
		}
	}
	return sess, conn, st
}

// The own Chat is still the account's DM with itself. A message reaches the
// Network in every Chat Slack sent, the DM with yourself, a DM with someone
// else and a channel, and is refused before the bridge sees it in a Chat
// Slack never sent (the group DM here) and in the workspace's space.
func TestSlackWritesInEveryChatItSent(t *testing.T) {
	ctx := context.Background()
	sess, conn, _ := openSlack(t)
	login := sess.login()
	if got := (Slack{}).OwnChats(login); len(got) != 1 || got[0] != slSelfDM {
		t.Fatalf("own Chats %v", got)
	}
	if !sess.IsOwnChat(slSelfDM) || sess.IsOwnChat(slOtherDM) || sess.IsOwnChat(slChannel) || sess.IsOwnChat(slTeam) || sess.IsOwnChat("") {
		t.Error("only the DM with yourself is the own Chat")
	}
	// The same DM ID under another account is not this account's own.
	if (Slack{}).IsOwnChat(&bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: slTeam + "-U0ELSE"}, Bridge: sess.br}, slSelfDM) {
		t.Error("another account owns no Chat of this one")
	}
	// It makes group DMs and starts no one-to-one Chat.
	if _, err := sess.CreateChat(ctx, []string{"t0fixture-u0other"}, ""); !core.IsNotSent(err) {
		t.Errorf("a one-to-one Chat: want a sure refusal, got %v", err)
	}
	msg := func(room id.RoomID) *event.Event {
		return &event.Event{Type: event.EventMessage, ID: sess.mx.newEventID(), RoomID: room, Sender: ownerMXID, Timestamp: time.Now().UnixMilli(),
			Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: "invented"}}}
	}
	for _, key := range []networkid.PortalKey{{ID: slGroupDM, Receiver: slAccount}, {ID: slTeam}} {
		if err := sess.deliver(ctx, login, msg(roomIDFor(key))); !core.IsNotSent(err) {
			t.Errorf("a message in %s: want a sure refusal, got %v", key.ID, err)
		}
	}
	if got := conn.seen(); len(got) != 0 {
		t.Fatalf("refused events reached the Network: %v", got)
	}
	for _, key := range []networkid.PortalKey{{ID: slSelfDM, Receiver: slAccount}, {ID: slOtherDM, Receiver: slAccount}, {ID: slChannel}} {
		if err := sess.deliver(ctx, login, msg(roomIDFor(key))); err != nil {
			t.Errorf("a message in %s: %v", key.ID, err)
		}
	}
	if got := conn.seen(); strings.Join(got, "|") != "send|send|send" {
		t.Fatalf("the Network saw %v", got)
	}
}

// The account's profile names its workspace, from the space's portal, and
// the space itself is no Chat. The channel is marked one and the DMs not.
func TestSlackTeamNameAndChannels(t *testing.T) {
	sess, _, st := openSlack(t)
	if got := sess.Profile(context.Background()).TeamName; got != "Invented Workspace" {
		t.Errorf("team name %q", got)
	}
	if c, _ := st.GetChat(slTeam); c != nil {
		t.Errorf("the workspace's space is a Chat: %+v", c)
	}
	for chat, want := range map[string]bool{slChannel: true, slSelfDM: false, slOtherDM: false} {
		c, _ := st.GetChat(chat)
		if c == nil || c.Channel != want {
			t.Errorf("%s: %+v, want channel %v", chat, c, want)
		}
	}
	if (Slack{}).TeamName(context.Background(), nil) != "" {
		t.Error("no account has no team name")
	}
}

// bridgeInfo is the bridge info state bridgev2 gives a new room, with its
// room type.
func bridgeInfo(roomType database.RoomType) *event.Event {
	return &event.Event{Type: event.StateBridge, Content: event.Content{Parsed: &event.BridgeEventContent{BeeperRoomTypeV2: string(roomType)}}}
}

// The stand-in on a Network with channels marks a room bridgev2 types as
// neither one-to-one, group DM nor space a channel, makes no Chat of a
// space, and follows a later change of type. On any other Network nothing
// is marked.
func TestStandInMarksChannels(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	m.channels = true
	create := func(chat string, direct bool, typ database.RoomType, space bool) {
		t.Helper()
		req := &mautrix.ReqCreateRoom{IsDirect: direct, BeeperLocalRoomID: roomIDFor(networkid.PortalKey{ID: networkid.PortalID(chat)}),
			InitialState: []*event.Event{bridgeInfo(typ)}, CreationContent: map[string]any{}}
		if space {
			req.CreationContent["type"] = event.RoomTypeSpace
		}
		if _, err := m.BotIntent().CreateRoom(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	create(slChannel, false, database.RoomTypeDefault, false)
	create(slGroupDM, false, database.RoomTypeGroupDM, false)
	create(slOtherDM, true, database.RoomTypeDM, false)
	create(slTeam, false, database.RoomTypeSpace, true)
	for chat, want := range map[string][2]string{slChannel: {"group", "true"}, slGroupDM: {"group", "false"}, slOtherDM: {"dm", "false"}} {
		c, _ := m.st.GetChat(chat)
		if c == nil || c.Kind != want[0] || (c.Channel != (want[1] == "true")) {
			t.Errorf("%s: %+v, want kind %s channel %s", chat, c, want[0], want[1])
		}
	}
	if c, _ := m.st.GetChat(slTeam); c != nil {
		t.Errorf("a space made a Chat: %+v", c)
	}
	// Removing the space's room says nothing, since it was no Chat.
	if err := m.BotIntent().DeleteRoom(ctx, roomIDFor(networkid.PortalKey{ID: slTeam}), false); err != nil || sink.count("chat gone") != 0 {
		t.Errorf("removing the space: %v %v", err, sink.events)
	}
	// A channel turned into a group DM, as bridgev2 tells of it.
	sink.reset()
	room := roomIDFor(networkid.PortalKey{ID: slChannel})
	if _, err := m.BotIntent().SendState(ctx, room, event.StateBridge, "", &event.Content{Parsed: &event.BridgeEventContent{BeeperRoomTypeV2: string(database.RoomTypeGroupDM)}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if c, _ := m.st.GetChat(slChannel); c.Channel || sink.count("chat kind") != 1 {
		t.Errorf("after the type change: %+v %v", c, sink.events)
	}
	// The same info again changes nothing.
	m.BotIntent().SendState(ctx, room, event.StateBridge, "", &event.Content{Parsed: &event.BridgeEventContent{BeeperRoomTypeV2: string(database.RoomTypeGroupDM)}}, time.Now())
	if sink.count("chat kind") != 1 {
		t.Errorf("an unchanged type was announced: %v", sink.events)
	}

	// On a Network without channels, a room typed as a channel is a plain
	// group and a space is a Chat, as before.
	plain, _ := newStandIn(t)
	create = func(chat string, direct bool, typ database.RoomType, space bool) {
		t.Helper()
		req := &mautrix.ReqCreateRoom{IsDirect: direct, BeeperLocalRoomID: roomIDFor(networkid.PortalKey{ID: networkid.PortalID(chat)}),
			InitialState: []*event.Event{bridgeInfo(typ)}, CreationContent: map[string]any{}}
		if space {
			req.CreationContent["type"] = event.RoomTypeSpace
		}
		if _, err := plain.BotIntent().CreateRoom(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	create("fixture-group@g.us", false, database.RoomTypeDefault, false)
	create("fixture-community@g.us", false, database.RoomTypeSpace, true)
	if c, _ := plain.st.GetChat("fixture-group@g.us"); c == nil || c.Channel {
		t.Errorf("a group elsewhere: %+v", c)
	}
	if c, _ := plain.st.GetChat("fixture-community@g.us"); c == nil {
		t.Error("a space elsewhere is still a Chat")
	}
}

// A message from someone else mentions the account when it names the
// account's user, as the Owner or as the account's own ghost, or the whole
// room. The account's own message never does, nor one naming someone else,
// and on a Network that doesn't mark mentions nothing does.
func TestStandInMarksMentions(t *testing.T) {
	ctx := context.Background()
	for _, marks := range []bool{true, false} {
		m, _ := newStandIn(t)
		m.mentions = marks
		key := networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount}
		room := m.GenerateDeterministicRoomID(key)
		if _, err := m.BotIntent().CreateRoom(ctx, &mautrix.ReqCreateRoom{BeeperLocalRoomID: room}); err != nil {
			t.Fatal(err)
		}
		ghost := m.GhostIntent(fixtureOther)
		cases := []struct {
			id       string
			sender   id.UserID
			mentions *event.Mentions
			want     bool
		}{
			{"room", ghost.GetMXID(), &event.Mentions{Room: true}, true},
			{"owner", ghost.GetMXID(), &event.Mentions{UserIDs: []id.UserID{ownerMXID}}, true},
			{"own-ghost", ghost.GetMXID(), &event.Mentions{UserIDs: []id.UserID{m.FormatGhostMXID(fixtureAccount)}}, true},
			{"someone-else", ghost.GetMXID(), &event.Mentions{UserIDs: []id.UserID{m.FormatGhostMXID("15555550199")}}, false},
			{"none", ghost.GetMXID(), &event.Mentions{}, false},
			{"nil", ghost.GetMXID(), nil, false},
			{"from-me", ownerMXID, &event.Mentions{Room: true, UserIDs: []id.UserID{ownerMXID}}, false},
		}
		for i, c := range cases {
			evt, extra := textEvent(m, c.sender, c.id, "invented", int64(1000+i))
			evt.Content.Parsed.(*event.MessageEventContent).Mentions = c.mentions
			if _, err := m.GhostIntent(extra.MessageMeta.SenderID).SendMessage(ctx, room, evt.Type, &evt.Content, extra); err != nil {
				t.Fatal(err)
			}
			msg, _ := m.st.GetMessage(fixtureChat, c.id, "")
			if msg == nil || msg.MentionsMe != (c.want && marks) {
				t.Errorf("marks %v, %s: %+v", marks, c.id, msg)
			}
		}
	}
}

// fakeTrip records when each request reached it.
type fakeTrip struct {
	mu  sync.Mutex
	got []string
	at  []time.Time
}

func (f *fakeTrip) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	f.got = append(f.got, req.URL.Host+req.URL.Path)
	f.at = append(f.at, time.Now())
	f.mu.Unlock()
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
}

// The pacer spaces the starts of Slack's history calls and lets every other
// request through at once. Another account's pacer keeps its own pace. A
// request whose context ends while it waits gives up and leaves the pace as
// it was. Nothing here leaves the process.
func TestSlackPacerSpacesHistoryCalls(t *testing.T) {
	old := slackHistoryGap
	slackHistoryGap = 40 * time.Millisecond
	t.Cleanup(func() { slackHistoryGap = old })
	trip := &fakeTrip{}
	pacer := func() *slackPacer {
		p := newSlackPacer()
		p.next = trip
		return p
	}
	p := pacer()
	do := func(p *slackPacer, ctx context.Context, url string) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = p.RoundTrip(req)
		return err
	}
	ctx := context.Background()
	history := "https://slack.com/api/conversations.history"
	start := time.Now()
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() { defer wg.Done(); do(p, ctx, history) }()
	}
	wg.Wait()
	if took := time.Since(start); took < 2*slackHistoryGap {
		t.Errorf("three history calls took %v, want at least %v", took, 2*slackHistoryGap)
	}
	trip.mu.Lock()
	at := append([]time.Time(nil), trip.at...)
	trip.mu.Unlock()
	for i := 1; i < len(at); i++ {
		if gap := at[i].Sub(at[i-1]); gap < slackHistoryGap-5*time.Millisecond {
			t.Errorf("calls %d and %d were %v apart", i-1, i, gap)
		}
	}
	// Other calls and other sites pass at once, even right after a history
	// call.
	do(p, ctx, "https://t0invented.slack.com/api/conversations.replies")
	quick := time.Now()
	for _, url := range []string{
		"https://slack.com/api/client.userBoot",
		"https://edgeapi.slack.com/cache/T0INVENTED/users/info",
		"https://example.invalid/api/conversations.history",
		"https://slack.com.example.invalid/api/conversations.history",
	} {
		if err := do(p, ctx, url); err != nil {
			t.Fatal(err)
		}
	}
	if took := time.Since(quick); took > slackHistoryGap/2 {
		t.Errorf("unpaced calls waited %v", took)
	}
	// Another account calls the same host on its own pace.
	other := time.Now()
	do(pacer(), ctx, history)
	if took := time.Since(other); took > slackHistoryGap/2 {
		t.Errorf("another account waited %v", took)
	}
	// A cancelled request gives up while it waits, and the call after it
	// starts one gap after the last real start, not two.
	time.Sleep(slackHistoryGap)
	do(p, ctx, history)
	last := time.Now()
	cancelled, cancel := context.WithTimeout(ctx, slackHistoryGap/4)
	defer cancel()
	if err := do(p, cancelled, history); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a cancelled wait: %v", err)
	}
	do(p, ctx, history)
	if took := time.Since(last); took > slackHistoryGap+slackHistoryGap/2 {
		t.Errorf("the call after a cancelled one started %v after the last, want about %v", took, slackHistoryGap)
	}
}

// A request body is closed when the pacer gives up on it.
func TestSlackPacerClosesTheBodyItDrops(t *testing.T) {
	p := newSlackPacer()
	p.next = &fakeTrip{}
	p.last = time.Now().Add(time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	body := &closeBody{}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://slack.com/api/conversations.history", body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.RoundTrip(req); !errors.Is(err, context.Canceled) || !body.closed {
		t.Errorf("err %v, closed %v", err, body.closed)
	}
}

type closeBody struct{ closed bool }

func (b *closeBody) Read([]byte) (int, error) { return 0, io.EOF }
func (b *closeBody) Close() error             { b.closed = true; return nil }
