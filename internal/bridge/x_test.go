package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"go.mau.fi/util/configupgrade"
	"go.mau.fi/util/l10n"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// X fixtures. The IDs are invented, and the 555 numbers are not real.
const (
	xAccount = "5550000001"
	xOther   = "5550000002"
	xThird   = "5550000003"
	xDM      = xAccount + "-" + xOther
	xGroup   = "g5550000099"
	// The passcodes and the cookie are values that cannot turn up in a file
	// by chance, so finding one anywhere means it was kept.
	xPasscode      = "PASSCODE-FIXTURE-7Q3Z"
	xWrongPasscode = "PASSCODE-WRONG-4K8M"
	xCookie        = "COOKIE-FIXTURE-9T2W"
	xMediaID       = "fixture-media-1"
)

var (
	xDMKey    = networkid.PortalKey{ID: xDM, Receiver: xAccount}
	xGroupKey = networkid.PortalKey{ID: xGroup}
)

// xConn is a fake X connector. It signs in as mautrix-twitter does, with a
// cookies step and then the passcode as an input step, and records every
// write that reaches it.
type xConn struct {
	mu     sync.Mutex
	br     *bridgev2.Bridge
	login  *bridgev2.UserLogin
	names  map[networkid.UserID]string
	writes []string
	older  bool
	// wrap, when set, gives a signed-in login a client of the test's own
	// around the fake X one.
	wrap func(*xClient) bridgev2.NetworkAPI
	// metaTypes are the connector's own stored types, none unless a test
	// sets them.
	metaTypes database.MetaTypes
}

func newXConn() *xConn {
	return &xConn{names: map[networkid.UserID]string{xOther: "Test Person", xThird: "Test Person Three", xAccount: "Test Account"}}
}

func (c *xConn) wrote(w string) {
	c.mu.Lock()
	c.writes = append(c.writes, w)
	c.mu.Unlock()
}

func (c *xConn) written() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.writes...)
}

func (c *xConn) Init(br *bridgev2.Bridge)         { c.br = br }
func (c *xConn) Start(context.Context) error      { return nil }
func (c *xConn) SetUseDirectMedia()               {}
func (c *xConn) GetBridgeInfoVersion() (int, int) { return 1, 1 }
func (c *xConn) GetName() bridgev2.BridgeName {
	return bridgev2.BridgeName{DisplayName: "X", NetworkID: "twitter", BeeperBridgeType: "twitter"}
}
func (c *xConn) GetDBMetaTypes() database.MetaTypes { return c.metaTypes }
func (c *xConn) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{}
}
func (c *xConn) GetConfig() (string, any, configupgrade.Upgrader) { return "", nil, nil }
func (c *xConn) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	c.mu.Lock()
	c.login = login
	c.mu.Unlock()
	login.Client = &xClient{conn: c}
	if c.wrap != nil {
		login.Client = c.wrap(login.Client.(*xClient))
	}
	return nil
}
func (c *xConn) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{{ID: twitter.LoginFlowIDCookies, Name: l10n.Unlocalized("Cookies")}}
}
func (c *xConn) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	return &xLogin{conn: c, user: user}, nil
}

func (c *xConn) Download(ctx context.Context, mediaID networkid.MediaID, params map[string]string) (mediaproxy.GetMediaResponse, error) {
	if string(mediaID) != xMediaID {
		return nil, os.ErrNotExist
	}
	return &mediaproxy.GetMediaResponseData{Reader: io.NopCloser(strings.NewReader("\x89PNG\r\n\x1a\nfixture")), ContentType: "image/png"}, nil
}

// xLogin is the sign-in: cookies, then the passcode. A wrong passcode asks
// again with how many tries are left, as the connector's own step does, and
// the value "LOCK" stands for X locking the passcode.
type xLogin struct {
	conn  *xConn
	user  *bridgev2.User
	tries int
}

func pinStep(instructions string) *bridgev2.LoginStep {
	return &bridgev2.LoginStep{
		Type: bridgev2.LoginStepTypeUserInput, StepID: twitter.LoginStepJuiceboxPIN, Instructions: l10n.Unlocalized(instructions),
		UserInputParams: &bridgev2.LoginUserInputParams{Fields: []bridgev2.LoginInputDataField{{
			Type: bridgev2.LoginInputFieldType2FACode, ID: "pin", Name: l10n.Unlocalized("Passcode"), Pattern: "^[0-9]{4}$", MinLength: 4, MaxLength: 4,
		}}},
	}
}

func (l *xLogin) Start(ctx context.Context) (*bridgev2.LoginStep, error) {
	return &bridgev2.LoginStep{
		Type: bridgev2.LoginStepTypeCookies, StepID: "fi.mau.twitter.login.cookies",
		CookiesParams: &bridgev2.LoginCookiesParams{URL: "https://x.com/i/flow/login", Fields: []bridgev2.LoginCookieField{{
			ID: "auth_token", Required: true, Sources: []bridgev2.LoginCookieFieldSource{{Type: bridgev2.LoginCookieTypeCookie, Name: "auth_token"}},
		}}},
	}, nil
}

func (l *xLogin) SubmitCookies(ctx context.Context, cookies map[string]string) (*bridgev2.LoginStep, error) {
	if cookies["auth_token"] == "" {
		return nil, twitter.ErrLoginBadCookies
	}
	return pinStep("Enter your passcode."), nil
}

func (l *xLogin) SubmitUserInput(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	switch input["pin"] {
	case "LOCK":
		return nil, twitter.ErrJuiceboxLocked
	case xPasscode:
		ul, err := l.user.NewLogin(ctx, &database.UserLogin{ID: xAccount, RemoteName: "Test Account"}, nil)
		if err != nil {
			return nil, err
		}
		return &bridgev2.LoginStep{
			Type: bridgev2.LoginStepTypeComplete, StepID: "fi.mau.twitter.login.complete",
			CompleteParams: &bridgev2.LoginCompleteParams{UserLoginID: ul.ID, UserLogin: ul},
		}, nil
	}
	l.tries++
	return pinStep("Incorrect passcode. 2 attempts remaining."), nil
}

func (l *xLogin) Cancel() {}

// xClient is one signed-in X account.
type xClient struct{ conn *xConn }

func (c *xClient) Connect(ctx context.Context)      {}
func (c *xClient) Disconnect()                      {}
func (c *xClient) IsLoggedIn() bool                 { return true }
func (c *xClient) LogoutRemote(ctx context.Context) {}
func (c *xClient) IsThisUser(ctx context.Context, user networkid.UserID) bool {
	return user == xAccount
}

func (c *xClient) member(user networkid.UserID) bridgev2.ChatMember {
	return bridgev2.ChatMember{EventSender: c.sender(user), Membership: event.MembershipJoin}
}

func (c *xClient) sender(user networkid.UserID) bridgev2.EventSender {
	return bridgev2.EventSender{IsFromMe: user == xAccount, Sender: user, SenderLogin: networkid.UserLoginID(user)}
}

func (c *xClient) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	if portal.ID == xDM {
		return &bridgev2.ChatInfo{Type: ptr.Ptr(database.RoomTypeDM), CanBackfill: true, Members: &bridgev2.ChatMemberList{
			IsFull: true, OtherUserID: xOther,
			MemberMap: bridgev2.ChatMemberMap{xAccount: c.member(xAccount), xOther: c.member(xOther)},
		}}, nil
	}
	return &bridgev2.ChatInfo{Name: ptr.Ptr("Test Group"), CanBackfill: true, Members: &bridgev2.ChatMemberList{
		IsFull:    true,
		MemberMap: bridgev2.ChatMemberMap{xAccount: c.member(xAccount), xOther: c.member(xOther), xThird: c.member(xThird)},
	}}, nil
}

func (c *xClient) GetUserInfo(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	c.conn.mu.Lock()
	name := c.conn.names[ghost.ID]
	c.conn.mu.Unlock()
	return &bridgev2.UserInfo{Name: ptr.Ptr(name)}, nil
}

func (c *xClient) GetCapabilities(ctx context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	all := map[string]event.CapabilitySupportLevel{"*/*": event.CapLevelFullySupported}
	return &event.RoomFeatures{
		Reply: event.CapLevelFullySupported, Reaction: event.CapLevelFullySupported, Delete: event.CapLevelFullySupported,
		Edit: event.CapLevelFullySupported, EditMaxCount: 10, EditMaxAge: nil, MaxTextLength: 10000,
		File: event.FileFeatureMap{event.MsgFile: {MimeTypes: all}, event.MsgImage: {MimeTypes: all}},
	}
}

func (c *xClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	c.conn.wrote("send " + string(msg.Portal.ID))
	return &bridgev2.MatrixMessageResponse{DB: &database.Message{ID: "sent-1", SenderID: xAccount, Timestamp: time.Now()}}, nil
}

func (c *xClient) PreHandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	return bridgev2.MatrixReactionPreResponse{SenderID: xAccount, EmojiID: networkid.EmojiID(msg.Content.RelatesTo.Key), Emoji: msg.Content.RelatesTo.Key}, nil
}

func (c *xClient) HandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (*database.Reaction, error) {
	c.conn.wrote("react " + string(msg.Portal.ID) + " " + string(msg.TargetMessage.ID))
	return &database.Reaction{}, nil
}

func (c *xClient) HandleMatrixReactionRemove(ctx context.Context, msg *bridgev2.MatrixReactionRemove) error {
	c.conn.wrote("unreact " + string(msg.Portal.ID) + " " + string(msg.TargetReaction.MessageID))
	return nil
}

func (c *xClient) HandleMatrixReadReceipt(ctx context.Context, msg *bridgev2.MatrixReadReceipt) error {
	c.conn.wrote("read " + string(msg.Portal.ID))
	return nil
}

func (c *xClient) HandleMatrixMessageRemove(ctx context.Context, msg *bridgev2.MatrixMessageRemove) error {
	c.conn.wrote("delete " + string(msg.Portal.ID))
	return nil
}

func (c *xClient) HandleMatrixEdit(ctx context.Context, msg *bridgev2.MatrixEdit) error {
	c.conn.wrote("edit " + string(msg.Portal.ID))
	return nil
}

// FetchMessages gives one older page of one message, the first time it is asked.
func (c *xClient) FetchMessages(ctx context.Context, p bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	if p.Forward {
		return &bridgev2.FetchMessagesResponse{HasMore: false, Forward: true}, nil
	}
	c.conn.mu.Lock()
	done := c.conn.older
	c.conn.older = true
	c.conn.mu.Unlock()
	if done {
		return &bridgev2.FetchMessagesResponse{HasMore: false, Forward: p.Forward}, nil
	}
	return &bridgev2.FetchMessagesResponse{
		Messages: []*bridgev2.BackfillMessage{{
			ConvertedMessage: textMessage("older fixture"), Sender: c.sender(xOther), ID: "x-older-1", Timestamp: time.Now().Add(-48 * time.Hour),
		}},
		HasMore: false,
	}, nil
}

func textMessage(text string) *bridgev2.ConvertedMessage {
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgText, Body: text},
	}}}
}

// xAdapter is the X Adapter with the fake connector in place of the real one.
type xAdapter struct {
	X
	conn *xConn
}

func (a xAdapter) Connector() (bridgev2.NetworkConnector, error) { return a.conn, nil }

// xNet keeps the Session it opened, so a test can reach past core.
type xNet struct {
	*Network
	mu   sync.Mutex
	sess *Session
}

func (n *xNet) Open(ctx context.Context, dir string, st *store.Store, sink core.Sink) (core.Session, error) {
	sess, err := n.Network.Open(ctx, dir, st, sink)
	if err == nil {
		n.mu.Lock()
		n.sess = sess.(*Session)
		n.mu.Unlock()
	}
	return sess, err
}

type xHarness struct {
	t *testing.T
	// network is the Network the harness signs in to: "x", or another name
	// a test's Adapter gives the same fake connector.
	network string
	dir     string
	conn    *xConn
	net     *xNet
	svc     *core.Service
	out     *bytes.Buffer
	logw    *bytes.Buffer
	debug   *bytes.Buffer
	calls   *bytes.Buffer
	// onEvent, when set, runs with each event the program sends, as it
	// sends it.
	hookMu  sync.Mutex
	onEvent func(protocol.Event)
}

// eventHook sets onEvent.
func (h *xHarness) eventHook(fn func(protocol.Event)) {
	h.hookMu.Lock()
	h.onEvent = fn
	h.hookMu.Unlock()
}

// Write is the program's event stream: each line goes to out, then to
// onEvent. The protocol writer sends one line at a time.
func (h *xHarness) Write(p []byte) (int, error) {
	n, err := h.out.Write(p)
	h.hookMu.Lock()
	hook := h.onEvent
	h.hookMu.Unlock()
	var ev protocol.Event
	if hook != nil && json.Unmarshal(p, &ev) == nil {
		hook(ev)
	}
	return n, err
}

func startX(t *testing.T) *xHarness {
	t.Helper()
	return startFake(t, "x", func(conn *xConn) Adapter { return xAdapter{conn: conn} })
}

// startFake starts the program with one Network on the fake X connector,
// under the Adapter adapter makes.
func startFake(t *testing.T, network string, adapter func(conn *xConn) Adapter) *xHarness {
	t.Helper()
	h := &xHarness{t: t, network: network, dir: filepath.Join(t.TempDir(), "data"), conn: newXConn(),
		out: &bytes.Buffer{}, logw: &bytes.Buffer{}, debug: &bytes.Buffer{}, calls: &bytes.Buffer{}}
	h.net = &xNet{Network: &Network{Adapter: adapter(h.conn), DebugLog: &lockedWriter{w: h.debug}, CallLog: &lockedWriter{w: h.calls}}}
	svc, err := core.New(h.dir, core.Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(h), &lockedWriter{w: h.logw}, h.net)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	return h
}

type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func (h *xHarness) call(method string, params any) (map[string]any, string) {
	h.t.Helper()
	raw, _ := json.Marshal(params)
	result, err := h.svc.Handle(context.Background(), method, raw)
	if err != nil {
		return nil, protocol.CodeOf(err)
	}
	b, _ := json.Marshal(result)
	out := map[string]any{}
	if err := json.Unmarshal(b, &out); err != nil {
		h.t.Fatalf("%s result is not an object: %s", method, b)
	}
	return out, ""
}

func (h *xHarness) ok(method string, params any) map[string]any {
	h.t.Helper()
	out, code := h.call(method, params)
	if code != "" {
		h.t.Fatalf("%s failed with %s", method, code)
	}
	return out
}

func stepOf(t *testing.T, res map[string]any) map[string]any {
	t.Helper()
	step, ok := res["step"].(map[string]any)
	if !ok {
		t.Fatalf("no step in %v", res)
	}
	return step
}

// signIn goes through the cookies step, one wrong passcode and the right one.
func (h *xHarness) signIn() {
	h.t.Helper()
	start := h.ok("login.start", map[string]any{"network": h.network, "flow": twitter.LoginFlowIDCookies})
	login := start["login"]
	if step := stepOf(h.t, start); step["type"] != core.StepCookies {
		h.t.Fatalf("first step %v", step)
	}
	pin := stepOf(h.t, h.ok("login.submit", map[string]any{"login": login, "fields": map[string]string{"auth_token": xCookie}}))
	if pin["type"] != core.StepInput || pin["step_id"] != twitter.LoginStepJuiceboxPIN {
		h.t.Fatalf("after the cookies: %v", pin)
	}
	again := stepOf(h.t, h.ok("login.submit", map[string]any{"login": login, "fields": map[string]string{"pin": xWrongPasscode}}))
	if again["type"] != core.StepInput || !strings.Contains(again["instructions"].(string), "2 attempts remaining") {
		h.t.Fatalf("a wrong passcode asks again with the tries left: %v", again)
	}
	done := stepOf(h.t, h.ok("login.submit", map[string]any{"login": login, "fields": map[string]string{"pin": xPasscode}}))
	if done["type"] != core.StepComplete || done["account"] != h.network+":"+xAccount {
		h.t.Fatalf("after the right passcode: %v", done)
	}
}

func (h *xHarness) session() *Session {
	h.net.mu.Lock()
	defer h.net.mu.Unlock()
	return h.net.sess
}

func (h *xHarness) remote(evt bridgev2.RemoteEvent) {
	h.t.Helper()
	h.conn.mu.Lock()
	login := h.conn.login
	h.conn.mu.Unlock()
	if login == nil {
		h.t.Fatal("not signed in")
	}
	if res := login.QueueRemoteEvent(evt); !res.Success && !res.Ignored {
		h.t.Fatalf("remote event %T was not handled: %+v", evt, res)
	}
}

func (h *xHarness) message(key networkid.PortalKey, id string, from networkid.UserID, conv *bridgev2.ConvertedMessage, at time.Time) {
	h.t.Helper()
	h.remote(&simplevent.Message[*bridgev2.ConvertedMessage]{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventMessage, PortalKey: key, CreatePortal: true,
			Sender: (&xClient{}).sender(from), Timestamp: at},
		ID: networkid.MessageID(id), Data: conv,
		ConvertMessageFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data *bridgev2.ConvertedMessage) (*bridgev2.ConvertedMessage, error) {
			return data, nil
		},
	})
}

const (
	xDMChat    = "x##" + xAccount + "##" + xDM
	xGroupChat = "x##" + xAccount + "##" + xGroup
	xAccountID = "x:" + xAccount
)

// xSignedInWithChats signs in and brings in a one-to-one Chat and a group,
// each with a message from someone else and one from the account.
func xSignedInWithChats(t *testing.T) *xHarness {
	t.Helper()
	h := startX(t)
	t.Cleanup(h.svc.Close)
	h.signIn()
	now := time.Now()
	h.message(xDMKey, "x-dm-1", xOther, textMessage("fixture from them"), now.Add(-3*time.Minute))
	h.message(xDMKey, "x-dm-2", xAccount, textMessage("fixture from me"), now.Add(-2*time.Minute))
	h.message(xGroupKey, "x-g-1", xThird, textMessage("fixture in the group"), now.Add(-time.Minute))
	h.message(xGroupKey, "x-g-2", xAccount, textMessage("fixture of mine in the group"), now.Add(-30*time.Second))
	return h
}

func (h *xHarness) page(chat string) []map[string]any {
	h.t.Helper()
	var out []map[string]any
	for _, m := range h.ok("messages.page", map[string]any{"chat": chat})["messages"].([]any) {
		out = append(out, m.(map[string]any))
	}
	return out
}

func find(msgs []map[string]any, id string) map[string]any {
	for _, m := range msgs {
		if m["id"] == id {
			return m
		}
	}
	return nil
}

// Chats list with the IDs Companion's chat-match.ts reads, history reads
// with the sender's name, and new messages arrive.
func TestXListsChatsAndReadsHistory(t *testing.T) {
	h := xSignedInWithChats(t)
	ids := map[string]bool{}
	for _, c := range h.ok("chats.list", map[string]any{"account": xAccountID})["chats"].([]any) {
		row := c.(map[string]any)
		ids[row["id"].(string)] = true
		if row["own_chat"] != false {
			t.Errorf("no X Chat is own: %v", row)
		}
	}
	if !ids[xDMChat] || !ids[xGroupChat] || len(ids) != 2 {
		t.Fatalf("chats: %v", ids)
	}
	dm := h.page(xDMChat)
	them, me := find(dm, "x-dm-1"), find(dm, "x-dm-2")
	if them == nil || me == nil || them["text"] != "fixture from them" || them["from_me"] != false || me["from_me"] != true {
		t.Fatalf("one-to-one page: %v", dm)
	}
	if them["sender_name"] != "Test Person" || them["sender"] != xOther {
		t.Errorf("sender of the message from them: %v", them)
	}
	if handle, _ := them["sender_handle"].(map[string]any); handle["kind"] != core.HandleNetworkID || handle["value"] != xOther {
		t.Errorf("an X user ID is the Network's own: %v", them["sender_handle"])
	}
	if g := find(h.page(xGroupChat), "x-g-1"); g == nil || g["sender_name"] != "Test Person Three" {
		t.Errorf("group page: %v", h.page(xGroupChat))
	}
	if accounts := h.ok("accounts", nil)["accounts"].([]any); len(accounts) != 1 || (accounts[0].(map[string]any)["own_chat"] != nil && accounts[0].(map[string]any)["own_chat"] != "") {
		t.Errorf("an X account names no own Chat: %v", accounts)
	}
}

// The sender's name is the one the connector's Ghost has now: a rename
// shows on messages already stored.
func TestXSenderNameFollowsTheGhost(t *testing.T) {
	h := xSignedInWithChats(t)
	ctx := context.Background()
	ghost, err := h.conn.br.GetGhostByID(ctx, xOther)
	if err != nil {
		t.Fatal(err)
	}
	ghost.UpdateInfo(ctx, &bridgev2.UserInfo{Name: ptr.Ptr("Test Person Renamed")})
	if m := find(h.page(xDMChat), "x-dm-1"); m == nil || m["sender_name"] != "Test Person Renamed" {
		t.Errorf("after the rename: %v", m)
	}
}

// Older pages come from the connector, and a file a message carries is fetched.
func TestXOlderPagesAndFiles(t *testing.T) {
	h := xSignedInWithChats(t)
	res := h.ok("messages.page", map[string]any{"chat": xDMChat, "older": true})
	if res["fetched_older"] != true {
		t.Fatalf("older page: %v", res)
	}
	if find(h.page(xDMChat), "x-older-1") == nil {
		t.Fatalf("the older message was not stored: %v", h.page(xDMChat))
	}
	if res["start"] != false {
		t.Errorf("X never says its history is complete, so start stays false: %v", res)
	}

	uri, err := h.session().mx.GenerateContentURI(context.Background(), networkid.MediaID(xMediaID))
	if err != nil {
		t.Fatal(err)
	}
	h.message(xDMKey, "x-dm-file", xOther, &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgImage, Body: "fixture.png", URL: uri,
			Info: &event.FileInfo{MimeType: "image/png", Size: 16}},
	}}}, time.Now())
	m := find(h.page(xDMChat), "x-dm-file")
	if m == nil || m["file"] == nil {
		t.Fatalf("file message: %v", m)
	}
	got := h.ok("file.get", map[string]any{"chat": xDMChat, "id": "x-dm-file", "part": m["part"]})
	body, err := os.ReadFile(got["path"].(string))
	if err != nil || !strings.HasSuffix(string(body), "fixture") {
		t.Errorf("fetched file: %v %q", err, body)
	}
}

// An event the program has no use for is skipped, and later ones still land.
func TestXSkipsUnknownEvents(t *testing.T) {
	h := xSignedInWithChats(t)
	login := h.conn.login
	login.QueueRemoteEvent(&simplevent.EventMeta{Type: bridgev2.RemoteEventUnknown, PortalKey: xDMKey, Sender: (&xClient{}).sender(xOther)})
	h.message(xDMKey, "x-dm-odd", xOther, &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type: event.Type{Type: "com.example.fixture.unknown", Class: event.MessageEventType}, Content: &event.MessageEventContent{Body: "odd"},
	}}}, time.Now())
	h.message(xDMKey, "x-dm-after", xOther, textMessage("fixture after"), time.Now())
	if find(h.page(xDMChat), "x-dm-after") == nil {
		t.Fatalf("a message after an unknown event was lost: %v", h.page(xDMChat))
	}
}

// On X the gate lets a send, a reply, a mark read and a reaction into any
// Chat X sent, and its reaction rules hold in it. An edit, a delete and any
// write in a Chat X never sent answer not_own_chat, store no key and reach
// nothing.
func TestXGate(t *testing.T) {
	h := xSignedInWithChats(t)
	refused := []struct {
		method string
		params map[string]any
	}{
		{"edit", map[string]any{"chat": xDMChat, "key": "k-edit", "message": "x-dm-2", "text": "fixture"}},
		{"delete", map[string]any{"chat": xDMChat, "key": "k-delete", "message": "x-dm-2"}},
		{"send", map[string]any{"chat": "x##" + xAccount + "##nobody", "key": "k-nobody", "text": "fixture"}},
		{"markRead", map[string]any{"chat": "x##" + xAccount + "##nobody", "key": "k-nobody-read"}},
	}
	for _, c := range refused {
		if _, code := h.call(c.method, c.params); code != protocol.CodeNotOwnChat {
			t.Errorf("%s %v: want %s, got %q", c.method, c.params, protocol.CodeNotOwnChat, code)
		}
		key := c.params["key"].(string)
		if st := h.ok("send.status", map[string]any{"account": xAccountID, "key": key}); st["status"] != core.StatusNeverStarted {
			t.Errorf("refused key %s was recorded: %v", key, st)
		}
	}
	if w := h.conn.written(); len(w) != 0 {
		t.Fatalf("refused writes reached the Network: %v", w)
	}
	for _, c := range []struct{ chat, msg, portal string }{{xDMChat, "x-dm-1", xDM}, {xGroupChat, "x-g-1", xGroup}} {
		before := len(h.conn.written())
		if st := h.ok("markRead", map[string]any{"chat": c.chat, "key": "read-" + c.msg, "up_to": c.msg}); st["status"] != core.StatusDone {
			t.Errorf("mark read in %s: %v", c.chat, st)
		}
		if st := h.ok("send", map[string]any{"chat": c.chat, "key": "reply-" + c.msg, "text": "fixture", "reply_to": c.msg}); st["status"] != core.StatusDone {
			t.Errorf("reply in %s: %v", c.chat, st)
		}
		if st := h.ok("react", map[string]any{"chat": c.chat, "key": "react-" + c.msg, "message": c.msg, "emoji": "👍"}); st["status"] != core.StatusDone {
			t.Errorf("reaction in %s: %v", c.chat, st)
		}
		want := []string{"read " + c.portal, "send " + c.portal, "react " + c.portal + " " + c.msg}
		if w := h.conn.written()[before:]; strings.Join(w, "|") != strings.Join(want, "|") {
			t.Errorf("what reached the Network: %v, want %v", w, want)
		}
	}
	before := len(h.conn.written())

	for _, c := range []struct{ chat, msg, portal string }{{xDMChat, "x-dm-2", xDM}, {xGroupChat, "x-g-2", xGroup}} {
		if st := h.ok("react", map[string]any{"chat": c.chat, "key": "r-" + c.msg, "message": c.msg, "emoji": "👍"}); st["status"] != core.StatusDone {
			t.Fatalf("reaction on the account's own message in %s: %v", c.chat, st)
		}
		if m := find(h.page(c.chat), c.msg); m == nil || len(m["reactions"].([]any)) != 1 {
			t.Errorf("the reaction is not stored: %v", m)
		}
		if st := h.ok("unreact", map[string]any{"chat": c.chat, "key": "u-" + c.msg, "message": c.msg}); st["status"] != core.StatusDone {
			t.Fatalf("taking back the reaction in %s: %v", c.chat, st)
		}
		if m := find(h.page(c.chat), c.msg); m == nil || m["reactions"] != nil {
			t.Errorf("the reaction is still stored: %v", m)
		}
	}
	want := []string{"react " + xDM + " x-dm-2", "unreact " + xDM + " x-dm-2", "react " + xGroup + " x-g-2", "unreact " + xGroup + " x-g-2"}
	if w := h.conn.written()[before:]; strings.Join(w, "|") != strings.Join(want, "|") {
		t.Errorf("what reached the Network: %v, want %v", w, want)
	}
}

// The bridge's own gate in deliver holds when core's is passed by: a
// reaction whose room is not the message's and a deletion of the account's
// own message stop there.
func TestXDeliverRefusesADeleteAndAStrayReaction(t *testing.T) {
	h := xSignedInWithChats(t)
	ctx := context.Background()
	sess := h.session()
	st := sess.st
	mine, _ := st.FirstPart(xDM, "x-dm-2")
	if mine == nil || mine.Ref == "" {
		t.Fatalf("stored message: %+v", mine)
	}
	login := sess.login()
	groupRoom := roomIDFor(xGroupKey)
	crossRoom := &event.Event{Type: event.EventReaction, ID: "$fixture-cross", RoomID: groupRoom, Sender: ownerMXID,
		Content: event.Content{Parsed: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: id.EventID(mine.Ref), Key: "👍"}}}}
	if err := sess.deliver(ctx, login, crossRoom); !core.IsNotSent(err) {
		t.Errorf("a reaction sent to another room than its message's: want a sure refusal, got %v", err)
	}
	deleteOwn := &event.Event{Type: event.EventRedaction, ID: "$fixture-delete", RoomID: roomIDFor(xDMKey), Sender: ownerMXID,
		Redacts: id.EventID(mine.Ref), Content: event.Content{Parsed: &event.RedactionEventContent{Redacts: id.EventID(mine.Ref)}}}
	if err := sess.deliver(ctx, login, deleteOwn); !core.IsNotSent(err) {
		t.Errorf("deleting the account's own message: want a sure refusal, got %v", err)
	}
	if w := h.conn.written(); len(w) != 0 {
		t.Fatalf("refused writes reached the Network: %v", w)
	}
	if _, err := sess.React(ctx, xDM, *mine, "👍"); err != nil {
		t.Fatalf("react on the account's own message: %v", err)
	}
}

// A wrong passcode asks again with the tries left, a locked one answers
// passcode_locked, and no passcode or cookie is kept in any file, event or
// log. bridge.db is the connector's own store and may hold the cookie, as
// the real connector's sign-in does; the fake keeps it nowhere.
func TestXPasscodeIsKeptNowhere(t *testing.T) {
	h := startX(t)
	h.signIn()

	start := h.ok("login.start", map[string]any{"network": "x", "flow": twitter.LoginFlowIDCookies})
	h.ok("login.submit", map[string]any{"login": start["login"], "fields": map[string]string{"auth_token": xCookie}})
	if _, code := h.call("login.submit", map[string]any{"login": start["login"], "fields": map[string]string{"pin": "LOCK"}}); code != protocol.CodePasscodeLocked {
		t.Errorf("a locked passcode: want %s, got %q", protocol.CodePasscodeLocked, code)
	}
	h.ok("events.since", map[string]any{"seq": 0})
	h.svc.Close()

	secrets := []string{xPasscode, xWrongPasscode, xCookie}
	streams := map[string]*bytes.Buffer{"stdout": h.out, "log": h.logw, "debug log": h.debug, "call log": h.calls}
	for name, buf := range streams {
		for _, s := range secrets {
			if bytes.Contains(buf.Bytes(), []byte(s)) {
				t.Errorf("%s holds %q", name, s)
			}
		}
	}
	files := 0
	err := filepath.Walk(h.dir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		files++
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, s := range secrets {
			if bytes.Contains(body, []byte(s)) {
				t.Errorf("%s holds %q", path, s)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if files == 0 {
		t.Fatal("the data folder holds no files to look in")
	}
}
