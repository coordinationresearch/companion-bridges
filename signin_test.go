package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.mau.fi/util/configupgrade"
	"go.mau.fi/util/l10n"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	linkedin "go.mau.fi/mautrix-linkedin/pkg/connector"
	"go.mau.fi/mautrix-meta/pkg/messagix/loginerrors"
	twitter "go.mau.fi/mautrix-twitter/pkg/connector"

	"github.com/coordinationresearch/companion-bridges/internal/bridge"
	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/safe"
)

// The tests in this file run the real Service, Session and bridgev2 over a
// fake connector whose sign-in asks for cookies and then for a passcode, as
// X's does.

const fixtureAccount = "fixture-account-555"

// fixtureCookies uses every source type and every option bridgev2 has, so a
// test sees each one reach the wire.
var fixtureCookies = &bridgev2.LoginCookiesParams{
	URL:               "https://example.invalid/login",
	UserAgent:         "Mozilla/5.0 (Macintosh) FixtureBrowser/1.0",
	ExtractJS:         `Promise.resolve({"fixture.special": navigator.userAgent})`,
	WaitForURLPattern: `^https://example\.invalid/home.*$`,
	Hidden:            true,
	JSRequired:        true,
	Fields: []bridgev2.LoginCookieField{
		{ID: "fixture.cookie", Required: true, Pattern: `^[a-z0-9]+$`, Sources: []bridgev2.LoginCookieFieldSource{
			{Type: bridgev2.LoginCookieTypeCookie, Name: "session_cookie", CookieDomain: "example.invalid"},
			{Type: bridgev2.LoginCookieTypeLocalStorage, Name: "session_key"},
		}},
		{ID: "fixture.header", Required: true, Sources: []bridgev2.LoginCookieFieldSource{
			{Type: bridgev2.LoginCookieTypeRequestHeader, Name: "X-Fixture-Header", RequestURLRegex: `^https://example\.invalid/api/`},
		}},
		{ID: "fixture.body", Sources: []bridgev2.LoginCookieFieldSource{
			{Type: bridgev2.LoginCookieTypeRequestBody, Name: "fixture_token", RequestURLRegex: `^https://example\.invalid/graphql`},
		}},
		{ID: "fixture.special", Sources: []bridgev2.LoginCookieFieldSource{
			{Type: bridgev2.LoginCookieTypeSpecial, Name: "fixture.special"},
		}},
	},
}

var fixturePasscode = bridgev2.LoginInputDataField{
	Type:        bridgev2.LoginInputFieldType2FACode,
	ID:          "pin",
	Name:        l10n.Unlocalized("Passcode"),
	Description: l10n.Unlocalized("Four digits. Too many wrong tries lock the fixture."),
	Placeholder: l10n.Unlocalized("0000"),
	// The program drops a default, so TestInputStepRoundTrips sees none.
	DefaultValue:   "fixture-default-555",
	Pattern:        `^\d{4}$`,
	MinLength:      4,
	MaxLength:      4,
	AutofillDomain: "example.invalid",
}

// signinConnector is a Network whose one sign-in flow asks for cookies and
// then for a passcode.
type signinConnector struct {
	br *bridgev2.Bridge
	// reject makes the passcode fail with an error that repeats every value
	// submitted, as a careless connector's could.
	reject bool
	// refuse, when set, is the error the passcode fails with.
	refuse error

	mu       sync.Mutex
	cookies  map[string]string
	passcode map[string]string
}

func (c *signinConnector) Init(br *bridgev2.Bridge)    { c.br = br }
func (c *signinConnector) Start(context.Context) error { return nil }
func (c *signinConnector) GetName() bridgev2.BridgeName {
	return bridgev2.BridgeName{DisplayName: "Fixture", NetworkID: "fixture", BeeperBridgeType: "fixture"}
}
func (c *signinConnector) GetDBMetaTypes() database.MetaTypes { return database.MetaTypes{} }
func (c *signinConnector) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{}
}
func (c *signinConnector) GetConfig() (string, any, configupgrade.Upgrader) { return "", nil, nil }
func (c *signinConnector) GetBridgeInfoVersion() (info, capabilities int)   { return 1, 1 }
func (c *signinConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	login.Client = signinClient{}
	return nil
}
func (c *signinConnector) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{{ID: "cookies", Name: l10n.Unlocalized("Fixture site")}}
}
func (c *signinConnector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	if flowID != "cookies" {
		return nil, bridgev2.ErrInvalidLoginFlowID
	}
	return &signinProcess{conn: c, user: user}, nil
}

type signinProcess struct {
	conn *signinConnector
	user *bridgev2.User
}

func (p *signinProcess) Cancel() {}
func (p *signinProcess) Start(context.Context) (*bridgev2.LoginStep, error) {
	return &bridgev2.LoginStep{Type: bridgev2.LoginStepTypeCookies, StepID: "fixture.cookies", Instructions: l10n.Unlocalized("Sign in on the fixture's page."), CookiesParams: fixtureCookies}, nil
}

func (p *signinProcess) SubmitCookies(ctx context.Context, cookies map[string]string) (*bridgev2.LoginStep, error) {
	p.conn.mu.Lock()
	p.conn.cookies = cookies
	p.conn.mu.Unlock()
	// A connector may log what it was given. The program must drop it.
	p.user.Log.Error().Interface("cookies", cookies).Msg("fixture got cookies")
	return &bridgev2.LoginStep{
		Type: bridgev2.LoginStepTypeUserInput, StepID: "fixture.passcode", Instructions: l10n.Unlocalized("Enter the passcode."),
		UserInputParams: &bridgev2.LoginUserInputParams{Fields: []bridgev2.LoginInputDataField{fixturePasscode}},
	}, nil
}

func (p *signinProcess) SubmitUserInput(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	p.conn.mu.Lock()
	p.conn.passcode = input
	cookies := p.conn.cookies
	p.conn.mu.Unlock()
	p.user.Log.Error().Interface("input", input).Msg("fixture got a passcode")
	if p.conn.refuse != nil {
		return nil, p.conn.refuse
	}
	if p.conn.reject {
		return nil, fmt.Errorf("wrong passcode %q for cookies %v", input["pin"], cookies)
	}
	login, err := p.user.NewLogin(ctx, &database.UserLogin{ID: fixtureAccount, RemoteName: "fixture"}, &bridgev2.NewLoginParams{
		LoadUserLogin: func(ctx context.Context, login *bridgev2.UserLogin) error {
			login.Client = signinClient{}
			return nil
		},
	})
	if err != nil {
		return nil, err
	}
	return &bridgev2.LoginStep{
		Type: bridgev2.LoginStepTypeComplete, StepID: "fixture.complete",
		CompleteParams: &bridgev2.LoginCompleteParams{UserLoginID: login.ID, UserLogin: login},
	}, nil
}

type signinClient struct{}

func (signinClient) Connect(context.Context)          {}
func (signinClient) Disconnect()                      {}
func (signinClient) IsLoggedIn() bool                 { return true }
func (signinClient) LogoutRemote(ctx context.Context) {}
func (signinClient) IsThisUser(ctx context.Context, user networkid.UserID) bool {
	return user == fixtureAccount
}
func (signinClient) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	return nil, errors.New("the fixture has no Chats")
}
func (signinClient) GetUserInfo(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	return nil, errors.New("the fixture has no people")
}
func (signinClient) GetCapabilities(ctx context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	return &event.RoomFeatures{}
}
func (signinClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	return nil, errors.New("the fixture sends nothing")
}

// signinAdapter runs the real Session over signinConnector.
type signinAdapter struct{ conn *signinConnector }

func (signinAdapter) Name() string { return "fixture" }
func (a signinAdapter) Flows() []core.Flow {
	return []core.Flow{{ID: "cookies", Name: "Fixture site"}}
}
func (a signinAdapter) Connector() (bridgev2.NetworkConnector, error)   { return a.conn, nil }
func (signinAdapter) OwnChats(*bridgev2.UserLogin) []networkid.PortalID { return nil }
func (signinAdapter) IsOwnChat(*bridgev2.UserLogin, networkid.PortalID) bool {
	return false
}
func (signinAdapter) Self(*bridgev2.UserLogin) networkid.UserID { return fixtureAccount }
func (signinAdapter) Handle(user networkid.UserID) core.Handle {
	return core.NetworkIDHandle(string(user))
}
func (signinAdapter) HistoryComplete(context.Context, *bridgev2.UserLogin, networkid.PortalID) bool {
	return false
}
func (signinAdapter) CodeLifetime(int) time.Duration               { return 0 }
func (signinAdapter) Watch(*bridgev2.UserLogin, func(percent int)) {}

// signinRun is one Service over the fixture, with every place a value could
// land kept for the test to read.
type signinRun struct {
	t    *testing.T
	dir  string
	conn *signinConnector
	svc  *core.Service
	// wire is every line sent on stdout: answers and events.
	wire *bytes.Buffer
	// logs is what the Service and the bridge write as the program's own
	// stderr lines.
	logs *bytes.Buffer
}

func newSigninRun(t *testing.T, conn *signinConnector) *signinRun {
	t.Helper()
	return newSigninRunOn(t, conn, signinAdapter{conn: conn})
}

// newSigninRunOn is newSigninRun with the Adapter given.
func newSigninRunOn(t *testing.T, conn *signinConnector, ad bridge.Adapter) *signinRun {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	r := &signinRun{t: t, dir: dir, conn: conn, wire: &bytes.Buffer{}, logs: &bytes.Buffer{}}
	out := protocol.NewWriter(&lockedWriter{w: r.wire})
	logs := &lockedWriter{w: r.logs}
	network := &bridge.Network{Adapter: ad, CallLog: logs}
	svc, err := core.New(dir, core.Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, out, logs, network)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.svc = svc
	t.Cleanup(func() { closeService(svc) })
	return r
}

// call sends one request the way the request loop does, and puts its answer
// on the wire.
func (r *signinRun) call(method string, params any) (map[string]any, string) {
	r.t.Helper()
	raw, _ := json.Marshal(params)
	result, err := r.svc.Handle(context.Background(), method, raw)
	resp := protocol.Response{ID: json.RawMessage(`1`), OK: err == nil, Result: result, Code: protocol.CodeOf(err)}
	if err == nil {
		resp.Code = ""
	}
	line, _ := json.Marshal(resp)
	r.wire.Write(append(line, '\n'))
	if err != nil {
		return nil, protocol.CodeOf(err)
	}
	out := map[string]any{}
	b, _ := json.Marshal(result)
	if err := json.Unmarshal(b, &out); err != nil {
		r.t.Fatalf("%s result is not an object: %s", method, b)
	}
	return out, ""
}

func (r *signinRun) ok(method string, params any) map[string]any {
	r.t.Helper()
	out, code := r.call(method, params)
	if code != "" {
		r.t.Fatalf("%s failed with %s", method, code)
	}
	return out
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

// asJSON turns v into the plain shape it has on the wire.
func asJSON(t *testing.T, v any) any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// Every field of a cookies step, and every source of each field, reaches
// Companion, with the URL, the user agent, the script and the URL pattern.
func TestCookiesStepReachesTheWireInFull(t *testing.T) {
	r := newSigninRun(t, &signinConnector{})
	started := r.ok("login.start", map[string]any{"network": "fixture", "flow": "cookies"})
	step := started["step"].(map[string]any)
	if step["type"] != core.StepCookies || step["step_id"] != "fixture.cookies" || step["instructions"] != "Sign in on the fixture's page." {
		t.Fatalf("first step: %v", step)
	}
	want := map[string]any{
		"url":                  "https://example.invalid/login",
		"user_agent":           "Mozilla/5.0 (Macintosh) FixtureBrowser/1.0",
		"extract_js":           `Promise.resolve({"fixture.special": navigator.userAgent})`,
		"wait_for_url_pattern": `^https://example\.invalid/home.*$`,
		"hidden":               true,
		"js_required":          true,
		"fields": []any{
			map[string]any{"id": "fixture.cookie", "required": true, "pattern": `^[a-z0-9]+$`, "sources": []any{
				map[string]any{"type": "cookie", "name": "session_cookie", "cookie_domain": "example.invalid"},
				map[string]any{"type": "local_storage", "name": "session_key"},
			}},
			map[string]any{"id": "fixture.header", "required": true, "sources": []any{
				map[string]any{"type": "request_header", "name": "X-Fixture-Header", "request_url_regex": `^https://example\.invalid/api/`},
			}},
			map[string]any{"id": "fixture.body", "required": false, "sources": []any{
				map[string]any{"type": "request_body", "name": "fixture_token", "request_url_regex": `^https://example\.invalid/graphql`},
			}},
			map[string]any{"id": "fixture.special", "required": false, "sources": []any{
				map[string]any{"type": "special", "name": "fixture.special"},
			}},
		},
	}
	if got := step["cookies"]; !reflect.DeepEqual(got, want) {
		t.Errorf("cookies step on the wire:\n got %v\nwant %v", got, want)
	}
}

// The passcode step goes out with all of its field, its value comes back to
// the connector as it was typed, and the sign-in completes.
func TestInputStepRoundTrips(t *testing.T) {
	conn := &signinConnector{}
	r := newSigninRun(t, conn)
	login := r.ok("login.start", map[string]any{"network": "fixture", "flow": "cookies"})["login"]
	cookies := map[string]string{"fixture.cookie": "abc555", "fixture.header": "header-555", "fixture.special": "FixtureBrowser"}
	next := r.ok("login.submit", map[string]any{"login": login, "fields": cookies})
	step := next["step"].(map[string]any)
	if step["type"] != core.StepInput || step["step_id"] != "fixture.passcode" || step["instructions"] != "Enter the passcode." {
		t.Fatalf("after the cookies: %v", step)
	}
	wantFields := []any{map[string]any{
		"id": "pin", "name": "Passcode", "type": "2fa_code",
		"description": "Four digits. Too many wrong tries lock the fixture.", "placeholder": "0000",
		"pattern": `^\d{4}$`, "min_length": float64(4), "max_length": float64(4), "autofill_domain": "example.invalid",
	}}
	if !reflect.DeepEqual(step["fields"], wantFields) {
		t.Errorf("input step fields:\n got %v\nwant %v", step["fields"], wantFields)
	}
	if _, ok := step["cookies"]; ok {
		t.Error("an input step carries no cookies request")
	}
	done := r.ok("login.submit", map[string]any{"login": login, "fields": map[string]string{"pin": "5555"}})
	if s := done["step"].(map[string]any); s["type"] != core.StepComplete || s["account"] != "fixture:"+fixtureAccount {
		t.Fatalf("after the passcode: %v", s)
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if !reflect.DeepEqual(conn.cookies, cookies) {
		t.Errorf("the connector got cookies %v, want %v", conn.cookies, cookies)
	}
	if !reflect.DeepEqual(conn.passcode, map[string]string{"pin": "5555"}) {
		t.Errorf("the connector got input %v", conn.passcode)
	}
}

// What the Owner submits at sign-in, cookies, headers and the passcode,
// reaches the connector and nothing else: not the wire, events.db,
// crash.log, the program's stderr, an error, or any file in the data folder.
// The connector here logs every value and puts them in its error, and the
// program drops both.
func TestSubmittedValuesReachNoSink(t *testing.T) {
	const (
		cookieValue = "sentinelcookie555"
		headerValue = "SENTINEL-HEADER-555"
		agentValue  = "SENTINEL-AGENT-555"
		passcode    = "SENTINEL-PASSCODE-555"
	)
	sentinels := []string{cookieValue, headerValue, agentValue, passcode}

	// The stream Companion reads as stderr is a pipe, and descriptor 2
	// points at crash.log, as serve sets them up.
	realStderr, err := syscall.Dup(2)
	if err != nil {
		t.Fatal(err)
	}
	stream, streamIn, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if err := syscall.Dup2(int(streamIn.Fd()), 2); err != nil {
		t.Fatal(err)
	}
	streamIn.Close()
	restored := false
	restore := func() {
		if !restored {
			restored = true
			syscall.Dup2(realStderr, 2)
			syscall.Close(realStderr)
		}
	}
	defer restore()

	conn := &signinConnector{reject: true}
	r := newSigninRun(t, conn)
	own, err := redirectStderr(r.dir)
	if err != nil {
		t.Fatalf("redirectStderr: %v", err)
	}
	savedStderr := stderr
	stderr = own
	defer func() { stderr = savedStderr }()
	defer safe.SetOutput(own)()

	login := r.ok("login.start", map[string]any{"network": "fixture", "flow": "cookies"})["login"]
	r.ok("login.submit", map[string]any{"login": login, "fields": map[string]string{
		"fixture.cookie": cookieValue, "fixture.header": headerValue, "fixture.special": agentValue,
	}})
	// While the sign-in is open, its folder holds none of the values.
	assertNoSentinel(t, "a file while signing in", folderBytes(t, r.dir), sentinels)

	raw, _ := json.Marshal(map[string]any{"login": login, "fields": map[string]string{"pin": passcode}})
	_, err = r.svc.Handle(context.Background(), "login.submit", raw)
	if err == nil {
		t.Fatal("the fixture refuses the passcode")
	}
	if code := protocol.CodeOf(err); code != protocol.CodeLoginFailed {
		t.Errorf("a refused passcode answers %q, want %q", code, protocol.CodeLoginFailed)
	}
	assertNoSentinel(t, "the error", []byte(err.Error()), sentinels)
	conn.mu.Lock()
	if conn.passcode["pin"] != passcode || conn.cookies["fixture.cookie"] != cookieValue {
		t.Error("the connector did not get the values")
	}
	conn.mu.Unlock()

	closeService(r.svc)
	fmt.Fprintln(own, "companion-bridges: fixture end")
	own.Close()
	restore()
	onStream, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	crashLog, err := os.ReadFile(filepath.Join(r.dir, crashLogName))
	if err != nil {
		t.Fatal(err)
	}
	events, err := os.ReadFile(filepath.Join(r.dir, "events.db"))
	if err != nil || len(events) == 0 {
		t.Fatalf("events.db: %d bytes, %v", len(events), err)
	}
	assertNoSentinel(t, "the wire", r.wire.Bytes(), sentinels)
	assertNoSentinel(t, "the program's own lines", r.logs.Bytes(), sentinels)
	assertNoSentinel(t, "stderr", onStream, sentinels)
	assertNoSentinel(t, "crash.log", crashLog, sentinels)
	assertNoSentinel(t, "events.db", events, sentinels)
	assertNoSentinel(t, "a file in the data folder", folderBytes(t, r.dir), sentinels)
	if !bytes.Contains(r.wire.Bytes(), []byte(`"type":"input"`)) {
		t.Error("the wire should hold the input step, so the check reads the right stream")
	}
}

// folderBytes joins every file under dir, so one search covers them all.
func folderBytes(t *testing.T, dir string) []byte {
	t.Helper()
	var all []byte
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || d.Type()&fs.ModeType != 0 {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		all = append(append(all, b...), '\n')
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return all
}

func assertNoSentinel(t *testing.T, where string, b []byte, sentinels []string) {
	t.Helper()
	for _, s := range sentinels {
		if bytes.Contains(b, []byte(s)) {
			t.Errorf("%s holds a submitted value", where)
		}
	}
}

// hello answers protocol 3 and lists each Network this build carries with
// its sign-in flows and what its writes reach. WhatsApp keeps its QR flow first.
func TestHelloListsTheSixNetworks(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	svc, err := core.New(dir, core.Build{Version: "test"}, protocol.NewWriter(io.Discard), io.Discard, networks(nil)...)
	if err != nil {
		t.Fatal(err)
	}
	defer closeService(svc)
	result, err := svc.Handle(context.Background(), "hello", nil)
	if err != nil {
		t.Fatal(err)
	}
	hello := asJSON(t, result).(map[string]any)
	if hello["protocol"] != float64(3) {
		t.Errorf("hello protocol %v, want 3", hello["protocol"])
	}
	type flow struct{ network, flow string }
	var got []flow
	for _, n := range hello["networks"].([]any) {
		n := n.(map[string]any)
		// WhatsApp writes to any Chat, by the Owner's decision of
		// 2026-11-22, Instagram and Slack to the Chats they sent, by his of
		// 2026-11-26 and 2026-11-30, LinkedIn and X also to the Chats
		// chats.create gave, by his of 2026-12-06, 2026-11-24 and decision
		// 43. Roam writes to the Chats it sent, as Slack does.
		want := "own_chat_only"
		switch n["id"] {
		case "whatsapp":
			want = "any_chat"
		case "linkedin", "x":
			want = "existing_and_created_chats"
		case "instagram", "slack", "roam":
			want = "existing_chats"
		}
		if n["writes"] != want {
			t.Errorf("%v writes %v, want %s", n["id"], n["writes"], want)
		}
		for _, f := range n["flows"].([]any) {
			got = append(got, flow{n["id"].(string), f.(map[string]any)["id"].(string)})
		}
	}
	want := []flow{
		{"whatsapp", "qr"}, {"whatsapp", "phone"},
		{"instagram", "instagram"},
		{"linkedin", "cookies"},
		{"x", "cookies"},
		{"slack", "token"},
		{"roam", "roam"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("hello's Networks and flows:\n got %v\nwant %v", got, want)
	}
}

// fixtureSignIn is a real sign-in-only Adapter whose connector is the
// fixture, so a test signs in to it without reaching the Network. Every
// other method, IsOwnChat among them, is the real Adapter's.
type fixtureSignIn struct {
	bridge.Adapter
	conn *signinConnector
}

func (a fixtureSignIn) Flows() []core.Flow                            { return signinAdapter{}.Flows() }
func (a fixtureSignIn) Connector() (bridgev2.NetworkConnector, error) { return a.conn, nil }

// After a sign-in completes, LinkedIn, Instagram, X and Slack still refuse every
// write, to any Chat, the account's own ID among them, and store nothing
// for it.
func TestSignInOnlyNetworksRefuseWritesAfterSignIn(t *testing.T) {
	for _, ad := range []bridge.Adapter{bridge.Instagram{}, bridge.LinkedIn{}, bridge.X{}, bridge.Slack{}} {
		t.Run(ad.Name(), func(t *testing.T) {
			conn := &signinConnector{}
			r := newSigninRunOn(t, conn, fixtureSignIn{Adapter: ad, conn: conn})
			login := r.ok("login.start", map[string]any{"network": ad.Name(), "flow": "cookies"})["login"]
			r.ok("login.submit", map[string]any{"login": login, "fields": map[string]string{"fixture.cookie": "abc555", "fixture.header": "header-555"}})
			done := r.ok("login.submit", map[string]any{"login": login, "fields": map[string]string{"pin": "5555"}})
			account := ad.Name() + ":" + fixtureAccount
			if s := done["step"].(map[string]any); s["type"] != core.StepComplete || s["account"] != account {
				t.Fatalf("the fixture sign-in did not complete: %v", s)
			}
			for _, chat := range []string{"fixture-chat", fixtureAccount, "5555550100"} {
				id := ad.Name() + "##" + fixtureAccount + "##" + chat
				writes := []struct {
					method string
					params map[string]any
				}{
					{"send", map[string]any{"chat": id, "key": "k-send-" + chat, "text": "fixture text"}},
					{"react", map[string]any{"chat": id, "key": "k-react-" + chat, "message": "m1", "emoji": "👍"}},
					{"unreact", map[string]any{"chat": id, "key": "k-unreact-" + chat, "message": "m1"}},
					{"markRead", map[string]any{"chat": id, "key": "k-read-" + chat}},
				}
				for _, w := range writes {
					if _, code := r.call(w.method, w.params); code != protocol.CodeNotOwnChat {
						t.Errorf("%s to %q answers %q, want %q", w.method, chat, code, protocol.CodeNotOwnChat)
					}
				}
				status := r.ok("send.status", map[string]any{"account": account, "key": "k-send-" + chat})
				if status["status"] != core.StatusNeverStarted {
					t.Errorf("a refused send left a key: %v", status)
				}
			}
		})
	}
}

// A refused submit answers with a fixed code for why, read from the
// connector's own error code and never from its text, which here holds a
// value as a connector's may.
func TestRefusedSubmitSaysWhy(t *testing.T) {
	const sentinel = "SENTINEL-REFUSAL-555"
	leak := errors.New("refused " + sentinel)
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"x passcode locked", twitter.ErrJuiceboxLocked, "passcode_locked"},
		{"x rate limited", fmt.Errorf("%w: %w", twitter.ErrLoginRateLimited, leak), "rate_limited"},
		{"x passcode rate limited", twitter.ErrJuiceboxRateLimited, "rate_limited"},
		{"linkedin rate limited", fmt.Errorf("%w: %w", linkedin.ErrLoginRateLimited, leak), "rate_limited"},
		{"meta rate limited", loginerrors.RateLimited, "rate_limited"},
		{"x bad cookies", fmt.Errorf("%w: %w", twitter.ErrLoginBadCookies.WithMessage(sentinel), leak), "cookies_rejected"},
		{"linkedin bad cookies", fmt.Errorf("%w: %w", linkedin.ErrLoginBadCookies, leak), "cookies_rejected"},
		{"meta missing cookies", loginerrors.MissingCookies.AppendMessage(": %v", []string{sentinel}), "cookies_rejected"},
		{"meta logged out", loginerrors.TokenInvalidated, "cookies_rejected"},
		{"instagram checkpoint", fmt.Errorf("%w: %w", loginerrors.Checkpoint, leak), "checkpoint"},
		{"instagram challenge", loginerrors.Challenge, "checkpoint"},
		{"instagram consent", loginerrors.Consent, "checkpoint"},
		{"linkedin blocked", fmt.Errorf("%w: %w", linkedin.ErrLoginBlocked, leak), "checkpoint"},
		{"x account locked", fmt.Errorf("%w: %w", twitter.ErrLoginAccountLocked, leak), "checkpoint"},
		{"x suspended", fmt.Errorf("%w: %w", twitter.ErrLoginAccountSuspended, leak), "account_suspended"},
		{"instagram suspended", loginerrors.AccountSuspended, "account_suspended"},
		{"unknown code", fmt.Errorf("%w: %w", twitter.ErrLoginUnknown.WithMessage(sentinel), leak), protocol.CodeLoginFailed},
		{"free text", leak, protocol.CodeLoginFailed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newSigninRun(t, &signinConnector{refuse: c.err})
			login := r.ok("login.start", map[string]any{"network": "fixture", "flow": "cookies"})["login"]
			r.ok("login.submit", map[string]any{"login": login, "fields": map[string]string{"fixture.cookie": "abc555", "fixture.header": "header-555"}})
			raw, _ := json.Marshal(map[string]any{"login": login, "fields": map[string]string{"pin": "5555"}})
			_, err := r.svc.Handle(context.Background(), "login.submit", raw)
			if code := protocol.CodeOf(err); code != c.want {
				t.Errorf("answers %q, want %q", code, c.want)
			}
			if err != nil {
				assertNoSentinel(t, "the error", []byte(err.Error()), []string{sentinel})
			}
			// The sign-in ended, as every refusal ends it.
			if _, code := r.call("login.submit", map[string]any{"login": login, "fields": map[string]string{"pin": "5555"}}); code != protocol.CodeUnknownLogin {
				t.Errorf("after a refusal the sign-in answers %q", code)
			}
		})
	}
}
