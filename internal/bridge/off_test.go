package bridge

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	slack "go.mau.fi/mautrix-slack/pkg/connector"
	"go.mau.fi/mautrix-slack/pkg/slackid"
	whatsapp "go.mau.fi/mautrix-whatsapp/pkg/connector"
	"go.mau.fi/util/exsync"
	"go.mau.fi/whatsmeow/types/events"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Every connector's sign-in is in bridge.db: opening one leaves no other file
// of its own in the account's folder. No request leaves the process, since
// no account is signed in.
func TestHoldsSignInIsBridgeDB(t *testing.T) {
	for _, ad := range []Adapter{WhatsApp{}, NewInstagram(), LinkedIn{}, X{}, Slack{}, Roam{}} {
		t.Run(ad.Name(), func(t *testing.T) {
			dir := t.TempDir()
			n := &Network{Adapter: ad}
			for _, name := range []string{"messages.db", "kept", ".DS_Store", "device-keys"} {
				must(t, os.WriteFile(filepath.Join(dir, name), nil, 0o600))
			}
			if n.HoldsSignIn(dir) {
				t.Error("a folder with no bridge.db holds a sign-in")
			}
			dir = t.TempDir()
			st, err := store.Open(filepath.Join(dir, "messages.db"))
			must(t, err)
			defer st.Close()
			sess, err := n.Open(context.Background(), dir, st, &recSink{})
			must(t, err)
			defer sess.Close()
			if !n.HoldsSignIn(dir) {
				t.Error("an opened folder holds no sign-in")
			}
			entries, err := os.ReadDir(dir)
			must(t, err)
			for _, e := range entries {
				if !strings.HasPrefix(e.Name(), "bridge.db") && !strings.HasPrefix(e.Name(), "messages.db") && e.Name() != "files" {
					t.Errorf("the connector left %s in the folder", e.Name())
				}
			}
		})
	}
}

// outConnector is hangConnector with a client whose sign-out logs an error
// on the call's log, as WhatsApp's, Instagram's, LinkedIn's and X's do.
type outConnector struct {
	*hangConnector
	in    bool
	fails bool
	asked *int
}

func (c outConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	login.Client = &outClient{hangClient{conn: c.hangConnector}, c}
	return nil
}

type outClient struct {
	hangClient
	c outConnector
}

func (c *outClient) IsLoggedIn() bool { return c.c.in }
func (c *outClient) LogoutRemote(ctx context.Context) {
	*c.c.asked++
	zerolog.Ctx(ctx).Warn().Msg("a fixture warning")
	if c.c.fails {
		zerolog.Ctx(ctx).Error().Msg("a fixture failure")
	}
}

type outAdapter struct {
	WhatsApp
	conn outConnector
}

func (a outAdapter) Connector() (bridgev2.NetworkConnector, error) { return a.conn, nil }

type silentAdapter struct{ outAdapter }

func (silentAdapter) AsksSignOut(*bridgev2.UserLogin) bool { return false }
func (silentAdapter) SignOutFailed() string                { return "" }

// openWith opens ad's bridge in a new folder and signs a fixture in to it.
func openWith(t *testing.T, ad Adapter, login *database.UserLogin) (*Session, *bridgev2.UserLogin) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	must(t, err)
	t.Cleanup(func() { st.Close() })
	opened, err := (&Network{Adapter: ad}).Open(ctx, dir, st, &recSink{})
	must(t, err)
	sess := opened.(*Session)
	t.Cleanup(sess.Close)
	user, err := sess.br.GetUserByMXID(ctx, ownerMXID)
	must(t, err)
	ul, err := user.NewLogin(ctx, login, nil)
	must(t, err)
	return sess, ul
}

// SignOut says a Network was told only when the account was signed in, the
// connector asks, and it logged no error doing so.
func TestSignOutSaysWhetherTheNetworkWasTold(t *testing.T) {
	var _ core.SignOutTeller = (*Session)(nil)
	for name, c := range map[string]struct {
		in, fails, silent, told bool
	}{
		"told":                     {in: true, told: true},
		"the Network failed":       {in: true, fails: true},
		"not connected":            {},
		"the connector never asks": {in: true, silent: true},
	} {
		t.Run(name, func(t *testing.T) {
			asked := 0
			hang := &hangConnector{entered: make(chan struct{}), release: make(chan struct{})}
			close(hang.release)
			var ad Adapter = outAdapter{conn: outConnector{hang, c.in, c.fails, &asked}}
			if c.silent {
				ad = silentAdapter{ad.(outAdapter)}
			}
			sess, _ := openWith(t, ad, &database.UserLogin{ID: fixtureAccount, RemoteName: "fixture"})
			if got := sess.SignOut(context.Background()); got != c.told {
				t.Errorf("told %v, want %v", got, c.told)
			}
			if asked != 1 {
				t.Errorf("the connector's sign-out ran %d times", asked)
			}
			if sess.Account() != "" {
				t.Error("the login is still there")
			}
			if sess.SignOut(context.Background()) {
				t.Error("a sign-out with nobody signed in counts as told")
			}
		})
	}
}

// signOutTrip answers Slack's sign-out call with body and refuses the rest.
type signOutTrip struct {
	body string
	got  []string
}

func (f *signOutTrip) RoundTrip(req *http.Request) (*http.Response, error) {
	f.got = append(f.got, req.URL.Path)
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(f.body)), Request: req}, nil
}

// mautrix-slack logs a refused sign-out on the login's own log, in words
// SignOutFailed repeats. This runs its real client, with no request leaving
// the process, and fails when a new version changes the words.
func TestSlackSignOutSaysWhenSlackWasNotTold(t *testing.T) {
	for body, told := range map[string]bool{`{"ok":true}`: true, `{"ok":false,"error":"invented_error"}`: false} {
		sess, login := openWith(t, Slack{}, &database.UserLogin{ID: slAccount, RemoteName: "Invented Workspace", Metadata: &slackid.UserLoginMetadata{
			Token: "xoxc-invented", CookieToken: "xoxd-invented",
		}})
		sc := login.Client.(*slack.SlackClient)
		pacer := pacerIn(reflect.ValueOf(sc.Client), 0)
		if pacer == nil {
			t.Fatal("the account's Slack client has no pacer")
		}
		trip := &signOutTrip{body: body}
		pacer.next = trip
		if got := sess.SignOut(context.Background()); got != told {
			t.Errorf("Slack answered %s: told %v", body, got)
		}
		if len(trip.got) != 1 || !strings.HasSuffix(trip.got[0], "/auth.signout") {
			t.Errorf("requests: %v", trip.got)
		}
	}
}

// Slack skips a bot's token at sign-out, and Roam has no sign-out call.
func TestNetworksThatAreNeverAskedToSignOut(t *testing.T) {
	client := slackClient(zerolog.Nop(), "xoxb-invented", "")
	for name, c := range map[string]*slack.SlackClient{"a bot": {Client: client}, "a login with no client": {IsRealUser: true}} {
		if (Slack{}).AsksSignOut(&bridgev2.UserLogin{Client: c}) {
			t.Errorf("Slack is asked to sign out %s", name)
		}
	}
	if !(Slack{}).AsksSignOut(&bridgev2.UserLogin{Client: &slack.SlackClient{Client: client, IsRealUser: true}}) {
		t.Error("Slack is not asked to sign out a person")
	}
	if (Roam{}).AsksSignOut(nil) {
		t.Error("Roam is asked")
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Finding 46eff2f2: a WhatsApp sign-in is authorized once the phone has
// linked the device, though the connector's wait gives the account only after
// it has connected again. A sign-in that failed, or is still waiting for the
// phone, is not.
func TestFinding46eff2f2WhatsAppSaysWhenThePhoneLinked(t *testing.T) {
	linked := exsync.NewEvent()
	linked.Set()
	for name, c := range map[string]struct {
		proc *whatsapp.WALogin
		want bool
	}{
		"waiting": {&whatsapp.WALogin{LoginComplete: exsync.NewEvent()}, false},
		"failed":  {&whatsapp.WALogin{LoginComplete: linked, LoginError: whatsapp.ErrLoginTimeout}, false},
		"linked":  {&whatsapp.WALogin{LoginComplete: linked, LoginSuccess: &events.PairSuccess{}}, true},
	} {
		if got := (&Session{ad: WhatsApp{}, proc: c.proc}).LoginAuthorized(); got != c.want {
			t.Errorf("%s: authorized is %v", name, got)
		}
	}
	if (&Session{ad: WhatsApp{}}).LoginAuthorized() || (&Session{ad: Slack{}}).LoginAuthorized() {
		t.Error("a Session with no sign-in running is authorized")
	}
}
