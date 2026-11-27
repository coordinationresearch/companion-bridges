package bridge

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/rs/zerolog"
	slack "go.mau.fi/mautrix-slack/pkg/connector"
	"go.mau.fi/mautrix-slack/pkg/slackid"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/whatsmeow"
	wastore "go.mau.fi/whatsmeow/store"
	"maunium.net/go/mautrix/bridgev2/database"

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// pacerIn finds the slackPacer a value reaches through its fields, as
// slackgo keeps its HTTP client unexported: the Client's httpclient, inside
// the retry client, holds the http.Client whose Transport this is.
func pacerIn(v reflect.Value, depth int) *slackPacer {
	if depth > 12 || !v.IsValid() {
		return nil
	}
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		if v.Type() == reflect.TypeOf((*slackPacer)(nil)) {
			return (*slackPacer)(v.UnsafePointer())
		}
		return pacerIn(v.Elem(), depth+1)
	case reflect.Interface:
		return pacerIn(v.Elem(), depth+1)
	case reflect.Struct:
		for _, name := range []string{"httpclient", "client", "Transport", "Client"} {
			if f := v.FieldByName(name); f.IsValid() {
				if p := pacerIn(f, depth+1); p != nil {
					return p
				}
			}
		}
	}
	return nil
}

// A Slack account opened with --debug-log leaves http.DefaultTransport as it
// was, so a WhatsApp or X client made after it in the same process starts.
// The account's own Slack client paces through a pacer of its own, the
// RTM's copy of it too, with slackgo's debug off, and its log stops at
// debug level. No request leaves the process: loading a login makes none.
func TestSlackAccountKeepsTheDefaultTransportAndItsDebugOff(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	opened, err := (&Network{Adapter: Slack{}, DebugLog: io.Discard}).Open(ctx, dir, st, &recSink{})
	if err != nil {
		t.Fatal(err)
	}
	sess := opened.(*Session)
	t.Cleanup(sess.Close)
	if got := sess.br.Log.GetLevel(); got != zerolog.DebugLevel {
		t.Errorf("the Slack bridge logs at %v", got)
	}
	user, err := sess.br.GetUserByMXID(ctx, ownerMXID)
	if err != nil {
		t.Fatal(err)
	}
	login, err := user.NewLogin(ctx, &database.UserLogin{ID: slAccount, RemoteName: "Invented Workspace", Metadata: &slackid.UserLoginMetadata{
		Token: "xoxc-invented", CookieToken: "xoxd-invented",
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := login.Log.GetLevel(); got == zerolog.TraceLevel {
		t.Error("the login logs at trace level, which turns slackgo's debug on")
	}
	sc, ok := login.Client.(*slack.SlackClient)
	if !ok || sc.Client == nil || sc.RTM == nil {
		t.Fatalf("the login's client: %#v", login.Client)
	}
	if sc.Client.Debug() || sc.RTM.Debug() {
		t.Error("slackgo's debug is on")
	}
	pacer := pacerIn(reflect.ValueOf(sc.Client), 0)
	if pacer == nil {
		t.Fatal("the account's Slack client has no pacer")
	}
	if rtm := pacerIn(reflect.ValueOf(&sc.RTM.Client), 0); rtm != pacer {
		t.Errorf("the RTM paces through %p, the client through %p", rtm, pacer)
	}
	if other := pacerIn(reflect.ValueOf(slackClient(zerolog.Nop(), "xoxc-invented", "xoxd-invented")), 0); other == nil || other == pacer {
		t.Errorf("another account's pacer %p, this one's %p", other, pacer)
	}
	if _, ok := pacer.next.(*http.Transport); !ok {
		t.Errorf("the pacer sends through a %T", pacer.next)
	}

	if _, ok := http.DefaultTransport.(*http.Transport); !ok {
		t.Fatalf("the default transport is a %T", http.DefaultTransport)
	}
	start := func(name string, f func()) {
		t.Helper()
		var got any
		func() {
			defer func() { got = recover() }()
			f()
		}()
		if got != nil {
			t.Errorf("%s after a Slack account: %s", name, fmt.Sprint(got))
		}
	}
	start("whatsmeow.NewClient", func() { whatsmeow.NewClient(&wastore.Device{}, nil) })
	start("twittermeow.NewClient", func() { twittermeow.NewClient(nil, nil, zerolog.Nop()) })
}

// slackClient keeps what the connector's own client carries: the token,
// the d cookie, and debug off.
func TestSlackClientKeepsTheSignIn(t *testing.T) {
	c := slackClient(zerolog.Nop(), "xoxc-invented", "xoxd-invented")
	if c.Debug() {
		t.Error("debug is on")
	}
	v := reflect.ValueOf(c).Elem()
	if got := v.FieldByName("token").String(); got != "xoxc-invented" {
		t.Errorf("token %q", got)
	}
	cookies := v.FieldByName("cookies")
	if cookies.Len() != 1 {
		t.Fatalf("%d cookies", cookies.Len())
	}
	if name, value := cookies.Index(0).Elem().FieldByName("Name").String(), cookies.Index(0).Elem().FieldByName("Value").String(); name != "d" || value != "xoxd-invented" {
		t.Errorf("cookie %s=%s", name, value)
	}
}
