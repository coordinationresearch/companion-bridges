package bridge

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	linkedin "go.mau.fi/mautrix-linkedin/pkg/connector"
	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Each new Network offers its cookies flow alone, opens its real connector
// in an empty folder, and starts a sign-in whose first step is the site's
// own page. Starting one makes no request to the Network.
func TestSignInOnlyNetworksStartACookiesSignIn(t *testing.T) {
	cases := []struct {
		ad      Adapter
		flow    string
		url     string
		fieldID string
	}{
		{Instagram{}, "instagram", "https://www.instagram.com/accounts/login/", "sessionid"},
		{LinkedIn{}, "cookies", "https://linkedin.com/login", "fi.mau.linkedin.login.cookie_header"},
		{X{}, "cookies", "https://x.com/i/flow/login", "auth_token"},
		{Slack{}, "token", "https://slack.com/signin", "cookie_token"},
	}
	for _, c := range cases {
		t.Run(c.ad.Name(), func(t *testing.T) {
			flows := c.ad.Flows()
			if len(flows) != 1 || flows[0].ID != c.flow {
				t.Fatalf("flows %v, want only %q", flows, c.flow)
			}
			dir := t.TempDir()
			st, err := store.Open(filepath.Join(dir, "messages.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			sess, err := (&Network{Adapter: c.ad}).Open(context.Background(), dir, st, &recSink{})
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()
			step, err := sess.LoginStart(context.Background(), c.flow)
			if err != nil {
				t.Fatal(err)
			}
			if step.Type != core.StepCookies || step.Cookies == nil || step.Cookies.URL != c.url {
				t.Fatalf("first step %+v", step)
			}
			found := false
			for _, f := range step.Cookies.Fields {
				if f.ID == c.fieldID && len(f.Sources) > 0 {
					found = true
				}
			}
			if !found {
				t.Errorf("no field %q with a source in %+v", c.fieldID, step.Cookies.Fields)
			}
			if sess.Account() != "" || len(sess.OwnChats()) != 0 {
				t.Error("a sign-in that has not finished has no account and no own Chat")
			}
			sess.LoginCancel()
		})
	}
}

// No Chat is the own Chat on these Networks yet, so every write is refused.
func TestSignInOnlyNetworksOwnNoChat(t *testing.T) {
	for _, ad := range []Adapter{Instagram{}, LinkedIn{}, X{}, Slack{}} {
		for _, chat := range []networkid.PortalID{"", "5555550100", "fixture-chat"} {
			if ad.IsOwnChat(nil, chat) {
				t.Errorf("%s: %q is not the own Chat", ad.Name(), chat)
			}
		}
		if ad.Handle("5555550100") != core.NetworkIDHandle("5555550100") {
			t.Errorf("%s: a user ID is the Network's own, never a phone number", ad.Name())
		}
	}
}

// The name templates give a person's name alone, without the Network's.
func TestSignInOnlyNetworksNameAlone(t *testing.T) {
	li, err := LinkedIn{}.Connector()
	if err != nil {
		t.Fatal(err)
	}
	x, err := X{}.Connector()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := (Instagram{}).Connector(); err != nil {
		t.Fatal(err)
	}
	templates := map[string]string{
		"linkedin": li.(*linkedin.LinkedInConnector).Config.DisplaynameTemplate,
		"x":        x.(*twitter.TwitterConnector).Config.DisplaynameTemplate,
	}
	for name, template := range templates {
		if template == "" || strings.Contains(template, "(LinkedIn)") || strings.Contains(template, "(Twitter)") {
			t.Errorf("%s name template %q", name, template)
		}
	}
	if !x.(*twitter.TwitterConnector).Config.X {
		t.Error("the X connector names itself X")
	}
}
