package bridge

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	linkedin "go.mau.fi/mautrix-linkedin/pkg/connector"
	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

const fixtureSearchQuery = "voyagerSearchDashClusters.0123456789abcdef0123456789abcdef"

// Only the four reads Companion makes are listed, each a GET that changes
// nothing; every messaging, write or other path is refused.
func TestLinkedInListsOnlyCompanionsReads(t *testing.T) {
	listed := []string{
		"/voyager/api/identity/dash/profiles?q=memberIdentity&memberIdentity=fixture-person&decorationId=x",
		"/voyager/api/graphql?variables=(start:0)&queryId=" + fixtureSearchQuery,
		"/voyager/api/graphql?includeWebMetadata=true&variables=(start:10)&queryId=" + fixtureSearchQuery + "&x=1",
		"/search/results/people/?keywords=fixture",
		"/search/results/people/",
		"/mynetwork/catch-up/birthday/",
		"/mynetwork/catch-up/birthday",
	}
	for _, path := range listed {
		if !(LinkedIn{}).ReadsPath(path) {
			t.Errorf("%s is not listed", path)
		}
	}
	refused := []string{
		"/voyager/api/me",
		"/voyager/api/voyagerMessagingGraphQL/graphql?queryId=messengerConversations.abc",
		"/voyager/api/graphql?queryId=voyagerMessagingDashMessengerConversations.0123456789abcdef",
		"/voyager/api/graphql?queryId=voyagerSearchDashClusters.nothex",
		"/voyager/api/graphql?queryId=fixturevoyagerSearchDashClusters.0123456789abcdef",
		"/voyager/api/identity/dash/profiles?q=other&memberIdentity=x",
		"/search/results/companies/?keywords=fixture",
		"/search/results/people-fixture",
		"/mynetwork/invite-connect/connections/",
		"/messaging/",
		"/in/fixture-person/",
	}
	for _, path := range refused {
		if (LinkedIn{}).ReadsPath(path) {
			t.Errorf("%s is listed", path)
		}
	}
}

type liReadSite struct {
	srv  *httptest.Server
	seen []*http.Request
}

// liRead serves answer for every request, at linkedinSite for the test.
func liRead(t *testing.T, answer http.HandlerFunc) *liReadSite {
	t.Helper()
	s := &liReadSite{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.seen = append(s.seen, r)
		answer(w, r)
	}))
	t.Cleanup(s.srv.Close)
	was := linkedinSite
	linkedinSite = s.srv.URL
	t.Cleanup(func() { linkedinSite = was })
	return s
}

// liReadLogin is a LinkedIn login whose jar holds a session for LinkedIn and
// for the test's server, with the browser headers it signed in with.
func liReadLogin(t *testing.T, site *liReadSite, browser http.Header) (*bridgev2.UserLogin, *linkedingo.StringCookieJar) {
	t.Helper()
	jar := linkedingo.NewEmptyStringCookieJar()
	cookies := []*http.Cookie{{Name: "li_at", Value: "fixture-token"}, {Name: "JSESSIONID", Value: "ajax:fixture", Quoted: true}}
	jar.SetCookies(linkedingo.CookieBaseURL, cookies)
	u, _ := url.Parse(site.srv.URL)
	jar.SetCookies(u, cookies)
	meta := &linkedin.UserLoginMetadata{Cookies: jar, XLITrack: `{"mpName":"voyager-web"}`, BrowserHeaders: browser}
	return &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: liAccount, Metadata: meta}}, jar
}

// An API read sends the session's cookies, its CSRF token and the browser
// headers the account signed in with, and hands back LinkedIn's answer.
func TestLinkedInReadSendsTheAccountsOwnSession(t *testing.T) {
	site := liRead(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.linkedin.normalized+json+2.1")
		http.SetCookie(w, &http.Cookie{Name: "lidc", Value: "fixture-refreshed", Path: "/"})
		_, _ = w.Write([]byte(`{"included":[]}`))
	})
	login, jar := liReadLogin(t, site, http.Header{"User-Agent": {"Fixture Browser/1.0"}})
	page, err := (LinkedIn{}).ReadPage(context.Background(), login, "/voyager/api/identity/dash/profiles?q=memberIdentity&memberIdentity=fixture-person")
	if err != nil {
		t.Fatal(err)
	}
	if page.Status != 200 || page.Body != `{"included":[]}` || !strings.HasPrefix(page.Type, "application/vnd.linkedin") {
		t.Fatalf("page: %+v", page)
	}
	r := site.seen[0]
	if r.Method != http.MethodGet {
		t.Errorf("method %s", r.Method)
	}
	if c, err := r.Cookie("li_at"); err != nil || c.Value != "fixture-token" {
		t.Errorf("li_at: %v %v", c, err)
	}
	if r.Header.Get("Csrf-Token") != "ajax:fixture" || r.Header.Get("User-Agent") != "Fixture Browser/1.0" || r.Header.Get("X-Li-Track") == "" || r.Header.Get("X-Restli-Protocol-Version") != "2.0.0" {
		t.Errorf("headers: %v", r.Header)
	}
	// A cookie LinkedIn set reaches the jar the connector's client reads.
	u, _ := url.Parse(site.srv.URL)
	found := false
	for _, c := range jar.Cookies(u) {
		found = found || c.Name == "lidc"
	}
	if !found {
		t.Error("the jar did not keep the cookie LinkedIn set")
	}
}

// A page load asks for HTML and sends no CSRF token; with no browser
// headers kept, linkedingo's own are sent.
func TestLinkedInReadLoadsAPage(t *testing.T) {
	site := liRead(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("<html>fixture</html>"))
	})
	login, _ := liReadLogin(t, site, nil)
	page, err := (LinkedIn{}).ReadPage(context.Background(), login, "/mynetwork/catch-up/birthday/")
	if err != nil || page.Body != "<html>fixture</html>" {
		t.Fatalf("%+v %v", page, err)
	}
	r := site.seen[0]
	if !strings.HasPrefix(r.Header.Get("Accept"), "text/html") || r.Header.Get("Csrf-Token") != "" || r.Header.Get("User-Agent") != linkedingo.UserAgent {
		t.Errorf("headers: %v", r.Header)
	}
}

// What isn't a page comes back as the refusal Companion rests the Network
// on, and a redirect is never followed.
func TestLinkedInReadRefusals(t *testing.T) {
	cases := []struct {
		name   string
		answer http.HandlerFunc
		code   string
	}{
		{"security check", redirectTo("/checkpoint/challenge/fixture"), protocol.CodeCheckpoint},
		{"account access", redirectTo("/account/access/fixture"), protocol.CodeCheckpoint},
		{"sign-in", redirectTo("/login?session_redirect=fixture"), protocol.CodeNotSignedIn},
		{"authwall", redirectTo("/authwall?trk=fixture"), protocol.CodeNotSignedIn},
		{"revoked token", func(w http.ResponseWriter, r *http.Request) {
			http.SetCookie(w, &http.Cookie{Name: "li_at", Value: "delete me"})
			w.WriteHeader(http.StatusOK)
		}, protocol.CodeCookiesRejected},
		{"401", answerStatus(http.StatusUnauthorized), protocol.CodeCookiesRejected},
		{"429", answerStatus(http.StatusTooManyRequests), protocol.CodeRateLimited},
		{"999", answerStatus(999), protocol.CodeRateLimited},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			site := liRead(t, c.answer)
			login, _ := liReadLogin(t, site, nil)
			_, err := (LinkedIn{}).ReadPage(context.Background(), login, "/search/results/people/?keywords=fixture")
			var pe *protocol.Error
			if !errors.As(err, &pe) || pe.Code != c.code {
				t.Fatalf("answered %v, want %s", err, c.code)
			}
			if len(site.seen) != 1 {
				t.Fatalf("%d requests, want 1: a redirect was followed", len(site.seen))
			}
		})
	}
	// Another redirect, or a 404, is a page Companion reads for itself.
	site := liRead(t, redirectTo("/search/results/people/?page=2"))
	login, _ := liReadLogin(t, site, nil)
	if page, err := (LinkedIn{}).ReadPage(context.Background(), login, "/search/results/people/"); err != nil || page.Status != http.StatusFound {
		t.Fatalf("%+v %v", page, err)
	}
}

// A body past the cap is too_large, and a login with no session reads
// nothing.
func TestLinkedInReadLimits(t *testing.T) {
	site := liRead(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("a", core.MaxReadBody+1)))
	})
	login, _ := liReadLogin(t, site, nil)
	var pe *protocol.Error
	if _, err := (LinkedIn{}).ReadPage(context.Background(), login, "/mynetwork/catch-up/birthday/"); !errors.As(err, &pe) || pe.Code != protocol.CodeTooLarge {
		t.Fatalf("answered %v", err)
	}
	empty := &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: liAccount, Metadata: &linkedin.UserLoginMetadata{Cookies: linkedingo.NewEmptyStringCookieJar()}}}
	if _, err := (LinkedIn{}).ReadPage(context.Background(), empty, "/mynetwork/catch-up/birthday/"); !errors.As(err, &pe) || pe.Code != protocol.CodeNotSignedIn {
		t.Fatalf("answered %v", err)
	}
	if len(site.seen) != 1 {
		t.Fatalf("%d requests", len(site.seen))
	}
}

func redirectTo(path string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, path, http.StatusFound) }
}

func answerStatus(code int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(code) }
}
