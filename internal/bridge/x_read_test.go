package bridge

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	xcookies "go.mau.fi/mautrix-twitter/pkg/twittermeow/cookies"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

const (
	xReadCookies = "auth_token=fixture-auth; ct0=fixture-csrf"
	xTypeahead   = "/i/api/1.1/search/typeahead.json?q=fixture&result_type=users"
	xByName      = `/i/api/graphql/UserByScreenName?variables=%7B%22screen_name%22%3A%22fixture%22%7D`
	xYouKnow     = `/i/api/graphql/FollowersYouKnow?variables=%7B%22userId%22%3A%225550000002%22%2C%22count%22%3A20%7D`
	xFollowing   = `/i/api/graphql/Following?variables=%7B%22userId%22%3A%225550000002%22%2C%22count%22%3A20%7D`
	// X's signed-in page, its main script and one of its chunks, cut to what
	// the read looks for.
	xHomePage = `<html><script>window.__INITIAL_STATE__={"featureSwitch":{"defaultConfig":{"fixture_on":{"value":false},"fixture_off":{"value":false}},"user":{"config":{"fixture_on":{"value":true}}}}}</script>` +
		`<script src="https://abs.twimg.com/responsive-web/client-web/main.fixture1.js"></script></html>`
	xMainJS = `e.exports={queryId:"ByNameId0001",operationName:"UserByScreenName",operationType:"query",metadata:{featureSwitches:["fixture_on","fixture_off"],fieldToggles:[]}}` +
		`;e.exports={queryId:"OtherId00001",operationName:"Other",operationType:"query",metadata:{featureSwitches:["fixture_other"]}}` +
		`;{51:"bundle.UserFollowers",52:"bundle.Home"};{51:"abc123",52:"def456"}`
	xChunkJS = `e.exports={queryId:"YouKnowId001",operationName:"FollowersYouKnow",operationType:"query",metadata:{featureSwitches:["fixture_on"]}}`
)

// Only the reads Companion makes are listed, each a GET that changes
// nothing; every messaging, write or other path is refused.
func TestXListsOnlyCompanionsReads(t *testing.T) {
	listed := []string{
		xTypeahead,
		"/i/api/1.1/search/typeahead.json?q=fixture&result_type=users&src=search_box",
		xByName,
		xYouKnow,
		xFollowing,
	}
	for _, path := range listed {
		if !(X{}).ReadsPath(path) {
			t.Errorf("%s is not listed", path)
		}
	}
	refused := []string{
		"/i/api/1.1/dm/inbox_initial_state.json",
		"/i/api/1.1/friendships/create.json?user_id=1",
		"/i/api/graphql/abc/UserByScreenName?variables=%7B%7D",
		"/i/api/graphql/CreateTweet?variables=%7B%7D",
		"/i/api/graphql/Followers?variables=%7B%7D",
		"/i/api/graphql/Following",
		"/i/api/graphql/abc/Following?variables=%7B%7D",
		"/i/api/graphql/UserByScreenName",
		"/i/api/graphql/UserByScreenName?variables=not-json",
		"/i/api/graphql/UserByScreenName?variables=null",
		"/i/api/graphql/UserByScreenName?variables=%7B%7D&variables=%7B%7D",
		"/i/api/graphql/UserByScreenName?variables=%7B%7D&features=%7B%7D",
		"/i/api/1.1/search/typeahead.json?q=fixture",
		"/i/api/1.1/search/typeahead.json?q=fixture&result_type=all",
		"/i/api/1.1/search/typeahead.json?result_type=users",
		"/i/api/1.1/search/typeahead.json?q=&result_type=users",
		"/i/api/1.1/search/typeahead.json?q=a&q=b&result_type=users",
		"/i/api/1.1/search/typeahead.json?q=fixture&result_type=users&cursor=1",
		"/i/api/1.1/search/typeahead.json?q=" + strings.Repeat("a", 101) + "&result_type=users",
		"/i/api/1.1/search/typeahead.json?q=fixture&result_type=users&bad=%zz",
		"/i/api/1.1/search/../dm/inbox_initial_state.json",
		"/home",
		"/messages",
	}
	for _, path := range refused {
		if (X{}).ReadsPath(path) {
			t.Errorf("%s is listed", path)
		}
	}
}

// xReadSite is X's site for a test. Its handler runs on the server's own
// goroutines, so it adds to seen under mu: a request it drops with no answer
// orders nothing between them and the test.
type xReadSite struct {
	srv  *httptest.Server
	mu   sync.Mutex
	seen []*http.Request
}

// xRead serves X's page and scripts as the fixtures above, and answer for
// every API read, at xSite and xScriptSite for the test.
func xRead(t *testing.T, answer http.HandlerFunc) *xReadSite {
	t.Helper()
	return xReadWith(t, answer, nil)
}

// xReadWith is xRead with the answers in at put over the fixtures', by path.
// The server starts with them: its handler is never replaced while it serves.
func xReadWith(t *testing.T, answer http.HandlerFunc, at map[string]http.HandlerFunc) *xReadSite {
	t.Helper()
	s := &xReadSite{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.seen = append(s.seen, r)
		s.mu.Unlock()
		if h, ok := at[r.URL.Path]; ok {
			h(w, r)
			return
		}
		switch r.URL.Path {
		case "/home":
			_, _ = w.Write([]byte(xHomePage))
		case "/responsive-web/client-web/main.fixture1.js":
			_, _ = w.Write([]byte(xMainJS))
		case "/responsive-web/client-web/bundle.UserFollowers.abc123a.js":
			_, _ = w.Write([]byte(xChunkJS))
		default:
			answer(w, r)
		}
	}))
	t.Cleanup(s.srv.Close)
	site, scripts, transport, queries, live := xSite, xScriptSite, xTransport, xQueries, xLive
	xSite, xScriptSite, xQueries, xLive = s.srv.URL, s.srv.URL, &xQueryCache{}, &sync.Map{}
	xTransport = func() http.RoundTripper { return http.DefaultTransport }
	t.Cleanup(func() { xSite, xScriptSite, xTransport, xQueries, xLive = site, scripts, transport, queries, live })
	return s
}

func xReadLogin(cookies string, browser *twittermeow.BrowserHeaders, session *twittermeow.CachedSession) *bridgev2.UserLogin {
	return xReadLoginAs(xAccount, cookies, browser, session)
}

func xReadLoginAs(id networkid.UserLoginID, cookies string, browser *twittermeow.BrowserHeaders, session *twittermeow.CachedSession) *bridgev2.UserLogin {
	meta := &twitter.UserLoginMetadata{Cookies: cookies, BrowserHeaders: browser, Session: session}
	return &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: id, Metadata: meta}}
}

// apiSeen is the requests that reached X's API, past the page and scripts.
func (s *xReadSite) apiSeen() []*http.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	var api []*http.Request
	for _, r := range s.seen {
		if strings.HasPrefix(r.URL.Path, "/i/api/") {
			api = append(api, r)
		}
	}
	return api
}

// A read sends the account's own cookies, the bearer, its CSRF token from
// ct0, X's own headers and the browser it signed in with, and hands back
// X's answer.
func TestXReadSendsTheAccountsOwnSession(t *testing.T) {
	site := xRead(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"users":[]}`))
	})
	login := xReadLogin(xReadCookies, &twittermeow.BrowserHeaders{UserAgent: "Fixture Browser/1.0"}, &twittermeow.CachedSession{ClientUUID: "fixture-uuid"})
	page, err := (X{}).ReadPage(context.Background(), login, xTypeahead)
	if err != nil || page.Status != http.StatusOK || page.Body != `{"users":[]}` || page.Type != "application/json" {
		t.Fatalf("%+v %v", page, err)
	}
	if len(site.seen) != 1 {
		t.Fatalf("%d requests, want 1: a typeahead needs no script", len(site.seen))
	}
	r := site.seen[0]
	if r.Method != http.MethodGet || r.URL.RequestURI() != xTypeahead {
		t.Fatalf("%s %s", r.Method, r.URL.RequestURI())
	}
	want := map[string]string{
		"Authorization":         twittermeow.BearerToken,
		"X-Csrf-Token":          "fixture-csrf",
		"X-Twitter-Auth-Type":   "OAuth2Session",
		"X-Twitter-Active-User": "yes",
		"X-Client-Uuid":         "fixture-uuid",
		"User-Agent":            "Fixture Browser/1.0",
		"Referer":               site.srv.URL + "/messages/compose",
	}
	for name, value := range want {
		if got := r.Header.Get(name); got != value {
			t.Errorf("%s: %q, want %q", name, got, value)
		}
	}
	if c, err := r.Cookie("auth_token"); err != nil || c.Value != "fixture-auth" {
		t.Errorf("cookies: %v", r.Header.Get("Cookie"))
	}
	if r.Header.Get("X-Client-Transaction-Id") == "" {
		t.Error("no client transaction ID")
	}
}

// With the session's tokens, the client transaction ID is signed, as the
// connector signs its own calls, not the fallback it sends without them.
func TestXReadSignsTheClientTransaction(t *testing.T) {
	site := xRead(t, answerStatus(http.StatusOK))
	verification := base64.StdEncoding.EncodeToString([]byte("fixture-verification-token"))
	login := xReadLogin(xReadCookies, nil, &twittermeow.CachedSession{VerificationToken: verification, AnimationToken: "fixture-animation"})
	if _, err := (X{}).ReadPage(context.Background(), login, xTypeahead); err != nil {
		t.Fatal(err)
	}
	id := site.seen[0].Header.Get("X-Client-Transaction-Id")
	raw, err := base64.RawStdEncoding.DecodeString(id)
	if err != nil || id == base64.RawStdEncoding.EncodeToString([]byte("e:")) || len(raw) < 1+len("fixture-verification-token")+16 {
		t.Fatalf("transaction ID %q (%d bytes, %v)", id, len(raw), err)
	}
}

// A cookie X sets on a read, a rotated ct0 here, goes with the next read,
// in the cookie and the CSRF token alike; a sign-in that saved other cookies
// starts again from those.
func TestXReadKeepsTheCookiesXSets(t *testing.T) {
	site := xRead(t, func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: "ct0", Value: "fixture-rotated", Path: "/"})
		w.WriteHeader(http.StatusOK)
	})
	login := xReadLogin(xReadCookies, nil, nil)
	for range 2 {
		if _, err := (X{}).ReadPage(context.Background(), login, xTypeahead); err != nil {
			t.Fatal(err)
		}
	}
	if got := site.seen[1].Header.Get("X-Csrf-Token"); got != "fixture-rotated" {
		t.Fatalf("CSRF token %q", got)
	}
	if c, err := site.seen[1].Cookie("ct0"); err != nil || c.Value != "fixture-rotated" {
		t.Fatalf("cookie %v", site.seen[1].Header.Get("Cookie"))
	}
	again := xReadLogin("auth_token=fixture-auth-2; ct0=fixture-csrf-2", nil, nil)
	if _, err := (X{}).ReadPage(context.Background(), again, xTypeahead); err != nil {
		t.Fatal(err)
	}
	if got := site.seen[2].Header.Get("X-Csrf-Token"); got != "fixture-csrf-2" {
		t.Fatalf("after a new sign-in, CSRF token %q", got)
	}
}

// The cookie and the CSRF token carry one ct0 while other answers rotate it.
func TestXHeadersCarryOneCt0(t *testing.T) {
	c := xcookies.NewCookiesFromString(xReadCookies)
	s := &xSession{cookies: c}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				c.Set(xcookies.XCt0, strconv.Itoa(i))
			}
		}
	}()
	defer func() { close(stop); <-done }()
	for range 5000 {
		h := s.apiHeaders(http.MethodGet, xSite+"/fixture", "fixture", xSite+"/")
		got, err := (&http.Request{Header: h}).Cookie("ct0")
		if err != nil || got.Value != h.Get("X-Csrf-Token") {
			t.Fatalf("cookie %v, CSRF token %q", got, h.Get("X-Csrf-Token"))
		}
	}
}

// Each account sends the feature values its own page gives, never another
// account's kept from an earlier read.
func TestXReadKeepsFeaturesPerAccount(t *testing.T) {
	site := xReadWith(t, answerStatus(http.StatusOK), map[string]http.HandlerFunc{"/home": func(w http.ResponseWriter, r *http.Request) {
		page := xHomePage
		if c, err := r.Cookie("auth_token"); err == nil && c.Value == "fixture-auth-b" {
			page = strings.Replace(xHomePage, `"user":{"config":{"fixture_on":{"value":true}}}`, `"user":{"config":{"fixture_on":{"value":false}}}`, 1)
		}
		_, _ = w.Write([]byte(page))
	}})
	a := xReadLoginAs("5550000001", xReadCookies, nil, nil)
	b := xReadLoginAs("5550000002", "auth_token=fixture-auth-b; ct0=fixture-csrf-b", nil, nil)
	for _, login := range []*bridgev2.UserLogin{a, b} {
		if _, err := (X{}).ReadPage(context.Background(), login, xByName); err != nil {
			t.Fatal(err)
		}
	}
	api := site.apiSeen()
	on := func(r *http.Request) bool {
		var f map[string]bool
		_ = json.Unmarshal([]byte(r.URL.Query().Get("features")), &f)
		return f["fixture_on"]
	}
	if len(api) != 2 || !on(api[0]) || on(api[1]) {
		t.Fatalf("features: first %v, second %v", on(api[0]), on(api[1]))
	}
}

// A GraphQL read finds the operation's query ID and features in X's own
// client script, a chunk of it when the main script lacks it, reads the
// script without X's cookies, and keeps what it found until X refuses the ID.
func TestXReadFindsQueryIDsInXsClientScript(t *testing.T) {
	status := http.StatusOK
	site := xRead(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"data":{}}`))
	})
	login := xReadLogin(xReadCookies, nil, nil)
	if _, err := (X{}).ReadPage(context.Background(), login, xByName); err != nil {
		t.Fatal(err)
	}
	api := site.apiSeen()
	if len(api) != 1 || api[0].URL.Path != "/i/api/graphql/ByNameId0001/UserByScreenName" {
		t.Fatalf("read %v", site.seen)
	}
	q := api[0].URL.Query()
	var features map[string]bool
	if q.Get("variables") != `{"screen_name":"fixture"}` || json.Unmarshal([]byte(q.Get("features")), &features) != nil {
		t.Fatalf("query %v", q)
	}
	if !features["fixture_on"] || features["fixture_off"] || len(features) != 2 {
		t.Errorf("features %v", features)
	}
	for _, r := range site.seen {
		if strings.HasSuffix(r.URL.Path, ".js") && r.Header.Get("Cookie") != "" {
			t.Errorf("%s was sent X's cookies", r.URL.Path)
		}
		if r.URL.Path == "/home" && r.Header.Get("Cookie") == "" {
			t.Error("X's page was read signed out")
		}
	}

	// FollowersYouKnow isn't in the main script, so its chunk is read.
	if _, err := (X{}).ReadPage(context.Background(), login, xYouKnow); err != nil {
		t.Fatal(err)
	}
	if api := site.apiSeen(); api[len(api)-1].URL.Path != "/i/api/graphql/YouKnowId001/FollowersYouKnow" {
		t.Fatalf("read %s", api[len(api)-1].URL.Path)
	}

	// The IDs are kept: another read reads no page.
	pages := func() int {
		n := 0
		for _, r := range site.seen {
			if r.URL.Path == "/home" {
				n++
			}
		}
		return n
	}
	before := pages()
	if _, err := (X{}).ReadPage(context.Background(), login, xByName); err != nil || pages() != before {
		t.Fatalf("%v, %d page reads, want %d", err, pages(), before)
	}
	// A 404 hands the answer back and drops them, so the next read reads the
	// script again.
	status = http.StatusNotFound
	if page, err := (X{}).ReadPage(context.Background(), login, xByName); err != nil || page.Status != http.StatusNotFound {
		t.Fatalf("%+v %v", page, err)
	}
	status = http.StatusOK
	if _, err := (X{}).ReadPage(context.Background(), login, xByName); err != nil || pages() != before+1 {
		t.Fatalf("%v, %d page reads, want %d", err, pages(), before+1)
	}
}

// A script that names no query for the operation fails the read; X's API
// hears nothing.
func TestXReadFailsWithNoQueryID(t *testing.T) {
	xMainOnly := xMainJS[:strings.Index(xMainJS, ";{51:")]
	site := xReadWith(t, answerStatus(http.StatusOK), map[string]http.HandlerFunc{xMainPath: answerBody(xMainOnly)})
	_, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xYouKnow)
	var pe *protocol.Error
	if err == nil || errors.As(err, &pe) {
		t.Fatalf("answered %v, want a failed read", err)
	}
	if len(site.apiSeen()) != 0 {
		t.Fatalf("X's API was asked %d times", len(site.apiSeen()))
	}
}

// What isn't a page comes back as the refusal Companion rests the Network
// on, and a redirect is never followed.
func TestXReadRefusals(t *testing.T) {
	forbidden := func(code int) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"errors":[{"code":` + strconv.Itoa(code) + `,"message":"fixture"}]}`))
		}
	}
	cases := []struct {
		name   string
		answer http.HandlerFunc
		code   string
	}{
		{"locked account", redirectTo("/account/access"), protocol.CodeCheckpoint},
		{"suspended", redirectTo("/account/suspended"), protocol.CodeCheckpoint},
		{"sign-in", redirectTo("/i/flow/login?redirect_after_login=%2Fhome"), protocol.CodeNotSignedIn},
		{"old sign-in", redirectTo("/login"), protocol.CodeNotSignedIn},
		{"logout", redirectTo("/logout"), protocol.CodeNotSignedIn},
		{"front page", redirectTo("/"), protocol.CodeNotSignedIn},
		{"another site", redirectTo("https://elsewhere.invalid/x"), protocol.CodeNotSignedIn},
		{"revoked token", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Add("Set-Cookie", "auth_token=; Max-Age=0; Path=/")
			w.WriteHeader(http.StatusOK)
		}, protocol.CodeCookiesRejected},
		{"401", answerStatus(http.StatusUnauthorized), protocol.CodeCookiesRejected},
		{"403 bad session", forbidden(32), protocol.CodeCookiesRejected},
		{"403 expired token", forbidden(89), protocol.CodeCookiesRejected},
		{"403 csrf", forbidden(353), protocol.CodeCookiesRejected},
		{"403 locked", forbidden(326), protocol.CodeCheckpoint},
		{"403 bare", answerStatus(http.StatusForbidden), protocol.CodeCheckpoint},
		{"429", answerStatus(http.StatusTooManyRequests), protocol.CodeRateLimited},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			site := xRead(t, c.answer)
			_, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xTypeahead)
			var pe *protocol.Error
			if !errors.As(err, &pe) || pe.Code != c.code {
				t.Fatalf("answered %v, want %s", err, c.code)
			}
			if len(site.seen) != 1 {
				t.Fatalf("%d requests, want 1: a redirect was followed", len(site.seen))
			}
		})
	}
	// The signed-in page the query IDs come from refuses the same way.
	xReadWith(t, answerStatus(http.StatusOK), map[string]http.HandlerFunc{"/home": redirectTo("/i/flow/login")})
	_, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xByName)
	var pe *protocol.Error
	if !errors.As(err, &pe) || pe.Code != protocol.CodeNotSignedIn {
		t.Fatalf("answered %v", err)
	}
	// Another redirect, a profile whose name holds "login" included, or a
	// 404, is a page Companion reads for itself.
	for _, answer := range []http.HandlerFunc{redirectTo("/fixture_login"), redirectTo("/i/api/1.1/search/typeahead.json?q=b"), answerStatus(http.StatusNotFound)} {
		xRead(t, answer)
		if page, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xTypeahead); err != nil || page.Status/100 != 3 && page.Status != http.StatusNotFound {
			t.Fatalf("%+v %v", page, err)
		}
	}
}

// A body past the cap is too_large, and a login without both auth_token and
// ct0 reads nothing.
func TestXReadLimits(t *testing.T) {
	site := xRead(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("a", core.MaxReadBody+1)))
	})
	var pe *protocol.Error
	if _, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xTypeahead); !errors.As(err, &pe) || pe.Code != protocol.CodeTooLarge {
		t.Fatalf("answered %v", err)
	}
	for _, cookies := range []string{"", "ct0=fixture-csrf", "auth_token=fixture-auth"} {
		if _, err := (X{}).ReadPage(context.Background(), xReadLogin(cookies, nil, nil), xTypeahead); !errors.As(err, &pe) || pe.Code != protocol.CodeNotSignedIn {
			t.Fatalf("%q answered %v", cookies, err)
		}
	}
	if len(site.seen) != 1 {
		t.Fatalf("%d requests", len(site.seen))
	}
}

// The allowlist holds at the Session, before anything goes out: an unlisted
// path is bad_request and X hears nothing.
func TestXReadRefusesAnUnlistedPathAtTheSession(t *testing.T) {
	site := xRead(t, answerStatus(http.StatusOK))
	s := &Session{ad: X{}}
	for _, path := range []string{"/i/api/1.1/dm/inbox_initial_state.json", "/home", "/i/api/graphql/CreateTweet?variables=%7B%7D", xTypeahead + "&cursor=1"} {
		_, err := s.ReadNetwork(context.Background(), path)
		var pe *protocol.Error
		if !errors.As(err, &pe) || pe.Code != protocol.CodeBadRequest {
			t.Errorf("%s answered %v", path, err)
		}
	}
	if len(site.seen) != 0 {
		t.Fatalf("X was asked %d times", len(site.seen))
	}
}
