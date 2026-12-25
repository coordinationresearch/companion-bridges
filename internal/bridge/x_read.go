package bridge

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/imroc/req/v3"
	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	xcookies "go.mau.fi/mautrix-twitter/pkg/twittermeow/cookies"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// xSite is where X's reads go, and xScriptSite where X's client scripts
// come from. Tests point both at their own server.
var (
	xSite       = "https://x.com"
	xScriptSite = "https://abs.twimg.com"
)

// xTransport is the TLS stack the connector's own client uses (twittermeow's
// NewClient: req's Chrome impersonation, no HTTP/3), so X sees one client.
// Tests replace it.
var xTransport = sync.OnceValue(func() http.RoundTripper {
	return req.NewClient().ImpersonateChrome().DisableHTTP3().GetTransport()
})

// xOperations are the GraphQL queries Companion reads, by operation name:
// one user by username, for New chat's exact-username lookup and the user ID
// mutuals take; the followers of a user whom the account follows (X's
// "Followers you know"), for Read mutuals; and the accounts a user follows,
// for Read mutuals' whole following lists (Companion's ADR 0773). Each has
// the word its failed steps start with (xFailed).
var xOperations = map[string]string{"UserByScreenName": "x_user", "FollowersYouKnow": "x_mutuals_page", "Following": "x_following_page"}

// The words the other steps of a read start with: the people typeahead, and
// the signed-in page, main script and chunks the query IDs are read from.
const (
	xStepSearch = "x_search"
	xStepHome   = "x_home_page"
	xStepScript = "x_main_script"
	xStepChunk  = "x_chunk"
)

// xFailed is err at one step of a read. The word it prints is the step and
// why, both fixed in this file: "x_following_page" and "http_403". Neither
// may hold anything X sent but an HTTP status.
func xFailed(step, why string, err error) error {
	return &core.StepError{Step: step + "_" + why, Err: err}
}

// xHTTP is why for an answer's status.
func xHTTP(status int) string { return fmt.Sprintf("http_%d", status) }

// xCut is why for a request or a body that broke off: "dns", "timeout", or
// other for anything else.
func xCut(err error, other string) string {
	var dns *net.DNSError
	var late net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &late) && late.Timeout():
		return "timeout"
	case errors.As(err, &dns):
		return "dns"
	}
	return other
}

// xReads are the paths Companion reads on X, each a GET that changes nothing
// (Companion's ADR 0713):
//   - the people typeahead the connector's own search uses, for New chat's
//     search, users only;
//   - each operation in xOperations, named without its query ID, which X
//     changes as it ships its client. The program adds the ID and the
//     features the operation asks for, read from X's own client script
//     (xQueries), so Companion gives only `variables`.
var xReads = map[string]func(url.Values) bool{
	"/i/api/1.1/search/typeahead.json": func(q url.Values) bool {
		for key := range q {
			if key != "q" && key != "result_type" && key != "src" {
				return false
			}
		}
		words := one(q, "q")
		return words != "" && len(words) <= 100 && one(q, "result_type") == "users"
	},
}

func init() {
	for op := range xOperations {
		xReads[xGraphQLPrefix+op] = func(q url.Values) bool {
			if len(q) != 1 {
				return false
			}
			var vars map[string]any
			return json.Unmarshal([]byte(one(q, "variables")), &vars) == nil && vars != nil
		}
	}
}

const xGraphQLPrefix = "/i/api/graphql/"

// ReadsPath implements PageReader. The path before "?" must be one listed,
// as written.
func (X) ReadsPath(path string) bool {
	p, raw, _ := strings.Cut(path, "?")
	listed, ok := xReads[p]
	if !ok {
		return false
	}
	q, err := url.ParseQuery(raw)
	return err == nil && listed(q)
}

// xReadTimeout bounds each request of a read.
const xReadTimeout = 30 * time.Second

// xSession is what a read sends as the account: its cookies, the browser
// fingerprint it signed in with, and the session tokens the connector
// cached. The connector keeps its twittermeow client unexported, so the
// read takes the same values from the login's metadata, which the connector
// loads its client from.
type xSession struct {
	cookies *xcookies.Cookies
	browser twittermeow.BrowserHeaders
	session *twittermeow.CachedSession
}

// xLive is each login's cookies as X last set them on a read. The connector
// keeps its live cookies in its unexported client and saves only the ones it
// signed in with (saveUserLoginState saves the session alone), so a read
// starts from those and keeps every cookie X sets on its own answers, a
// rotated ct0 included, for the next read. A sign-in that saves other
// cookies starts the copy again. Tests replace it.
var xLive = &sync.Map{}

type xLiveCookies struct {
	seed    string
	cookies *xcookies.Cookies
}

func xCookiesOf(id networkid.UserLoginID, seed string) *xcookies.Cookies {
	if v, ok := xLive.Load(id); ok && v.(*xLiveCookies).seed == seed {
		return v.(*xLiveCookies).cookies
	}
	l := &xLiveCookies{seed: seed, cookies: xcookies.NewCookiesFromString(seed)}
	v, _ := xLive.LoadOrStore(id, l)
	if v.(*xLiveCookies).seed != seed {
		xLive.Store(id, l)
		return l.cookies
	}
	return v.(*xLiveCookies).cookies
}

func xSessionOf(login *bridgev2.UserLogin) (*xSession, error) {
	meta, ok := login.Metadata.(*twitter.UserLoginMetadata)
	if !ok || meta.Cookies == "" {
		return nil, xFailed("x_session", "no_cookies", protocol.Err(protocol.CodeNotSignedIn))
	}
	c := xCookiesOf(login.ID, meta.Cookies)
	if c.IsCookieEmpty(xcookies.XAuthToken) || c.IsCookieEmpty(xcookies.XCt0) {
		return nil, xFailed("x_session", "no_cookies", protocol.Err(protocol.CodeNotSignedIn))
	}
	s := &xSession{cookies: c, session: meta.Session}
	if meta.BrowserHeaders != nil {
		s.browser = *meta.BrowserHeaders
	}
	return s, nil
}

// base is twittermeow's own base headers with the browser the account signed
// in with (Client.GetBaseHeaders).
func (s *xSession) base() http.Header {
	h := twittermeow.BaseHeaders.Clone()
	if s.browser.UserAgent == "" {
		return h
	}
	h.Set("User-Agent", s.browser.UserAgent)
	for name, value := range map[string]string{"Sec-Ch-Ua": s.browser.SecCHUserAgent, "Sec-Ch-Ua-Platform": s.browser.SecCHPlatform, "Sec-Ch-Ua-Mobile": s.browser.SecCHMobile} {
		if value == "" {
			h.Del(name)
		} else {
			h.Set(name, value)
		}
	}
	return h
}

// apiHeaders are an API call's, as twittermeow's makeAPIRequest sends them:
// the bearer, the CSRF token from ct0, X's own headers and a client
// transaction ID signed with the session's tokens.
func (s *xSession) apiHeaders(method, target, bearer, referer string) http.Header {
	h := s.base()
	// One copy gives both headers, since another answer can rotate ct0
	// between two reads of the live cookies.
	sent := xcookies.NewCookies(s.cookies.Map())
	h.Set("Cookie", sent.String())
	h.Set("Authorization", bearer)
	h.Set("X-Csrf-Token", sent.Get(xcookies.XCt0))
	h.Set("X-Twitter-Auth-Type", "OAuth2Session")
	h.Set("X-Twitter-Active-User", "yes")
	h.Set("X-Twitter-Client-Language", "en")
	h.Set("Accept", "*/*")
	h.Set("Sec-Fetch-Dest", "empty")
	h.Set("Sec-Fetch-Mode", "cors")
	h.Set("Sec-Fetch-Site", "same-origin")
	h.Set("Referer", referer)
	id := base64.RawStdEncoding.EncodeToString([]byte("e:"))
	if s.session != nil {
		if s.session.ClientUUID != "" {
			h.Set("X-Client-Uuid", s.session.ClientUUID)
		}
		if signed, err := crypto.SignTransaction(s.session.AnimationToken, s.session.VerificationToken, target, method); err == nil {
			id = signed
		}
	}
	h.Set("X-Client-Transaction-Id", id)
	return h
}

// pageHeaders are a page load's, as twittermeow's loadPage sends them.
func (s *xSession) pageHeaders() http.Header {
	h := s.base()
	h.Set("Cookie", s.cookies.String())
	h.Set("Upgrade-Insecure-Requests", "1")
	h.Set("Sec-Fetch-Site", "none")
	h.Set("Sec-Fetch-User", "?1")
	h.Set("Sec-Fetch-Dest", "document")
	h.Set("Sec-Fetch-Mode", "navigate")
	return h
}

// scriptHeaders are a client script's, as twittermeow's fetchScript sends
// them: no cookies, since the script is on another site.
func (s *xSession) scriptHeaders() http.Header {
	h := s.base()
	h.Set("Accept", "*/*")
	h.Set("Sec-Fetch-Site", "cross-site")
	h.Set("Sec-Fetch-Mode", "cors")
	h.Set("Sec-Fetch-Dest", "script")
	h.Set("Origin", xSite)
	h.Set("Referer", xSite+"/")
	return h
}

// xGet makes one GET and never follows a redirect.
func xGet(ctx context.Context, target string, h http.Header) (*http.Response, error) {
	return xSend(ctx, http.MethodGet, target, nil, h)
}

// xSend makes one request, never follows a redirect, and gives the
// transport no way to replay a body it has read.
func xSend(ctx context.Context, method, target string, body []byte, h http.Header) (*http.Response, error) {
	var content io.Reader
	if body != nil {
		content = bytes.NewReader(body)
	}
	r, err := http.NewRequestWithContext(ctx, method, target, content)
	if err != nil {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	r.GetBody = nil
	r.Header = h
	client := &http.Client{Transport: xTransport(), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return client.Do(r)
}

// ReadPage implements PageReader: one GET on X with the account's own
// session. A GraphQL read gets the operation's current query ID and its
// features first (xQueries). A redirect is never followed. Every failure is
// a core.StepError, and a page Companion can't use carries its FailedStep.
func (X) ReadPage(ctx context.Context, login *bridgev2.UserLogin, path string) (*core.Page, error) {
	s, err := xSessionOf(login)
	if err != nil {
		return nil, err
	}
	p, raw, _ := strings.Cut(path, "?")
	target, referer := xSite+path, xSite+"/messages/compose"
	bearer := twittermeow.BearerToken
	op := strings.TrimPrefix(p, xGraphQLPrefix)
	step, graphql := xOperations[op]
	if !graphql {
		step = xStepSearch
	}
	if graphql {
		q, err := xQueries.get(ctx, string(login.ID), s, op)
		if err != nil {
			if errors.Is(err, errNoQuery) {
				login.Log.Warn().Str("operation", op).Msg("X's client script names no query for a read")
			}
			return nil, err
		}
		vars, _ := url.ParseQuery(raw)
		target = fmt.Sprintf("%s%s%s/%s?variables=%s&features=%s", xSite, xGraphQLPrefix, q.id, op, url.QueryEscape(one(vars, "variables")), url.QueryEscape(q.features))
		referer = xSite + "/"
		bearer = q.bearer
	}
	ctx, cancel := context.WithTimeout(ctx, xReadTimeout)
	defer cancel()
	resp, err := xGet(ctx, target, s.apiHeaders(http.MethodGet, target, bearer, referer))
	if err != nil {
		return nil, xFailed(step, xCut(err, "no_answer"), err)
	}
	defer resp.Body.Close()
	s.cookies.UpdateFromResponse(resp)
	if why, err := xRefusal(ctx, resp, time.Now()); err != nil {
		return nil, xFailed(step, why, err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, core.MaxReadBody+1))
	if err != nil {
		return nil, xFailed(step, xCut(err, "body_cut"), err)
	}
	if len(body) > core.MaxReadBody {
		return nil, xFailed(step, "too_large", protocol.Err(protocol.CodeTooLarge))
	}
	// A query ID X no longer knows, or features it now asks for, answer 404
	// or 400: the next read reads the client script again.
	if graphql && (resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusBadRequest) {
		xQueries.drop(string(login.ID))
	}
	page := &core.Page{Status: resp.StatusCode, Type: resp.Header.Get("Content-Type"), Body: string(body)}
	if why := xUnusable(resp.StatusCode, body, graphql); why != "" {
		page.FailedStep = step + "_" + why
	}
	return page, nil
}

// xUnusable is why Companion can't use an answer it is still handed, by the
// rule its own reader has (bridge-x-reads.ts askX): a status past 2xx, a body
// that is no JSON, or GraphQL errors with no data. "" for one it reads.
func xUnusable(status int, body []byte, graphql bool) string {
	if status/100 != 2 {
		return xHTTP(status)
	}
	if !json.Valid(body) {
		return "not_json"
	}
	var answer struct {
		Errors []json.RawMessage `json:"errors"`
		Data   json.RawMessage   `json:"data"`
	}
	if graphql && json.Unmarshal(body, &answer) == nil && len(answer.Errors) > 0 && (len(answer.Data) == 0 || string(answer.Data) == "null") {
		return "graphql_errors"
	}
	return ""
}

// xErrorCodes are X's own error codes in a refusal's body.
type xErrorCodes struct {
	Errors []struct {
		Code int `json:"code"`
	} `json:"errors"`
}

// xRefusal is the refusal, as its protocol error, for an answer that is no
// page: a deleted auth_token, a session X no longer takes, a locked or
// suspended account, a redirect to a sign-in or security page, or a rate
// limit. nil for a page Companion reads. A stop while a 403's body is read is
// the cancellation instead. why is what a failed step's word ends with
// (xFailed).
func xRefusal(ctx context.Context, resp *http.Response, now time.Time) (why string, err error) {
	for _, c := range resp.Cookies() {
		if c.Name == string(xcookies.XAuthToken) && cookieDeleted(c, now) {
			return "token_deleted", protocol.Err(protocol.CodeCookiesRejected)
		}
	}
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return xHTTP(resp.StatusCode), protocol.Err(protocol.CodeCookiesRejected)
	case http.StatusForbidden:
		return xForbidden(ctx, resp)
	case http.StatusTooManyRequests:
		return "rate_limited", protocol.Err(protocol.CodeRateLimited)
	}
	if resp.StatusCode/100 == 3 {
		if to, err := resp.Location(); err == nil {
			switch code := xRedirect(to); code {
			case protocol.CodeCheckpoint:
				return "to_checkpoint", protocol.Err(code)
			case protocol.CodeNotSignedIn:
				return "to_sign_in", protocol.Err(code)
			}
		}
	}
	return "", nil
}

// xForbidden reads a 403 by X's own code, as twittermeow's errors do: 32
// and 89 are a session X no longer takes, 353 a CSRF token that doesn't match
// the cookie's; anything else, 326's locked account included, is a check
// only a person clears, a body X broke off included. A body the program's own
// stop cut off says nothing about the account, so that is the cancellation,
// and a body the request's deadline cut off is a timeout, not a check. why is
// what a failed step's word ends with (xFailed).
func xForbidden(ctx context.Context, resp *http.Response) (why string, err error) {
	var codes xErrorCodes
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		return xHTTP(resp.StatusCode), ctx.Err()
	}
	if err != nil && xCut(err, "") == "timeout" {
		return "timeout", protocol.Err(protocol.CodeNetworkError)
	}
	if json.Unmarshal(body, &codes) == nil {
		for _, e := range codes.Errors {
			switch e.Code {
			case 32, 89, 353:
				return xHTTP(resp.StatusCode), protocol.Err(protocol.CodeCookiesRejected)
			}
		}
	}
	return xHTTP(resp.StatusCode), protocol.Err(protocol.CodeCheckpoint)
}

var xSignIn = regexp.MustCompile(`^/(?:i/flow/(?:login|signup)|login|logout|signup)(?:/|$)`)

// xRedirect names the refusal a redirect to u means, as Companion's window
// reader read the page it landed on (mutuals-pages.ts blockedBy and
// offPage): a security check or a locked account, a sign-in page, and X's
// front page or another site, which is where it sends the signed out.
func xRedirect(u *url.URL) string {
	path := strings.ToLower(u.Path)
	switch {
	case !onX(u.Hostname()):
		return protocol.CodeNotSignedIn
	case strings.HasPrefix(path, "/account/access") || strings.HasPrefix(path, "/account/suspended") || securityPage.MatchString(path):
		return protocol.CodeCheckpoint
	case path == "" || path == "/" || xSignIn.MatchString(path):
		return protocol.CodeNotSignedIn
	}
	return ""
}

func onX(host string) bool {
	host = strings.ToLower(host)
	if site, err := url.Parse(xSite); err == nil && host == strings.ToLower(site.Hostname()) {
		return true
	}
	return host == "x.com" || strings.HasSuffix(host, ".x.com") || host == "twitter.com" || strings.HasSuffix(host, ".twitter.com")
}

// xQuery is one GraphQL operation as X's client script names it: its
// query ID, the features it asks for with their values, and the bearer the
// script carries.
type xQuery struct{ id, features, bearer string }

// xQueryCache keeps each login's operations from X's client script for a
// day, or until X answers one with 404 or 400. It is kept per login, since
// the feature values come from that account's own page.
//
// A lookup that failed on what X answered is kept too, for xQueryRest, so
// the later reads of a sweep fail with the same word and ask X nothing.
type xQueryCache struct {
	mu      sync.Mutex
	byLogin map[string]xQueryRead
	failed  map[xQueryKey]xQueryFailure
}

type xQueryKey struct{ login, op string }

// xQueryFailure is why the last lookup gave an operation no query. cookies
// are the sign-in it read as (xCookiesOf gives a new sign-in its own), so
// signing in again looks again. at is wall-clock time, since Go's monotonic
// clock stops while the Mac sleeps.
type xQueryFailure struct {
	err     error
	cookies *xcookies.Cookies
	at      time.Time
}

type xQueryRead struct {
	ops  map[string]xQuery
	read time.Time
}

var xQueries = &xQueryCache{}

const xQueryAge = 24 * time.Hour

// xQueryRest is how long a failed lookup is kept. Companion's sweep makes
// its six X reads one to four minutes apart, and stops X for the day when
// they fail.
const xQueryRest = 30 * time.Minute

var (
	errNoQuery = errors.New("no query in X's client script")
	// errClientPage is a page or script of X's client that came back as
	// nothing the lookup reads: another status, or past xScriptMost.
	errClientPage = errors.New("x client page")
	// errClientDown is beside errClientPage when the status was a 5xx.
	errClientDown = errors.New("x client host down")
)

// xKeeps reports whether a failed lookup is kept: only one that X's own
// page or script caused. A connection that broke, a stop, and a refusal,
// which has its own code that Companion rests X on, are looked up again.
func xKeeps(err error) bool {
	return errors.Is(err, errNoQuery) || errors.Is(err, errClientPage)
}

// xKeepsChunk is xKeeps for a chunk that didn't load. A 5xx there passes
// too: the rest of the client loaded, so the chunk is likely back by the
// next read.
func xKeepsChunk(err error) bool {
	return xKeeps(err) && !errors.Is(err, errClientDown)
}

// keep keeps err as why op has no query. The caller holds mu.
func (c *xQueryCache) keep(login, op string, s *xSession, err error) {
	if c.failed == nil {
		c.failed = map[xQueryKey]xQueryFailure{}
	}
	c.failed[xQueryKey{login, op}] = xQueryFailure{err: err, cookies: s.cookies, at: time.Now().Round(0)}
}

func (c *xQueryCache) drop(login string) {
	c.mu.Lock()
	delete(c.byLogin, login)
	c.mu.Unlock()
}

func (c *xQueryCache) get(ctx context.Context, login string, s *xSession, op string) (xQuery, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// The wait for mu can be as long as another read's lookup, and a read
	// stopped by then is cancelled, whatever is kept.
	if err := ctx.Err(); err != nil {
		return xQuery{}, xFailed(xStepHome, xCut(err, "no_answer"), err)
	}
	if r, ok := c.byLogin[login]; ok && time.Since(r.read) < xQueryAge {
		if q, ok := r.ops[op]; ok {
			return q, nil
		}
	}
	if f, ok := c.failed[xQueryKey{login, op}]; ok && f.cookies == s.cookies && time.Since(f.at) < xQueryRest {
		return xQuery{}, f.err
	}
	ops, missed, err := readXQueries(ctx, s)
	if err != nil {
		if xKeeps(err) {
			for name := range xOperations {
				c.keep(login, name, s, err)
			}
		}
		return xQuery{}, err
	}
	if c.byLogin == nil {
		c.byLogin = map[string]xQueryRead{}
	}
	c.byLogin[login] = xQueryRead{ops: ops, read: time.Now()}
	for name := range xOperations {
		if _, ok := ops[name]; ok || missed != nil && !xKeepsChunk(missed) {
			delete(c.failed, xQueryKey{login, name})
		} else {
			c.keep(login, name, s, xLacks(name, missed))
		}
	}
	q, ok := ops[op]
	if !ok {
		return xQuery{}, xLacks(op, missed)
	}
	return q, nil
}

// xLacks is the failure of a lookup whose scripts name no query for op. A
// chunk that didn't load, missed, may be the one that names it.
func xLacks(op string, missed error) error {
	var se *core.StepError
	if errors.As(missed, &se) {
		return &core.StepError{Step: se.Step, Err: fmt.Errorf("%w: %w", errNoQuery, se.Err)}
	}
	return xFailed(xOperations[op], "no_query_id", errNoQuery)
}

var (
	// The client's main script, as the signed-in page names it
	// (twittermeow's mainScriptURLRegex, on X's script host only).
	xMainScript = regexp.MustCompile(`https://abs\.twimg\.com(/responsive-web/client-web/main\.[0-9A-Za-z]+\.js)`)
	// A main script named anywhere, with what its address starts with, for
	// xNoScript alone: nothing is ever fetched from it.
	xAnyMainScript = regexp.MustCompile(`(?:^|[\s"'<>()=])((?:[^\s"'<>()=]*/)?)responsive-web/client-web/main\.`)
	// A chunk of the client by name ("bundle.UserFollowers"), as the main
	// script maps names to IDs and IDs to hashes.
	xChunkName = regexp.MustCompile(`(\d+):"(bundle\.User[A-Za-z]*)"`)
	// The most chunks one read of the script looks in for an operation the
	// main script lacks.
	xChunksMost = 6
)

// xScriptMost is the longest client script read. X's main script runs to a
// few MiB; the program reads it and hands Companion nothing of it.
const xScriptMost = 16 << 20

// xPageSmall is the size under which a signed-in page is too short to be X's
// client, as a check or a notice is.
const xPageSmall = 20 << 10

// xNoScript is why a signed-in page has no main script xMainScript takes, as
// a fixed word that holds nothing of the page: the page names one on another
// host, or by a path relative to the site or the page; else the page is
// small; else it holds nothing of the client. Bare "no_script" is a page that
// names the client some other way.
func xNoScript(page string) string {
	relative := false
	for _, m := range xAnyMainScript.FindAllStringSubmatch(page, -1) {
		scheme, address, slashes := strings.Cut(m[1], "//")
		if !slashes || scheme != "" && !strings.HasSuffix(scheme, ":") {
			relative = true
			continue
		}
		// The host alone, without a port.
		if u, err := url.Parse("//" + address); err != nil || !strings.EqualFold(u.Hostname(), "abs.twimg.com") {
			return "no_script_other_host"
		}
	}
	switch {
	case relative:
		return "no_script_relative"
	case len(page) < xPageSmall:
		return "no_script_small"
	case !strings.Contains(page, "client-web"):
		return "no_script_no_client"
	}
	return "no_script"
}

// readXQueries reads X's signed-in page for its client script, and the
// script, and a chunk of it for an operation the main script lacks, for
// each operation's query ID and features. The page's own feature values
// give each feature its value, false when the page names none. missed is the
// first chunk that didn't load, or the first whose failure isn't kept
// (xKeepsChunk) when there is one. It fails only a read of an operation
// found nowhere else. A stop is err, whatever an earlier chunk missed.
func readXQueries(ctx context.Context, s *xSession) (ops map[string]xQuery, missed, err error) {
	page, err := xFetch(ctx, xStepHome, xSite+"/home", s.pageHeaders(), s.cookies)
	if err != nil {
		return nil, nil, err
	}
	m := xMainScript.FindStringSubmatch(page)
	if m == nil {
		return nil, nil, xFailed(xStepHome, xNoScript(page), errNoQuery)
	}
	main, err := xFetch(ctx, xStepScript, xScriptSite+m[1], s.scriptHeaders(), nil)
	if err != nil {
		return nil, nil, err
	}
	bearer := xBearer([]byte(main))
	ops = map[string]xQuery{}
	find := func(script string) {
		for op := range xOperations {
			if _, ok := ops[op]; ok {
				continue
			}
			if id, names, ok := xOperationIn(script, op); ok {
				ops[op] = xQuery{id: id, features: xFeatures(page, names), bearer: bearer}
			}
		}
	}
	find(main)
	for _, chunk := range xChunks(main) {
		if len(ops) == len(xOperations) {
			break
		}
		script, err := xFetch(ctx, xStepChunk, xScriptSite+chunk, s.scriptHeaders(), nil)
		if ctx.Err() != nil {
			return nil, nil, xFailed(xStepChunk, xCut(ctx.Err(), "no_answer"), ctx.Err())
		}
		if err == nil {
			find(script)
		} else if missed == nil || xKeepsChunk(missed) && !xKeepsChunk(err) {
			missed = err
		}
	}
	return ops, missed, nil
}

// xFetch GETs a script, or with keep the account's page, refused as a read
// is and keeping the cookies X sets on it. Every failure is step's.
func xFetch(ctx context.Context, step, target string, h http.Header, keep *xcookies.Cookies) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, xReadTimeout)
	defer cancel()
	resp, err := xGet(ctx, target, h)
	if err != nil {
		return "", xFailed(step, xCut(err, "no_answer"), err)
	}
	defer resp.Body.Close()
	if keep != nil {
		keep.UpdateFromResponse(resp)
		if why, err := xRefusal(ctx, resp, time.Now()); err != nil {
			return "", xFailed(step, why, err)
		}
	}
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("%w: HTTP %d", errClientPage, resp.StatusCode)
		if resp.StatusCode/100 == 5 {
			err = fmt.Errorf("%w: %w", errClientDown, err)
		}
		return "", xFailed(step, xHTTP(resp.StatusCode), err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, xScriptMost+1))
	if err != nil {
		return "", xFailed(step, xCut(err, "body_cut"), err)
	}
	// Past it is no script X serves, and no page Companion asked for, so it
	// reads as a failed read and not as too_large.
	if len(body) > xScriptMost {
		return "", xFailed(step, "too_large", fmt.Errorf("%w past %d bytes", errClientPage, xScriptMost))
	}
	return string(body), nil
}

// xOperationIn finds op in a client script: its query ID and the feature
// switches its metadata lists, which X asks every call to send.
func xOperationIn(script, op string) (string, []string, bool) {
	re := regexp.MustCompile(`queryId:"([A-Za-z0-9_-]{8,64})",operationName:"` + regexp.QuoteMeta(op) + `"`)
	at := re.FindStringSubmatchIndex(script)
	if at == nil {
		return "", nil, false
	}
	id := script[at[2]:at[3]]
	rest := script[at[1]:min(len(script), at[1]+8000)]
	// The metadata belongs to this operation only up to the next one's.
	if next := strings.Index(rest, "queryId:"); next >= 0 {
		rest = rest[:next]
	}
	var names []string
	if f := regexp.MustCompile(`featureSwitches:\[([^\]]*)\]`).FindStringSubmatch(rest); f != nil {
		for _, n := range regexp.MustCompile(`"([A-Za-z0-9_]+)"`).FindAllStringSubmatch(f[1], -1) {
			names = append(names, n[1])
		}
	}
	return id, names, true
}

// xFeatures is the features JSON for names, each with the value the page's
// own feature switches give it (the user's own value, which comes after the
// default), else false.
func xFeatures(page string, names []string) string {
	features := map[string]bool{}
	for _, name := range names {
		all := regexp.MustCompile(`"`+regexp.QuoteMeta(name)+`":\{"value":(true|false)`).FindAllStringSubmatch(page, -1)
		features[name] = len(all) > 0 && all[len(all)-1][1] == "true"
	}
	out, _ := json.Marshal(features)
	return string(out)
}

// xBearer is the bearer the client script carries, as twittermeow's
// fetchAndParseMainScript picks it, else twittermeow's own.
func xBearer(script []byte) string {
	found := methods.ParseBearerToken(script)
	for _, t := range found {
		if string(t) == twittermeow.BearerToken {
			return twittermeow.BearerToken
		}
	}
	if len(found) > 0 {
		return string(found[0])
	}
	return twittermeow.BearerToken
}

// xChunks are the paths of the client's user-page chunks the main script
// names, for an operation it lacks.
func xChunks(main string) []string {
	var paths []string
	for _, m := range xChunkName.FindAllStringSubmatchIndex(main, -1) {
		if len(paths) == xChunksMost {
			break
		}
		id, name := main[m[2]:m[3]], main[m[4]:m[5]]
		hash := regexp.MustCompile(`(?:^|[,{])` + id + `:"([0-9a-f]+)"`).FindStringSubmatch(main[m[1]:])
		if hash == nil {
			continue
		}
		paths = append(paths, "/responsive-web/client-web/"+name+"."+hash[1]+"a.js")
	}
	return paths
}
