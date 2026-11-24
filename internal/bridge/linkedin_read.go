package bridge

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	linkedin "go.mau.fi/mautrix-linkedin/pkg/connector"
	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
	"maunium.net/go/mautrix/bridgev2"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// linkedinSite is where LinkedIn's reads go. Tests point it at their own
// server.
var linkedinSite = "https://www.linkedin.com"

// saveLogin writes the login's metadata, its cookie jar with it, to the
// bridge's database. Tests replace it.
var saveLogin = func(ctx context.Context, login *bridgev2.UserLogin) error { return login.Save(ctx) }

// linkedinSearchQuery is the people search's GraphQL query. LinkedIn changes
// the hash after the name with its deploys, so only the name is fixed.
var linkedinSearchQuery = regexp.MustCompile(`^voyagerSearchDashClusters\.[0-9a-f]{16,64}$`)

// linkedinReads are the paths Companion reads on LinkedIn, each a GET that
// changes nothing (Companion's ADR 0713), by the exact path and a check of
// the query that picks what is read:
//   - a profile by its /in/ name, for New chat's link lookup;
//   - the people search's GraphQL query, for New chat's search and for
//     mutuals (connectionOf);
//   - the people search page, where the query's hash is found again and
//     whose first results it carries;
//   - the birthdays page, which LinkedIn builds without an API to read.
//
// A selector given twice is refused, so which read LinkedIn answers never
// rests on how it treats a repeated parameter.
var linkedinReads = map[string]func(url.Values) bool{
	"/voyager/api/identity/dash/profiles": func(q url.Values) bool {
		return one(q, "q") == "memberIdentity" && one(q, "memberIdentity") != ""
	},
	"/voyager/api/graphql": func(q url.Values) bool {
		return linkedinSearchQuery.MatchString(one(q, "queryId"))
	},
	"/search/results/people/":       func(url.Values) bool { return true },
	"/mynetwork/catch-up/birthday/": func(url.Values) bool { return true },
	"/mynetwork/catch-up/birthday":  func(url.Values) bool { return true },
}

// one is the query's only value for key, or "" when it has none or several.
func one(q url.Values, key string) string {
	if len(q[key]) != 1 {
		return ""
	}
	return q[key][0]
}

// ReadsPath implements PageReader. The path before "?" must be one listed,
// as written: no escapes and no dot segments.
func (LinkedIn) ReadsPath(path string) bool {
	p, raw, _ := strings.Cut(path, "?")
	listed, ok := linkedinReads[p]
	if !ok {
		return false
	}
	q, err := url.ParseQuery(raw)
	return err == nil && listed(q)
}

// linkedinReadTimeout bounds one read, as a person's page load would end.
const linkedinReadTimeout = 30 * time.Second

// ReadPage implements PageReader. It sends the account's own cookies, from
// the jar the connector's client holds, so a cookie LinkedIn sets reaches
// both, and the same browser headers the client sends. A redirect is never
// followed. A read that changed the session's own cookies saves the login,
// so a restart keeps what LinkedIn last gave.
func (LinkedIn) ReadPage(ctx context.Context, login *bridgev2.UserLogin, path string) (*core.Page, error) {
	meta, ok := login.Metadata.(*linkedin.UserLoginMetadata)
	if !ok || meta.Cookies == nil || meta.Cookies.GetCookie("li_at") == "" || meta.Cookies.GetCookie(linkedingo.LinkedInCookieJSESSIONID) == "" {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	ctx, cancel := context.WithTimeout(ctx, linkedinReadTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, linkedinSite+path, nil)
	if err != nil {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	req.Header = linkedinHeaders(meta, strings.HasPrefix(path, "/voyager/"))
	jar := newReadJar(meta.Cookies)
	client := &http.Client{
		Jar: jar,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if jar.changed {
		if err := saveLogin(context.WithoutCancel(ctx), login); err != nil {
			login.Log.Warn().Err(err).Msg("couldn't save LinkedIn's new cookies after a read")
		}
	}
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if code := linkedinRefusal(resp, time.Now()); code != "" {
		return nil, protocol.Err(code)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, core.MaxReadBody+1))
	if err != nil {
		return nil, err
	}
	if len(body) > core.MaxReadBody {
		return nil, protocol.Err(protocol.CodeTooLarge)
	}
	return &core.Page{Status: resp.StatusCode, Type: resp.Header.Get("Content-Type"), Body: string(body)}, nil
}

// readJar is the account's jar as one read uses it.
//
// The connector's Clear swaps in a new jar when LinkedIn invalidates the
// token, so the read holds the jar it started with, and a cookie answered
// after a Clear is dropped rather than put back into the cleared one. (The
// swap itself is unsynchronized in linkedingo, as it is for the connector's
// own client; this narrows the window, it can't close it.)
//
// A cookie LinkedIn sets is kept host-only, as the jar is saved and loaded,
// so a Set-Cookie with a Domain replaces the one cookie of that name rather
// than standing beside it with GetCookie still finding the old one first.
type readJar struct {
	shared  *linkedingo.StringCookieJar
	inner   http.CookieJar
	changed bool
}

func newReadJar(shared *linkedingo.StringCookieJar) *readJar {
	return &readJar{shared: shared, inner: shared.CookieJar}
}

func (j *readJar) Cookies(u *url.URL) []*http.Cookie { return j.inner.Cookies(u) }

// sessionCookies are the cookies the session stands on: the token, and the
// one the CSRF token is read from.
var sessionCookies = []string{"li_at", linkedingo.LinkedInCookieJSESSIONID}

func (j *readJar) SetCookies(u *url.URL, cookies []*http.Cookie) {
	if j.shared.CookieJar != j.inner {
		return
	}
	before := j.session(u)
	kept := make([]*http.Cookie, 0, len(cookies))
	for _, c := range cookies {
		hostOnly := *c
		hostOnly.Domain = ""
		kept = append(kept, &hostOnly)
	}
	j.inner.SetCookies(u, kept)
	if j.session(u) != before {
		j.changed = true
	}
}

// session is the session's cookies as the jar sends them to u, in order.
func (j *readJar) session(u *url.URL) string {
	var b strings.Builder
	for _, c := range j.inner.Cookies(u) {
		for _, name := range sessionCookies {
			if c.Name == name {
				b.WriteString(c.Name + "=" + c.Value + "\x00")
			}
		}
	}
	return b.String()
}

// linkedinHeaders are the client's browser headers, the ones the account
// signed in with, else linkedingo's own, plus an API call's or a page load's.
func linkedinHeaders(meta *linkedin.UserLoginMetadata, api bool) http.Header {
	h := http.Header{
		"User-Agent":         {linkedingo.UserAgent},
		"Sec-Ch-Ua":          {linkedingo.SecCHUserAgent},
		"Sec-Ch-Ua-Platform": {linkedingo.SecCHPlatform},
		"Sec-Ch-Ua-Mobile":   {linkedingo.SecCHMobile},
	}
	if meta.BrowserHeaders.Get("User-Agent") != "" {
		h = meta.BrowserHeaders.Clone()
	}
	h.Set("Accept-Language", "en-US,en;q=0.9")
	if api {
		h.Set("Accept", "application/vnd.linkedin.normalized+json+2.1")
		h.Set("Csrf-Token", strings.Trim(meta.Cookies.GetCookie(linkedingo.LinkedInCookieJSESSIONID), `"`))
		h.Set("X-Restli-Protocol-Version", "2.0.0")
		h.Set("Referer", linkedinSite+"/search/results/people/")
		if meta.XLITrack != "" {
			h.Set("X-Li-Track", meta.XLITrack)
		}
		h.Set("Sec-Fetch-Dest", "empty")
		h.Set("Sec-Fetch-Mode", "cors")
		h.Set("Sec-Fetch-Site", "same-origin")
		return h
	}
	h.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8")
	h.Set("Sec-Fetch-Dest", "document")
	h.Set("Sec-Fetch-Mode", "navigate")
	h.Set("Sec-Fetch-Site", "same-origin")
	h.Set("Upgrade-Insecure-Requests", "1")
	return h
}

// linkedinRefusal is the refusal code for an answer that is no page: a
// revoked token, a block, a redirect to a sign-in or security page, a session
// LinkedIn no longer takes, or a rate limit. "" for a page Companion reads.
func linkedinRefusal(resp *http.Response, now time.Time) string {
	for _, c := range resp.Cookies() {
		if c.Name == "li_at" && cookieDeleted(c, now) {
			return protocol.CodeCookiesRejected
		}
	}
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return protocol.CodeCookiesRejected
	case http.StatusForbidden, 999:
		// The connector reads both as LinkedIn blocking the account until a
		// person clears a check (wrapLinkedInLoginError, ErrLoginBlocked); 999
		// is its answer to traffic it reads as automated.
		return protocol.CodeCheckpoint
	case http.StatusTooManyRequests:
		return protocol.CodeRateLimited
	}
	if resp.StatusCode/100 == 3 {
		if to, err := resp.Location(); err == nil {
			return linkedinRedirect(to)
		}
	}
	return ""
}

// cookieDeleted reports whether a Set-Cookie removes the cookie: LinkedIn's
// "delete me", a Max-Age of 0 or less, or with no Max-Age an Expires gone by.
func cookieDeleted(c *http.Cookie, now time.Time) bool {
	switch {
	case c.Value == "delete me" || c.MaxAge < 0:
		return true
	case c.MaxAge > 0:
		return false
	}
	return !c.Expires.IsZero() && c.Expires.Before(now)
}

var (
	securityPage = regexp.MustCompile(`(?:^|/)(?:checkpoint|challenge)(?:/|$)`)
	signInPage   = regexp.MustCompile(`^/(?:uas/)?login(?:/|$)`)
)

// linkedinRedirect names the refusal a redirect to u means, as Companion's
// window reader read the page it landed on (mutuals-pages.ts blockedBy and
// offPage): a security check by whole path segments, a sign-in page, and
// LinkedIn's front page or another site, which is where it sends the signed
// out.
func linkedinRedirect(u *url.URL) string {
	path := strings.ToLower(u.Path)
	switch {
	case !onLinkedIn(u.Hostname()):
		return protocol.CodeNotSignedIn
	case securityPage.MatchString(path) || strings.HasPrefix(path, "/account/access"):
		return protocol.CodeCheckpoint
	case path == "" || path == "/" || signInPage.MatchString(path) || strings.HasPrefix(path, "/authwall") || strings.HasPrefix(path, "/signup"):
		return protocol.CodeNotSignedIn
	}
	return ""
}

func onLinkedIn(host string) bool {
	host = strings.ToLower(host)
	if site, err := url.Parse(linkedinSite); err == nil && host == strings.ToLower(site.Hostname()) {
		return true
	}
	return host == "linkedin.com" || strings.HasSuffix(host, ".linkedin.com")
}
