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

// linkedinReads are the paths Companion reads on LinkedIn, each a GET that
// changes nothing (Companion's ADR 0713):
//   - a profile by its /in/ name, for New chat's link lookup;
//   - the people search's GraphQL query, for New chat's search and for
//     mutuals (connectionOf), whose query ID LinkedIn changes with its
//     deploys, so only the query's name is fixed;
//   - the people search page, where that query ID is found again and whose
//     first results it carries;
//   - the birthdays page, which LinkedIn builds without an API to read.
var linkedinReads = []*regexp.Regexp{
	regexp.MustCompile(`^/voyager/api/identity/dash/profiles\?q=memberIdentity&`),
	regexp.MustCompile(`^/voyager/api/graphql\?(?:[^&]*&)*queryId=voyagerSearchDashClusters\.[0-9a-f]{16,64}(?:&|$)`),
	regexp.MustCompile(`^/search/results/people/(?:\?|$)`),
	regexp.MustCompile(`^/mynetwork/catch-up/birthday/?(?:\?|$)`),
}

// ReadsPath implements PageReader.
func (LinkedIn) ReadsPath(path string) bool {
	for _, re := range linkedinReads {
		if re.MatchString(path) {
			return true
		}
	}
	return false
}

// linkedinReadTimeout bounds one read, as a person's page load would end.
const linkedinReadTimeout = 30 * time.Second

// ReadPage implements PageReader. It sends the account's own cookies, from
// the jar the connector's client holds, so a cookie LinkedIn sets reaches
// both, and the same browser headers the client sends. A redirect is never
// followed.
func (LinkedIn) ReadPage(ctx context.Context, login *bridgev2.UserLogin, path string) (*core.Page, error) {
	meta, ok := login.Metadata.(*linkedin.UserLoginMetadata)
	if !ok || meta.Cookies == nil || meta.Cookies.GetCookie(linkedingo.LinkedInCookieJSESSIONID) == "" {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	ctx, cancel := context.WithTimeout(ctx, linkedinReadTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, linkedinSite+path, nil)
	if err != nil {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	req.Header = linkedinHeaders(meta, strings.HasPrefix(path, "/voyager/"))
	revoked := false
	client := &http.Client{
		Jar: meta.Cookies,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	for _, c := range resp.Cookies() {
		if c.Name == "li_at" && (c.Value == "delete me" || (!c.Expires.IsZero() && c.Expires.Before(time.Now()))) {
			revoked = true
		}
	}
	if code := linkedinRefusal(resp, revoked); code != "" {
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
// revoked token, a redirect to a sign-in or security page, a session LinkedIn
// no longer takes, or a rate limit. "" for a page Companion reads.
func linkedinRefusal(resp *http.Response, revoked bool) string {
	if revoked {
		return protocol.CodeCookiesRejected
	}
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return protocol.CodeCookiesRejected
	case http.StatusTooManyRequests, 999:
		// 999 is LinkedIn's answer to traffic it reads as automated.
		return protocol.CodeRateLimited
	}
	if resp.StatusCode/100 == 3 {
		if to, err := resp.Location(); err == nil {
			return linkedinRedirect(to)
		}
	}
	return ""
}

// linkedinRedirect names the refusal a redirect to u means, as Companion's
// window reader read the page it landed on (mutuals-pages.ts blockedBy).
func linkedinRedirect(u *url.URL) string {
	path := strings.ToLower(u.Path)
	switch {
	case strings.Contains(path, "/checkpoint") || strings.Contains(path, "/challenge") || strings.HasPrefix(path, "/account/access"):
		return protocol.CodeCheckpoint
	case strings.HasPrefix(path, "/authwall") || strings.HasPrefix(path, "/login") || strings.HasPrefix(path, "/uas/login") || strings.HasPrefix(path, "/signup"):
		return protocol.CodeNotSignedIn
	}
	return ""
}
