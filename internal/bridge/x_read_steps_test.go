package bridge

import (
	"context"
	"errors"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

const (
	xMainPath  = "/responsive-web/client-web/main.fixture1.js"
	xChunkPath = "/responsive-web/client-web/bundle.UserFollowers.abc123a.js"
	// A chunk that names Following, which xChunkJS lacks.
	xFollowingJS = `;e.exports={queryId:"FollowId0001",operationName:"Following",operationType:"query",metadata:{featureSwitches:[]}}`
)

func answerBody(body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }
}

// cutBody promises more than it sends, so the read of the body fails.
func cutBody(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Length", "100")
	_, _ = w.Write([]byte("fixture"))
}

// dropped closes the connection with no answer.
func dropped(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }

func deletedToken(w http.ResponseWriter, _ *http.Request) {
	w.Header().Add("Set-Cookie", "auth_token=; Max-Age=0; Path=/")
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

var stepWord = regexp.MustCompile(`^[a-z][a-z0-9_]{0,39}$`)

// wantStep checks that a read failed at step, and as code: "" is a failure
// with no code of its own, which the service answers network_error.
func wantStep(t *testing.T, err error, step, code string) {
	t.Helper()
	var se *core.StepError
	if !errors.As(err, &se) || se.Step != step {
		t.Fatalf("failed as %v, want the step %s", err, step)
	}
	if !stepWord.MatchString(se.Step) {
		t.Errorf("%q is no word the program prints", se.Step)
	}
	var pe *protocol.Error
	got := ""
	if errors.As(err, &pe) {
		got = pe.Code
	}
	if got != code {
		t.Errorf("%s answers %q, want %q", step, got, code)
	}
}

// Each way the request for a page of a list, a user or the search fails has
// its own word, and answers what it did without one.
func TestXReadNamesTheFailedRequest(t *testing.T) {
	names := map[string]http.HandlerFunc{xChunkPath: answerBody(xChunkJS + xFollowingJS)}
	for path, step := range map[string]string{xFollowing: "x_following_page", xYouKnow: "x_mutuals_page", xByName: "x_user", xTypeahead: "x_search"} {
		for _, c := range []struct {
			why    string
			answer http.HandlerFunc
			code   string
		}{
			{"http_401", answerStatus(http.StatusUnauthorized), protocol.CodeCookiesRejected},
			{"http_403", answerStatus(http.StatusForbidden), protocol.CodeCheckpoint},
			{"rate_limited", answerStatus(http.StatusTooManyRequests), protocol.CodeRateLimited},
			{"token_deleted", deletedToken, protocol.CodeCookiesRejected},
			{"to_sign_in", redirectTo("/i/flow/login"), protocol.CodeNotSignedIn},
			{"to_checkpoint", redirectTo("/account/access"), protocol.CodeCheckpoint},
			{"too_large", answerBody(strings.Repeat("a", core.MaxReadBody+1)), protocol.CodeTooLarge},
			{"body_cut", cutBody, ""},
			{"no_answer", dropped, ""},
		} {
			t.Run(step+"_"+c.why, func(t *testing.T) {
				xReadWith(t, c.answer, names)
				_, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), path)
				wantStep(t, err, step+"_"+c.why, c.code)
			})
		}
	}
}

// A page Companion is handed but can't use names its step too, and one it
// can use names none.
func TestXReadNamesAPageCompanionCantUse(t *testing.T) {
	names := map[string]http.HandlerFunc{xChunkPath: answerBody(xChunkJS + xFollowingJS)}
	for _, c := range []struct {
		name, path string
		answer     http.HandlerFunc
		step       string
	}{
		{"old query ID", xFollowing, answerStatus(http.StatusNotFound), "x_following_page_http_404"},
		{"features refused", xYouKnow, answerStatus(http.StatusBadRequest), "x_mutuals_page_http_400"},
		{"X is down", xByName, answerStatus(http.StatusServiceUnavailable), "x_user_http_503"},
		{"another redirect", xTypeahead, redirectTo("/fixture"), "x_search_http_302"},
		{"no JSON", xFollowing, answerBody("<html></html>"), "x_following_page_not_json"},
		{"errors alone", xFollowing, answerBody(`{"errors":[{"message":"fixture"}]}`), "x_following_page_graphql_errors"},
		{"errors and null data", xFollowing, answerBody(`{"errors":[{"message":"fixture"}],"data":null}`), "x_following_page_graphql_errors"},
		{"errors beside data", xFollowing, answerBody(`{"errors":[{"message":"fixture"}],"data":{"user":{}}}`), ""},
		{"a page", xFollowing, answerBody(`{"data":{}}`), ""},
		{"a search", xTypeahead, answerBody(`{"users":[]}`), ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			xReadWith(t, c.answer, names)
			page, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), c.path)
			if err != nil || page.FailedStep != c.step {
				t.Fatalf("%+v %v, want the step %q", page, err, c.step)
			}
			if c.step != "" && !stepWord.MatchString(page.FailedStep) {
				t.Errorf("%q is no word the program prints", page.FailedStep)
			}
		})
	}
}

// Each step of the query ID lookup has its own word, and X's API hears
// nothing when one fails.
func TestXReadNamesTheFailedLookupStep(t *testing.T) {
	const home = "/home"
	for _, c := range []struct {
		step, at string
		answer   http.HandlerFunc
		code     string
	}{
		{"x_home_page_http_403", home, answerStatus(http.StatusForbidden), protocol.CodeCheckpoint},
		{"x_home_page_rate_limited", home, answerStatus(http.StatusTooManyRequests), protocol.CodeRateLimited},
		{"x_home_page_token_deleted", home, deletedToken, protocol.CodeCookiesRejected},
		{"x_home_page_to_sign_in", home, redirectTo("/i/flow/login"), protocol.CodeNotSignedIn},
		{"x_home_page_to_checkpoint", home, redirectTo("/account/access"), protocol.CodeCheckpoint},
		{"x_home_page_http_302", home, redirectTo("/fixture"), ""},
		{"x_home_page_http_503", home, answerStatus(http.StatusServiceUnavailable), ""},
		{"x_home_page_body_cut", home, cutBody, ""},
		{"x_home_page_no_answer", home, dropped, ""},
		{"x_home_page_too_large", home, answerBody(strings.Repeat("a", xScriptMost+1)), ""},
		{"x_home_page_no_script_small", home, answerBody("<html></html>"), ""},
		{"x_main_script_http_404", xMainPath, answerStatus(http.StatusNotFound), ""},
		{"x_main_script_http_429", xMainPath, answerStatus(http.StatusTooManyRequests), ""},
		{"x_main_script_body_cut", xMainPath, cutBody, ""},
		{"x_main_script_no_answer", xMainPath, dropped, ""},
		{"x_main_script_too_large", xMainPath, answerBody(strings.Repeat("a", xScriptMost+1)), ""},
		{"x_chunk_http_404", xChunkPath, answerStatus(http.StatusNotFound), ""},
		{"x_chunk_no_answer", xChunkPath, dropped, ""},
		{"x_following_page_no_query_id", xChunkPath, answerBody(xChunkJS), ""},
	} {
		t.Run(c.step, func(t *testing.T) {
			site := xReadWith(t, answerStatus(http.StatusOK), map[string]http.HandlerFunc{c.at: c.answer})
			_, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xFollowing)
			wantStep(t, err, c.step, c.code)
			if n := len(site.apiSeen()); n != 0 {
				t.Errorf("X's API was asked %d times", n)
			}
		})
	}
}

// xPageOf is an invented signed-in page past xPageSmall that holds body.
func xPageOf(body string) string {
	return "<html>" + strings.Repeat("<p>fixture</p>", xPageSmall/10) + body + "</html>"
}

// A signed-in page with no main script the read takes says which way it went
// missing, and nothing is fetched from what the page named instead.
func TestXReadNamesHowTheMainScriptWentMissing(t *testing.T) {
	const script = "/responsive-web/client-web/main.fixture1.js"
	for _, c := range []struct{ name, page, step string }{
		{"another host", xPageOf(`<script src="https://cdn.example` + script + `"></script>`), "x_home_page_no_script_other_host"},
		{"another host, a small page", `<script src="https://cdn.example` + script + `"></script>`, "x_home_page_no_script_other_host"},
		{"another host, no scheme", xPageOf(`<script src="//cdn.example` + script + `"></script>`), "x_home_page_no_script_other_host"},
		{"another host, a longer path", xPageOf(`<script src="https://cdn.example/fixture` + script + `"></script>`), "x_home_page_no_script_other_host"},
		{"a host that ends as X's does", xPageOf(`<script src="https://not-abs.twimg.com` + script + `"></script>`), "x_home_page_no_script_other_host"},
		{"another host beside a relative path", xPageOf(`<script src="` + script + `"></script><link href="https://cdn.example` + script + `">`), "x_home_page_no_script_other_host"},
		{"a relative path", xPageOf(`<script src="` + script + `"></script>`), "x_home_page_no_script_relative"},
		{"a relative path, no quotes", xPageOf(`<script src=` + script + `></script>`), "x_home_page_no_script_relative"},
		{"a relative path, a small page", `<script src=".` + script + `"></script>`, "x_home_page_no_script_relative"},
		{"a path relative to the page", xPageOf(`<script src="responsive-web/client-web/main.fixture1.js"></script>`), "x_home_page_no_script_relative"},
		{"a path relative to the page, no quotes", xPageOf(`<script src=responsive-web/client-web/main.fixture1.js></script>`), "x_home_page_no_script_relative"},
		{"a relative path with an empty segment", xPageOf(`<script src="/fixture/` + script + `"></script>`), "x_home_page_no_script_relative"},
		{"another folder that ends as the client's does", xPageOf(`<script src="not-responsive-web/client-web/main.fixture1.js"></script>`), "x_home_page_no_script"},
		{"X's host with its port", xPageOf(`<script src="https://abs.twimg.com:443` + script + `"></script>`), "x_home_page_no_script"},
		{"X's host with its port, no scheme", xPageOf(`<script src="//abs.twimg.com:443` + script + `"></script>`), "x_home_page_no_script"},
		{"another host with a port", xPageOf(`<script src="https://cdn.example:443` + script + `"></script>`), "x_home_page_no_script_other_host"},
		{"another host after X's as a user name", xPageOf(`<script src="https://abs.twimg.com:443@cdn.example` + script + `"></script>`), "x_home_page_no_script_other_host"},
		{"no client", xPageOf(""), "x_home_page_no_script_no_client"},
		{"one byte under the small size", strings.Repeat("a", xPageSmall-1), "x_home_page_no_script_small"},
		{"the small size", strings.Repeat("a", xPageSmall), "x_home_page_no_script_no_client"},
		{"X's host, a hash of another shape", xPageOf(`<script src="https://abs.twimg.com/responsive-web/client-web/main.fixture-1.js"></script>`), "x_home_page_no_script"},
		{"the client, no main script", xPageOf(`<script src="https://abs.twimg.com/responsive-web/client-web/vendor.fixture1.js"></script>`), "x_home_page_no_script"},
	} {
		t.Run(c.name, func(t *testing.T) {
			site := xReadWith(t, answerStatus(http.StatusOK), map[string]http.HandlerFunc{"/home": answerBody(c.page)})
			_, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xFollowing)
			wantStep(t, err, c.step, "")
			if n := site.count(""); n != 1 {
				t.Errorf("%d requests, want the page alone", n)
			}
		})
	}
}

// count is how many requests reached path, or all of them for "".
func (s *xReadSite) count(path string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.seen {
		if path == "" || r.URL.Path == path {
			n++
		}
	}
	return n
}

// agedFailures makes every kept failure older by d.
func agedFailures(d time.Duration) {
	xQueries.mu.Lock()
	defer xQueries.mu.Unlock()
	for key, f := range xQueries.failed {
		f.at = f.at.Add(-d)
		xQueries.failed[key] = f
	}
}

// A sweep's reads after a failed lookup fail with its word and ask X
// nothing, until the time is up. Another account and a new sign-in look for
// themselves, and a typeahead, which needs no lookup, still goes out.
func TestXReadKeepsAFailedLookup(t *testing.T) {
	const word = "x_home_page_no_script_no_client"
	site := xReadWith(t, answerBody(`{"users":[]}`), map[string]http.HandlerFunc{"/home": answerBody(xPageOf(""))})
	login := xReadLogin(xReadCookies, nil, nil)
	read := func(login *bridgev2.UserLogin, path string, pages int) {
		t.Helper()
		_, err := (X{}).ReadPage(context.Background(), login, path)
		wantStep(t, err, word, "")
		if n := site.count("/home"); n != pages {
			t.Fatalf("%d page reads, want %d", n, pages)
		}
	}
	for _, path := range []string{xByName, xByName, xByName, xFollowing, xYouKnow, xByName} {
		read(login, path, 1)
	}
	if _, err := (X{}).ReadPage(context.Background(), login, xTypeahead); err != nil {
		t.Fatal(err)
	}
	read(xReadLoginAs("5550000002", xReadCookies, nil, nil), xByName, 2)

	agedFailures(xQueryRest - time.Minute)
	read(login, xByName, 2)
	agedFailures(time.Minute)
	read(login, xByName, 3)
	read(login, xFollowing, 3)

	read(xReadLogin("auth_token=fixture-auth-2; ct0=fixture-csrf-2", nil, nil), xByName, 4)
}

// An operation no script names is kept as failed on its own: the others
// still read, and X refusing one of their IDs doesn't look for it sooner.
func TestXReadKeepsAnOperationNoScriptNames(t *testing.T) {
	status := http.StatusOK
	var mu sync.Mutex
	site := xRead(t, func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"data":{}}`))
	})
	login := xReadLogin(xReadCookies, nil, nil)
	read := func(path string) error {
		_, err := (X{}).ReadPage(context.Background(), login, path)
		return err
	}
	for range 2 {
		if err := read(xYouKnow); err != nil {
			t.Fatal(err)
		}
		wantStep(t, read(xFollowing), "x_following_page_no_query_id", "")
	}
	mu.Lock()
	status = http.StatusNotFound
	mu.Unlock()
	if err := read(xYouKnow); err != nil {
		t.Fatal(err)
	}
	wantStep(t, read(xFollowing), "x_following_page_no_query_id", "")
	if n := site.count("/home"); n != 1 {
		t.Fatalf("%d page reads, want 1", n)
	}
	if err := read(xYouKnow); err != nil || site.count("/home") != 2 {
		t.Fatalf("%v, %d page reads, want 2", err, site.count("/home"))
	}
}

// What X's own client page answered is kept. A broken connection and a
// refusal, which Companion rests X on, are not: the next read looks again.
func TestXReadKeepsOnlyWhatXsClientAnswered(t *testing.T) {
	for _, c := range []struct {
		step, at string
		answer   http.HandlerFunc
		code     string
		pages    int
	}{
		{"x_home_page_http_503", "/home", answerStatus(http.StatusServiceUnavailable), "", 1},
		{"x_main_script_http_404", xMainPath, answerStatus(http.StatusNotFound), "", 1},
		{"x_chunk_http_404", xChunkPath, answerStatus(http.StatusNotFound), "", 1},
		{"x_home_page_no_answer", "/home", dropped, "", 2},
		{"x_home_page_body_cut", "/home", cutBody, "", 2},
		{"x_chunk_no_answer", xChunkPath, dropped, "", 2},
		{"x_home_page_http_403", "/home", answerStatus(http.StatusForbidden), protocol.CodeCheckpoint, 2},
		{"x_home_page_to_sign_in", "/home", redirectTo("/i/flow/login"), protocol.CodeNotSignedIn, 2},
	} {
		t.Run(c.step, func(t *testing.T) {
			site := xReadWith(t, answerStatus(http.StatusOK), map[string]http.HandlerFunc{c.at: c.answer})
			for range 2 {
				_, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xFollowing)
				wantStep(t, err, c.step, c.code)
			}
			if n := site.count("/home"); n != c.pages {
				t.Errorf("%d page reads, want %d", n, c.pages)
			}
		})
	}
}

// An operation two chunks failed to name is kept only when neither failure
// would pass on its own: the one that broke off may be the one that names it.
func TestXReadLooksAgainAfterAChunkThatBrokeOff(t *testing.T) {
	const listsPath = "/responsive-web/client-web/bundle.UserLists.def456a.js"
	status := func(code int) roundTrip {
		return func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: code, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
		}
	}
	fails := func(err error) roundTrip {
		return func(*http.Request) (*http.Response, error) { return nil, err }
	}
	for _, c := range []struct {
		name          string
		first, second roundTrip
		step          string
		kept          bool
	}{
		{"404 then a timeout", status(404), fails(context.DeadlineExceeded), "x_chunk_timeout", false},
		{"404 then no connection", status(404), fails(errors.New("fixture")), "x_chunk_no_answer", false},
		{"404 then a 503", status(404), status(503), "x_chunk_http_503", false},
		{"a timeout then 404", fails(context.DeadlineExceeded), status(404), "x_chunk_timeout", false},
		{"a 503 then 404", status(503), status(404), "x_chunk_http_503", false},
		{"404 twice", status(404), status(404), "x_chunk_http_404", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			site := xReadWith(t, answerBody(`{"data":{}}`), map[string]http.HandlerFunc{
				xMainPath: answerBody(strings.Replace(xMainJS, `52:"bundle.Home"`, `52:"bundle.UserLists"`, 1)),
				listsPath: answerBody(xFollowingJS),
			})
			down := true
			xTransport = func() http.RoundTripper {
				return roundTrip(func(r *http.Request) (*http.Response, error) {
					switch {
					case down && r.URL.Path == xChunkPath:
						return c.first(r)
					case down && r.URL.Path == listsPath:
						return c.second(r)
					}
					return http.DefaultTransport.RoundTrip(r)
				})
			}
			login := xReadLogin(xReadCookies, nil, nil)
			_, err := (X{}).ReadPage(context.Background(), login, xFollowing)
			wantStep(t, err, c.step, "")
			down = false
			_, err = (X{}).ReadPage(context.Background(), login, xFollowing)
			if c.kept {
				wantStep(t, err, c.step, "")
			} else if err != nil {
				t.Errorf("the next read failed as %v, want it to look again", err)
			}
			if n, want := site.count("/home"), map[bool]int{true: 1, false: 2}[c.kept]; n != want {
				t.Errorf("%d page reads, want %d", n, want)
			}
		})
	}
}

// A read stopped before it looks, or while another read's lookup holds the
// cache, reads as cancelled and not as the failure that is kept.
func TestXReadStoppedBeforeAKeptFailure(t *testing.T) {
	site := xReadWith(t, answerStatus(http.StatusOK), map[string]http.HandlerFunc{"/home": answerBody(xPageOf(""))})
	login := xReadLogin(xReadCookies, nil, nil)
	_, err := (X{}).ReadPage(context.Background(), login, xFollowing)
	wantStep(t, err, "x_home_page_no_script_no_client", "")

	t.Run("before", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := (X{}).ReadPage(ctx, login, xFollowing); !errors.Is(err, context.Canceled) {
			t.Fatalf("failed as %v, want a cancelled read", err)
		}
	})
	t.Run("while it waits", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		failed := make(chan error, 1)
		xQueries.mu.Lock()
		go func() {
			_, err := (X{}).ReadPage(ctx, login, xFollowing)
			failed <- err
		}()
		// Time for the read to reach the lock. A slow start only makes this
		// the case above.
		time.Sleep(20 * time.Millisecond)
		cancel()
		xQueries.mu.Unlock()
		if err := <-failed; !errors.Is(err, context.Canceled) {
			t.Fatalf("failed as %v, want a cancelled read", err)
		}
	})
	if n := site.count(""); n != 1 {
		t.Errorf("%d requests, want the first read's page alone", n)
	}
}

// A chunk that didn't load fails only a read of an operation no other
// script names.
func TestXReadPassesAChunkItDidntNeed(t *testing.T) {
	xReadWith(t, answerBody(`{"data":{}}`), map[string]http.HandlerFunc{xChunkPath: answerStatus(http.StatusNotFound)})
	page, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xByName)
	if err != nil || page.FailedStep != "" {
		t.Fatalf("%+v %v", page, err)
	}
}

// A name that doesn't resolve and a request past its time have their own
// words, and one the program's stop cut off still reads as cancelled.
func TestXReadNamesARequestThatNeverAnswered(t *testing.T) {
	for _, c := range []struct {
		step string
		err  error
	}{
		{"x_search_dns", &net.DNSError{Err: "no such host", Name: "x.example", IsNotFound: true}},
		{"x_search_timeout", context.DeadlineExceeded},
		{"x_search_no_answer", errors.New("fixture")},
	} {
		xRead(t, answerStatus(http.StatusOK))
		xTransport = func() http.RoundTripper {
			return roundTrip(func(*http.Request) (*http.Response, error) { return nil, c.err })
		}
		_, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xTypeahead)
		wantStep(t, err, c.step, "")
	}
	xRead(t, answerStatus(http.StatusOK))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (X{}).ReadPage(ctx, xReadLogin(xReadCookies, nil, nil), xFollowing); !errors.Is(err, context.Canceled) {
		t.Fatalf("failed as %v, want a cancelled read", err)
	}
}

// A stop during a later chunk reads as cancelled, whatever an earlier chunk
// answered: the 404 is no reason for a read the program itself cut off.
func TestXReadStoppedAfterAFailedChunk(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	site := xReadWith(t, answerStatus(http.StatusOK), map[string]http.HandlerFunc{
		xMainPath:  answerBody(strings.Replace(xMainJS, `52:"bundle.Home"`, `52:"bundle.UserLists"`, 1)),
		xChunkPath: answerStatus(http.StatusNotFound),
		"/responsive-web/client-web/bundle.UserLists.def456a.js": func(_ http.ResponseWriter, r *http.Request) {
			cancel()
			<-r.Context().Done()
		},
	})
	_, err := (X{}).ReadPage(ctx, xReadLogin(xReadCookies, nil, nil), xFollowing)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("failed as %v, want a cancelled read", err)
	}
	site.mu.Lock()
	n := len(site.seen)
	site.mu.Unlock()
	if n != 4 {
		t.Errorf("%d requests, want the page, the script and both chunks", n)
	}
}

// A stop between a 403's headers and its body reads as cancelled, and not as
// the check a 403 with no code of X's means.
func TestXReadStoppedInsideA403(t *testing.T) {
	headersOnly := func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}
	for _, c := range []struct{ name, path string }{
		{"the read", xTypeahead},
		{"the signed-in page", xFollowing},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			xReadWith(t, headersOnly, map[string]http.HandlerFunc{"/home": headersOnly})
			// The stop comes once the 403 is in hand, before its body is read.
			refused := false
			xTransport = func() http.RoundTripper {
				return roundTrip(func(r *http.Request) (*http.Response, error) {
					resp, err := http.DefaultTransport.RoundTrip(r)
					if err == nil && resp.StatusCode == http.StatusForbidden {
						refused = true
						cancel()
					}
					return resp, err
				})
			}
			_, err := (X{}).ReadPage(ctx, xReadLogin(xReadCookies, nil, nil), c.path)
			if !refused {
				t.Fatal("no 403 came back")
			}
			var pe *protocol.Error
			if !errors.Is(err, context.Canceled) || errors.As(err, &pe) {
				t.Fatalf("failed as %v, want a cancelled read", err)
			}
		})
	}
}

// A 403 whose body X itself broke off is still a refusal.
func TestXReadKeepsA403ThatBrokeOff(t *testing.T) {
	xRead(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("fixture"))
	})
	_, err := (X{}).ReadPage(context.Background(), xReadLogin(xReadCookies, nil, nil), xTypeahead)
	wantStep(t, err, "x_search_http_403", protocol.CodeCheckpoint)
}

// A login without its cookies fails before any request.
func TestXReadNamesMissingCookies(t *testing.T) {
	site := xRead(t, answerStatus(http.StatusOK))
	for _, cookies := range []string{"", "ct0=fixture-csrf"} {
		_, err := (X{}).ReadPage(context.Background(), xReadLogin(cookies, nil, nil), xFollowing)
		wantStep(t, err, "x_session_no_cookies", protocol.CodeNotSignedIn)
	}
	if len(site.seen) != 0 {
		t.Fatalf("%d requests", len(site.seen))
	}
}

// A 403 whose body stalls until the read's deadline is a timeout, and not the
// check a 403 with no code of X's means: resting the network for a security
// check X never asked for would be wrong.
func TestXReadTimedOutInsideA403(t *testing.T) {
	headersOnly := func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}
	xReadWith(t, headersOnly, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := (X{}).ReadPage(ctx, xReadLogin(xReadCookies, nil, nil), xTypeahead)
	var pe *protocol.Error
	if !errors.As(err, &pe) || pe.Code == protocol.CodeCheckpoint {
		t.Fatalf("failed as %v, want a timeout and not a checkpoint", err)
	}
}
