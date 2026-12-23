package core

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// readerNet is the fake Network with a Session that reads its site: it
// answers each path from pages, or with err.
type readerNet struct {
	*fakeNet
	r *fakeReader
}

type fakeReader struct {
	mu    sync.Mutex
	asked []string
	page  *Page
	err   error
}

type readerSess struct {
	*fakeSess
	r *fakeReader
}

func (n readerNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	s, err := n.fakeNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	return readerSess{fakeSess: s.(*fakeSess), r: n.r}, nil
}

func (s readerSess) ReadsNetwork() bool { return true }

func (s readerSess) ReadNetwork(_ context.Context, path string) (*Page, error) {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	s.r.asked = append(s.r.asked, path)
	if s.r.err != nil {
		return nil, s.r.err
	}
	return s.r.page, nil
}

func readerHarness(t *testing.T, r *fakeReader) *harness {
	t.Helper()
	dir, fake := signedIn(t)
	h, _ := otherChatWithOwnMessage(t, readerNet{fakeNet: fake, r: r}, fake, dir)
	return h
}

// A read hands back the page as the Network answered it.
func TestNetworkReadAnswersThePage(t *testing.T) {
	r := &fakeReader{page: &Page{Status: 200, Type: "application/json", Body: `{"fixture":1}`}}
	h := readerHarness(t, r)
	res := h.ok("network.read", map[string]any{"account": "fake:" + fakeAccount, "path": "/fixture?q=1"})
	if res["status"] != float64(200) || res["type"] != "application/json" || res["body"] != `{"fixture":1}` {
		t.Fatalf("network.read: %v", res)
	}
	if len(r.asked) != 1 || r.asked[0] != "/fixture?q=1" {
		t.Fatalf("asked %v", r.asked)
	}
}

// A path that can't name a page on the Network's own site is refused before
// the Session hears of it.
func TestNetworkReadRefusesAPathOffTheSite(t *testing.T) {
	r := &fakeReader{page: &Page{Status: 200}}
	h := readerHarness(t, r)
	for _, path := range []string{"", "fixture", "//elsewhere.invalid/x", "/a b", "/a\\b", "/a#b", "/a\nb", "/é", "/" + strings.Repeat("a", MaxReadPath)} {
		if _, code := h.call("network.read", map[string]any{"account": "fake:" + fakeAccount, "path": path}); code != protocol.CodeBadRequest {
			t.Errorf("%q answered %q, want bad_request", path, code)
		}
	}
	if len(r.asked) != 0 {
		t.Fatalf("the Session was asked %v", r.asked)
	}
}

// The Session's own refusals pass through as they are, so Companion can rest
// the Network; anything else is network_error.
func TestNetworkReadPassesTheSessionsRefusals(t *testing.T) {
	for _, code := range []string{protocol.CodeBadRequest, protocol.CodeNotSignedIn, protocol.CodeCheckpoint, protocol.CodeCookiesRejected, protocol.CodeRateLimited, protocol.CodeTooLarge} {
		h := readerHarness(t, &fakeReader{err: protocol.Err(code)})
		if _, got := h.call("network.read", map[string]any{"account": "fake:" + fakeAccount, "path": "/fixture"}); got != code {
			t.Errorf("%s answered %q", code, got)
		}
	}
	h := readerHarness(t, &fakeReader{err: errors.New("connection reset")})
	if _, got := h.call("network.read", map[string]any{"account": "fake:" + fakeAccount, "path": "/fixture"}); got != protocol.CodeNetworkError {
		t.Errorf("a plain error answered %q", got)
	}
	h = readerHarness(t, &fakeReader{err: protocol.Err(protocol.CodeNotOwnChat)})
	if _, got := h.call("network.read", map[string]any{"account": "fake:" + fakeAccount, "path": "/fixture"}); got != protocol.CodeNetworkError {
		t.Errorf("a refusal no read gives answered %q", got)
	}
}

// A body past the cap is too_large, never a cut page.
func TestNetworkReadRefusesABodyPastTheCap(t *testing.T) {
	h := readerHarness(t, &fakeReader{page: &Page{Status: 200, Body: strings.Repeat("a", MaxReadBody+1)}})
	if _, code := h.call("network.read", map[string]any{"account": "fake:" + fakeAccount, "path": "/fixture"}); code != protocol.CodeTooLarge {
		t.Fatalf("answered %q", code)
	}
}

// A Network whose Session reads nothing answers unsupported, and an account
// that isn't signed in answers as every other call does.
func TestNetworkReadNeedsAReader(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	if _, code := h.call("network.read", map[string]any{"account": "fake:" + fakeAccount, "path": "/fixture"}); code != protocol.CodeUnsupported {
		t.Fatalf("answered %q", code)
	}
	if _, code := h.call("network.read", map[string]any{"account": "fake:nobody", "path": "/fixture"}); code == "" {
		t.Fatal("an unknown account was read")
	}
}

// A failed step is one whole line on stderr, "code=<word>", and the answer
// keeps the code it had without one.
func TestNetworkReadPrintsTheFailedStep(t *testing.T) {
	const step = "x_following_page_http_403"
	for _, c := range []struct {
		name string
		r    *fakeReader
		code string
		log  string
	}{
		{"a refusal", &fakeReader{err: &StepError{Step: step, Err: protocol.Err(protocol.CodeCheckpoint)}}, protocol.CodeCheckpoint, "code=" + step + "\n"},
		{"any other failure", &fakeReader{err: &StepError{Step: step, Err: errors.New("fixture")}}, protocol.CodeNetworkError, "code=" + step + "\n"},
		{"a page Companion can't use", &fakeReader{page: &Page{Status: 404, FailedStep: step}}, "", "code=" + step + "\n"},
		{"a page", &fakeReader{page: &Page{Status: 200}}, "", ""},
		{"a stop", &fakeReader{err: &StepError{Step: step, Err: context.Canceled}}, protocol.CodeShuttingDown, ""},
		{"no step", &fakeReader{err: errors.New("fixture")}, protocol.CodeNetworkError, "companion-bridges: a network read failed\n"},
		{"no fixed word", &fakeReader{err: &StepError{Step: "x /fixture?cursor=1", Err: errors.New("fixture")}}, protocol.CodeNetworkError, "companion-bridges: a network read failed\n"},
		{"two lines", &fakeReader{page: &Page{Status: 404, FailedStep: step + "\nfixture"}}, "", ""},
		{"too long", &fakeReader{page: &Page{Status: 404, FailedStep: strings.Repeat("a", 41)}}, "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := readerHarness(t, c.r)
			var log bytes.Buffer
			h.svc.log = &log
			res, code := h.call("network.read", map[string]any{"account": "fake:" + fakeAccount, "path": "/fixture"})
			if code != c.code || log.String() != c.log {
				t.Fatalf("answered %q and printed %q, want %q and %q", code, log.String(), c.code, c.log)
			}
			if c.code == "" && len(res) != 3 {
				t.Fatalf("the answer changed shape: %v", res)
			}
		})
	}
}
