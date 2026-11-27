package bridge

import (
	"net/http"
	"strings"
	"sync"
	"time"
)

// Slack's history calls, conversations.history and conversations.replies,
// are in its Tier 3: about 50 a minute for each workspace. bridgev2 brings
// in a new Chat's newest messages as it makes the Chat, one Chat per
// goroutine, so a sign-in that lists 100 Chats would make 100 calls at once.
// The connector waits out a 429 for Retry-After, five times per call
// (slackgo's OptionRetry), and this pacer keeps the calls under the limit so
// that a 429 is rare: one history call at a time per Slack host, at least
// slackHistoryGap apart. Every other call passes unpaced.
//
// The connector builds its own HTTP client with no transport, which uses
// http.DefaultTransport, so the pacer wraps that once for the process. A
// request to any other host passes straight through.
var slackHistoryGap = 1500 * time.Millisecond

var paceOnce sync.Once

// paceSlack puts the pacer in front of http.DefaultTransport, once.
func paceSlack() {
	paceOnce.Do(func() {
		http.DefaultTransport = &slackPacer{next: http.DefaultTransport, last: map[string]time.Time{}}
	})
}

type slackPacer struct {
	next http.RoundTripper

	mu   sync.Mutex
	last map[string]time.Time // host to when its last history call may start
}

// paced reports whether a request is one of Slack's history calls.
func paced(req *http.Request) bool {
	host := req.URL.Hostname()
	if host != "slack.com" && !strings.HasSuffix(host, ".slack.com") {
		return false
	}
	path := req.URL.Path
	return strings.HasSuffix(path, "/api/conversations.history") || strings.HasSuffix(path, "/api/conversations.replies")
}

func (p *slackPacer) RoundTrip(req *http.Request) (*http.Response, error) {
	if !paced(req) {
		return p.next.RoundTrip(req)
	}
	host := req.URL.Hostname()
	p.mu.Lock()
	at := time.Now()
	if next := p.last[host].Add(slackHistoryGap); next.After(at) {
		at = next
	}
	p.last[host] = at
	p.mu.Unlock()
	if wait := time.Until(at); wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-req.Context().Done():
			timer.Stop()
			return nil, req.Context().Err()
		}
	}
	return p.next.RoundTrip(req)
}
