package bridge

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/rs/zerolog"
	slackgo "github.com/slack-go/slack"
)

// Slack's history calls, conversations.history and conversations.replies,
// are in its Tier 3: about 50 a minute for each workspace. bridgev2 brings
// in a new Chat's newest messages as it makes the Chat, one Chat per
// goroutine, so a sign-in that lists 100 Chats would make 100 calls at once.
// The connector waits out a 429 for Retry-After, five times per call
// (slackgo's OptionRetry), and this pacer keeps the calls under the limit so
// that a 429 is rare: each history call starts at least slackHistoryGap
// after the one before it. Calls may overlap when Slack answers slowly;
// only their starts are spaced. Every other call passes unpaced.
//
// Each account has its own pacer, in its own HTTP client (slackClient), so
// two workspaces keep two paces although both call https://slack.com/api/.
// The process-wide http.DefaultTransport stays as it is: whatsmeow,
// twittermeow and mautrix's appservice cast it to *http.Transport.
var slackHistoryGap = 1500 * time.Millisecond

// newSlackPacer paces history calls in front of a transport of its own.
func newSlackPacer() *slackPacer {
	var next http.RoundTripper = http.DefaultTransport
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		next = t.Clone()
	}
	p := &slackPacer{next: next, turn: make(chan struct{}, 1)}
	p.turn <- struct{}{}
	return p
}

type slackPacer struct {
	next http.RoundTripper

	// turn holds one token. A history call takes it, waits out the gap
	// since the last start, records its own start and gives it back, so no
	// slot is ever held for a call that gives up while it waits.
	turn chan struct{}
	last time.Time // when the last history call started, read with the token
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
	if paced(req) {
		if err := p.wait(req.Context()); err != nil {
			// A RoundTripper closes the body, even when it fails.
			if req.Body != nil {
				req.Body.Close()
			}
			return nil, err
		}
	}
	return p.next.RoundTrip(req)
}

// wait returns when the call may start, or with the context's error when
// the context ends first. A call that gives up leaves the pace as it was.
func (p *slackPacer) wait(ctx context.Context) error {
	select {
	case <-p.turn:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { p.turn <- struct{}{} }()
	if wait := time.Until(p.last.Add(slackHistoryGap)); wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	p.last = time.Now()
	return nil
}

// slackMaxRetries is the connector's own: how many times a call waits out a
// 429 or a server error before it fails.
const slackMaxRetries = 5

// slackClient is the connector's makeSlackClient for a user token and its d
// cookie, with the account's own paced HTTP client and slackgo's debug off.
// slackgo's debug writes every response whole, headers with a rotated d
// cookie among them, so it stays off with --debug-log too.
func slackClient(log zerolog.Logger, token, cookieToken string) *slackgo.Client {
	options := []slackgo.Option{
		slackgo.OptionLog(slackgoLog{log.With().Str("component", "slackgo").Logger()}),
		slackgo.OptionDebug(false),
		// Before OptionRetry, which wraps the client it finds.
		slackgo.OptionHTTPClient(&http.Client{Transport: newSlackPacer()}),
		slackgo.OptionRetry(slackMaxRetries),
	}
	if cookieToken != "" {
		options = append(options, slackgo.OptionCookie("d", cookieToken))
	}
	return slackgo.New(token, options...)
}

// slackgoLog writes slackgo's own lines to the debug log, as the
// connector's slackgoZerolog does.
type slackgoLog struct{ zerolog.Logger }

func (l slackgoLog) Output(_ int, s string) error {
	l.Debug().Msg(strings.TrimSpace(s))
	return nil
}
