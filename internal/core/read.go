package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// MaxReadBody is the longest body network.read hands back. A page past it
// answers too_large rather than a cut one Companion would misread.
const MaxReadBody = 4 << 20

// MaxReadPath is the longest path network.read takes.
const MaxReadPath = 4096

// Page is what a GET on the Network's own site answered: its status, its
// Content-Type and its body. A redirect is never followed, so a 3xx comes
// back as itself unless it went to a sign-in or security page.
type Page struct {
	Status int    `json:"status"`
	Type   string `json:"type"`
	Body   string `json:"body"`
	// FailedStep is the StepError word for a page Companion can't use, such
	// as an HTTP 404. It goes to stderr and never into the answer.
	FailedStep string `json:"-"`
}

// StepError is a failed read that names the step it failed at. Step is a
// fixed word written in the code, never data: it goes to stderr. Err decides
// the answer's code, as it would without the step.
type StepError struct {
	Step string
	Err  error
}

func (e *StepError) Error() string { return e.Step + ": " + e.Err.Error() }
func (e *StepError) Unwrap() error { return e.Err }

var stepWord = regexp.MustCompile(`^[a-z][a-z0-9_]{0,39}$`)

// logStep prints a failed step as the whole line "code=<word>", which
// Companion's supervisor logs. It reports whether step was such a word;
// anything else is not printed.
func (s *Service) logStep(step string) bool {
	if !stepWord.MatchString(step) {
		return false
	}
	if s.log != nil {
		fmt.Fprintln(s.log, "code="+step)
	}
	return true
}

// NetworkReader is a Session that reads its Network's own site with the
// account's own session, so the Network sees the one client the account
// signed in with. Companion reads people search, mutuals and birthdays this
// way, not through a window with a sign-in of its own (Companion's ADR 0713).
//
// ReadNetwork GETs path, which starts with "/", and only a path the Network
// lists: any other is refused with bad_request before anything goes out. A
// sign-in page answers not_signed_in, a security check checkpoint, a token
// the Network revoked cookies_rejected and a rate limit rate_limited, so
// Companion rests the Network as it did on a window's page.
type NetworkReader interface {
	ReadsNetwork() bool
	ReadNetwork(ctx context.Context, path string) (*Page, error)
}

// readCodes are the refusals a NetworkReader may answer with as they are.
// Any other error is network_error.
var readCodes = map[string]bool{
	protocol.CodeBadRequest:      true,
	protocol.CodeNotSignedIn:     true,
	protocol.CodeCheckpoint:      true,
	protocol.CodeCookiesRejected: true,
	protocol.CodeRateLimited:     true,
	protocol.CodeTooLarge:        true,
}

// validReadPath reports whether path can name a page on the Network's own
// site: it starts with one "/", is at most MaxReadPath bytes, and holds no
// space, control character, backslash or fragment.
func validReadPath(path string) bool {
	if len(path) == 0 || len(path) > MaxReadPath || path[0] != '/' || strings.HasPrefix(path, "//") {
		return false
	}
	for _, r := range path {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == '\\' || r == '#' || r > unicode.MaxASCII {
			return false
		}
	}
	return true
}

// networkRead answers one GET on the account's Network, by the Network's
// own list of paths. It writes nothing anywhere and keeps nothing it read.
func (s *Service) networkRead(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Account string
		Path    string
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if !validReadPath(p.Path) {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	sl, err := s.signedInSlot(p.Account)
	if err != nil {
		return nil, err
	}
	nr, ok := sl.sess.(NetworkReader)
	if !ok || !nr.ReadsNetwork() {
		return nil, protocol.Err(protocol.CodeUnsupported)
	}
	page, err := nr.ReadNetwork(ctx, p.Path)
	if err != nil {
		// A read cut off by the program's own stop is no failed step.
		if errors.Is(err, context.Canceled) {
			return nil, protocol.Err(protocol.CodeShuttingDown)
		}
		var se *StepError
		logged := errors.As(err, &se) && s.logStep(se.Step)
		var pe *protocol.Error
		if errors.As(err, &pe) && readCodes[pe.Code] {
			return nil, pe
		}
		if !logged {
			s.logf("a network read failed")
		}
		return nil, protocol.Err(protocol.CodeNetworkError)
	}
	if page.FailedStep != "" {
		s.logStep(page.FailedStep)
	}
	if len(page.Body) > MaxReadBody {
		return nil, protocol.Err(protocol.CodeTooLarge)
	}
	return page, nil
}
