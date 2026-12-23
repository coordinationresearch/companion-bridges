// Package protocol is the wire format between Companion and this program:
// one JSON object per line on stdin and stdout.
package protocol

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"

	"github.com/coordinationresearch/companion-bridges/internal/safe"
)

// Version is the protocol version hello reports. Version 3 lists LinkedIn,
// Instagram and X, passes a cookies step whole and adds the input step.
// contacts.check, chats.create, network.read, delete and networks.off came later and kept
// it at 3: they are new methods, no older answer changed shape, and Companion
// pins the version exactly, so a bump would make every Companion build refuse
// this program.
const Version = 3

// MaxLine is the longest request line the program reads.
const MaxLine = 8 << 20

// The fixed error codes. An answer with ok false carries exactly one of them.
const (
	CodeBadJSON         = "bad_json"
	CodeBadRequest      = "bad_request"
	CodeUnknownMethod   = "unknown_method"
	CodeUnknownNetwork  = "unknown_network"
	CodeUnknownAccount  = "unknown_account"
	CodeUnknownChat     = "unknown_chat"
	CodeUnknownMessage  = "unknown_message"
	CodeUnknownLogin    = "unknown_login"
	CodeLoginRunning    = "login_running"
	CodeLoginFailed     = "login_failed"
	CodeNotSignedIn     = "not_signed_in"
	CodeNotOwnChat      = "not_own_chat"
	CodeKeyRequired     = "key_required"
	CodeKeyReused       = "key_reused"
	CodeNoFile          = "no_file"
	CodeNetworkError    = "network_error"
	CodeUnsupported     = "unsupported"
	CodeTooLarge        = "too_large"
	CodeInternal        = "internal"
	CodeShuttingDown    = "shutting_down"
	CodeAccountConflict = "account_conflict"
	// CodeMessageRequest refuses a text send nobody pressed into a message
	// request a pressed one could accept (send's pressed): only the Owner's
	// own press may accept a request. Companion's own refusal before it asks
	// uses the same word.
	CodeMessageRequest = "message_request"
	// CodeFolderDidNotOpen refuses a sign-in to an account whose folder is
	// not open, so that folder is never joined, moved or removed.
	CodeFolderDidNotOpen = "folder_did_not_open"
)

// The codes a refused login.submit answers with when the Network says why.
// Any other refusal answers CodeLoginFailed. contacts.check and chats.create
// answer CodeRateLimited too, when an account has checked as many numbers as
// its limit allows.
const (
	CodeCookiesRejected  = "cookies_rejected"
	CodeRateLimited      = "rate_limited"
	CodeCheckpoint       = "checkpoint"
	CodeAccountSuspended = "account_suspended"
	CodePasscodeLocked   = "passcode_locked"
)

// LoginRefusal reports whether code is one a refused login.submit may
// answer with.
func LoginRefusal(code string) bool {
	switch code {
	case CodeLoginFailed, CodeCookiesRejected, CodeRateLimited, CodeCheckpoint, CodeAccountSuspended, CodePasscodeLocked:
		return true
	}
	return false
}

// Error is a failure with one of the fixed codes.
type Error struct{ Code string }

func (e *Error) Error() string { return e.Code }

// Err makes an Error.
func Err(code string) *Error { return &Error{Code: code} }

// CodeOf maps any error to a fixed code.
func CodeOf(err error) string {
	var pe *Error
	if errors.As(err, &pe) {
		return pe.Code
	}
	return CodeInternal
}

// Request is one line from Companion.
type Request struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

// Response answers one Request and repeats its id.
type Response struct {
	ID     json.RawMessage `json:"id"`
	OK     bool            `json:"ok"`
	Result any             `json:"result,omitempty"`
	Code   string          `json:"code,omitempty"`
}

// Event is one line the program sends without being asked.
type Event struct {
	Seq     int64           `json:"seq"`
	Event   string          `json:"event"`
	Network string          `json:"network"`
	Account string          `json:"account"`
	At      int64           `json:"at"`
	Data    json.RawMessage `json:"data"`
}

// Live is one line the program sends without being asked that tells what is
// happening now, such as someone typing. It has no seq: it is never stored,
// and events.since never returns it. A reader that does not know its kind
// ignores it.
type Live struct {
	Live    string `json:"live"`
	Network string `json:"network"`
	Account string `json:"account"`
	At      int64  `json:"at"`
	Data    any    `json:"data"`
}

// Handler answers requests. Stop reports that the handler wants the loop to end.
type Handler interface {
	Handle(ctx context.Context, method string, params json.RawMessage) (any, error)
	Stopped() <-chan struct{}
}

// Writer writes whole lines to stdout, one at a time.
type Writer struct {
	mu sync.Mutex
	w  io.Writer
}

// NewWriter wraps w.
func NewWriter(w io.Writer) *Writer { return &Writer{w: w} }

// WriteJSON writes v as one line.
func (w *Writer) WriteJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	_, err = w.w.Write(append(b, '\n'))
	return err
}

func validID(id json.RawMessage) bool {
	id = bytes.TrimSpace(id)
	if len(id) == 0 {
		return false
	}
	return id[0] == '"' || id[0] == '-' || (id[0] >= '0' && id[0] <= '9')
}

var null = json.RawMessage("null")

// Serve reads requests from in until it closes, the handler stops or ctx
// ends, and writes one answer per request. Requests run side by side, so
// answers can come back out of order; the id pairs them. However it ends,
// Serve returns only after every request it started has been answered.
func Serve(parent context.Context, in io.Reader, out *Writer, h Handler) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	lines := make(chan []byte)
	readErr := make(chan error, 1)
	go func() {
		defer func() {
			if v := recover(); v != nil {
				safe.Report("the request reader", v)
				readErr <- errors.New("the request reader stopped")
			}
		}()
		r := bufio.NewReaderSize(in, 64<<10)
		for {
			line, err := readLine(r)
			if line != nil {
				select {
				case lines <- line:
				case <-ctx.Done():
					return
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					err = nil
				}
				readErr <- err
				return
			}
		}
	}()
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		select {
		case <-h.Stopped():
			return nil
		case <-parent.Done():
			return nil
		case err := <-readErr:
			return err
		case line := <-lines:
			if len(bytes.TrimSpace(line)) == 0 {
				continue
			}
			if len(line) > MaxLine {
				out.WriteJSON(Response{ID: null, Code: CodeTooLarge})
				continue
			}
			var req Request
			if err := json.Unmarshal(line, &req); err != nil {
				out.WriteJSON(Response{ID: null, Code: CodeBadJSON})
				continue
			}
			if !validID(req.ID) || req.Method == "" {
				id := req.ID
				if !validID(id) {
					id = null
				}
				out.WriteJSON(Response{ID: id, Code: CodeBadRequest})
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				out.WriteJSON(answer(ctx, h, req))
			}()
		}
	}
}

func answer(ctx context.Context, h Handler, req Request) (resp Response) {
	resp.ID = req.ID
	defer func() {
		if v := recover(); v != nil {
			safe.Report("a request", v)
			resp = Response{ID: req.ID, Code: CodeInternal}
		}
	}()
	result, err := h.Handle(ctx, req.Method, req.Params)
	if err != nil {
		resp.Code = CodeOf(err)
		return resp
	}
	if result == nil {
		result = struct{}{}
	}
	resp.OK = true
	resp.Result = result
	return resp
}

// readLine returns one line without its newline. A line longer than MaxLine
// is read to its end and returned one byte over the limit, so the caller can
// refuse it without holding it all.
func readLine(r *bufio.Reader) ([]byte, error) {
	var buf []byte
	for {
		chunk, err := r.ReadSlice('\n')
		if len(buf) <= MaxLine {
			room := MaxLine + 1 - len(buf)
			if len(chunk) > room {
				buf = append(buf, chunk[:room]...)
			} else {
				buf = append(buf, chunk...)
			}
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			if len(buf) == 0 {
				return nil, err
			}
			return bytes.TrimRight(buf, "\r\n"), err
		}
		return bytes.TrimRight(buf, "\r\n"), nil
	}
}
