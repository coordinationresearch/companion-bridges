package roam

import (
	"errors"
	"fmt"
	"time"
)

// Close codes Roam's server uses on the messaging socket. Roam's own app
// stops reconnecting after 4002, 4003 and 1008 (its Messaging class).
const (
	CloseNormal          = 1000
	CloseBlocked         = 1008
	CloseObsolete        = 4002
	CloseThrottled       = 4003
	ClosePongTimeout     = 4005
	closeGoingAway       = 1001
	closeAbnormalNoFrame = 1006
)

var (
	// ErrProtocolUpdated is close code 4002: the server no longer takes this
	// client's protocol version. Roam updated its protocol, and only a new
	// build of this program can fix it.
	ErrProtocolUpdated = errors.New("roam: Roam updated its protocol (close 4002)")
	// ErrThrottledClosed is close code 4003: the server closed the socket
	// because this client sent too much.
	ErrThrottledClosed = errors.New("roam: the server throttled this client (close 4003)")
	// ErrBlocked is close code 1008: the server blocked this client.
	ErrBlocked = errors.New("roam: the server blocked this client (close 1008)")
	// ErrPongTimeout: two pings went unanswered, so the socket was closed.
	ErrPongTimeout = errors.New("roam: the server stopped answering pings")
	// ErrUnauthorized: the server refused the socket's upgrade with 401 or
	// 403, which an expired or revoked token gives.
	ErrUnauthorized = errors.New("roam: the server refused the sign-in")
	// ErrNotConnected: no socket is open right now.
	ErrNotConnected = errors.New("roam: not connected")
	// ErrClosed: the socket closed while a call or stream was open.
	ErrClosed = errors.New("roam: the socket closed")
	// ErrStreamOverflow: a stream's reader fell too far behind and the
	// stream was ended.
	ErrStreamOverflow = errors.New("roam: a stream's reader fell behind")
)

// Fatal reports whether err is one after which Roam's own app stops
// reconnecting: a retry cannot help until something changes.
func Fatal(err error) bool {
	return errors.Is(err, ErrProtocolUpdated) || errors.Is(err, ErrThrottledClosed) ||
		errors.Is(err, ErrBlocked) || errors.Is(err, ErrUnauthorized)
}

// closeError maps a close code to one of the errors above, or nil for a
// code with no meaning of its own.
func closeError(code int) error {
	switch code {
	case CloseObsolete:
		return ErrProtocolUpdated
	case CloseThrottled:
		return ErrThrottledClosed
	case CloseBlocked:
		return ErrBlocked
	case ClosePongTimeout:
		return ErrPongTimeout
	}
	return nil
}

// ThrottledError is a call refused before it went out, because the server
// said to stop sending its kind until Until.
type ThrottledError struct {
	Kind  string
	Until time.Time
}

func (e *ThrottledError) Error() string {
	return fmt.Sprintf("roam: %s is throttled for %s", e.Kind, time.Until(e.Until).Round(time.Second))
}

// RPCError is the server's refusal of one call. Message is the server's
// own text, which can name people or Chats, so Error never includes it.
type RPCError struct {
	Kind    string
	Reason  string
	Origin  string
	Message string
	// Refused holds when the answer was Roam's own refusal: status "error"
	// with an error that gives a message or a reason. An answer with no
	// status, another status, or an error that gives neither is not known
	// to be one.
	Refused bool
}

func (e *RPCError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("roam: %s refused (%s)", e.Kind, e.Reason)
	}
	return fmt.Sprintf("roam: %s refused", e.Kind)
}
