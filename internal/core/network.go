// Package core answers the protocol's methods. It knows nothing about any
// one Network: each Network plugs in through the interfaces in this file,
// and the tests plug in a fake.
package core

import (
	"context"
	"errors"

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Flow is one way to sign in to a Network.
type Flow struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// Field is one value a sign-in step asks for.
type Field struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Type string `json:"type,omitempty"`
}

// Step types.
const (
	StepQR       = "qr"
	StepCode     = "code"
	StepInput    = "input"
	StepCookies  = "cookies"
	StepComplete = "complete"
	StepFailed   = "failed"
)

// Step is one stage of a sign-in.
type Step struct {
	Type         string  `json:"type"`
	StepID       string  `json:"step_id,omitempty"`
	Instructions string  `json:"instructions,omitempty"`
	QR           string  `json:"qr,omitempty"`
	Code         string  `json:"code,omitempty"`
	ExpiresAt    int64   `json:"expires_at,omitempty"`
	Fields       []Field `json:"fields,omitempty"`
	URL          string  `json:"url,omitempty"`
	// Account is the Network's own account name, set on a complete step.
	Account string `json:"-"`
	// Waits is true when the Network moves the step on by itself, as a QR
	// scan does, and LoginWait returns the next one.
	Waits bool `json:"-"`
}

// Account states.
const (
	StateSignedOut          = "signed_out"
	StateConnecting         = "connecting"
	StateConnected          = "connected"
	StateReconnecting       = "reconnecting"
	StateSignedOutByNetwork = "signed_out_by_network"
	StateError              = "error"
)

// Outgoing is a message to send.
type Outgoing struct {
	Text     string
	FilePath string
	FileName string
	Mime     string
	ReplyTo  *store.Message
}

// Sent is what the Network reports about a message it accepted.
type Sent struct {
	ID     string
	Part   string
	Ref    string
	Sender string
	TS     int64
}

// NotSentError wraps a failure where the Network is sure nothing was sent.
// Any other error from a write leaves the outcome unsure.
type NotSentError struct{ Err error }

func (e *NotSentError) Error() string { return "not sent: " + e.Err.Error() }
func (e *NotSentError) Unwrap() error { return e.Err }

// NotSent marks err as a sure failure.
func NotSent(err error) error { return &NotSentError{Err: err} }

// IsNotSent reports whether err is a sure failure.
func IsNotSent(err error) bool {
	var ns *NotSentError
	return errors.As(err, &ns)
}

// Progress is how far history has come in.
type Progress struct {
	Chats    int `json:"chats"`
	Messages int `json:"messages"`
	// Percent is the Network's own figure from 0 to 100, or -1 when it gives none.
	Percent int `json:"percent"`
}

// Sink is how a Session tells the program what happened. Chat arguments are
// the Network's own Chat IDs.
type Sink interface {
	State(state, code string)
	ChatChanged(chat, reason string)
	ChatGone(chat string)
	MessageNew(m store.Message)
	MessageChanged(chat, id, part string)
	MessageGone(chat, id, part string)
	Progress(p Progress)
}

// Network is one messaging service.
type Network interface {
	Name() string
	Flows() []Flow
	// Open starts a Session on one account folder. The folder may hold a
	// signed-in account, or be empty and waiting for a sign-in.
	Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error)
}

// Session is one account folder's live connection.
type Session interface {
	// Account is the Network's own account name, or "" before sign-in.
	Account() string
	// OwnChats lists the Network's Chat IDs for the account's own "message
	// yourself" Chat, preferred first.
	OwnChats() []string
	// IsOwnChat reports whether chat is the account's own Chat.
	IsOwnChat(chat string) bool

	LoginStart(ctx context.Context, flow string) (*Step, error)
	LoginWait(ctx context.Context) (*Step, error)
	LoginSubmit(ctx context.Context, fields map[string]string) (*Step, error)
	LoginCancel()
	Logout(ctx context.Context) error

	Send(ctx context.Context, chat string, out Outgoing) (*Sent, error)
	React(ctx context.Context, chat string, target store.Message, emoji string) error
	MarkRead(ctx context.Context, chat string, upTo *store.Message) error
	// FetchOlder asks the Network for messages older than the stored ones.
	FetchOlder(ctx context.Context, chat string) error
	// File puts a message's attachment in dir and returns its path.
	File(ctx context.Context, m store.Message, dir string) (string, error)

	Close()
}
