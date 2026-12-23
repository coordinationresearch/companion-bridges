// Package core answers the protocol's methods. It knows nothing about any
// one Network: each Network plugs in through the interfaces in this file,
// and the tests plug in a fake.
package core

import (
	"context"
	"errors"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Flow is one way to sign in to a Network.
type Flow struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// Field is one value an input step asks the Owner to type, such as X's
// passcode. Companion sends the value back in login.submit under ID. The
// program hands it to the connector and keeps it nowhere.
type Field struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Type        string `json:"type,omitempty"`
	Description string `json:"description,omitempty"`
	Placeholder string `json:"placeholder,omitempty"`
	// Pattern is a regular expression a value must match.
	Pattern   string   `json:"pattern,omitempty"`
	MinLength int      `json:"min_length,omitempty"`
	MaxLength int      `json:"max_length,omitempty"`
	Optional  bool     `json:"optional,omitempty"`
	Options   []string `json:"options,omitempty"`
	// AutofillDomain is the site a password manager files the value under.
	AutofillDomain string `json:"autofill_domain,omitempty"`
}

// Cookie source types: where the sign-in window reads a cookie field from.
const (
	SourceCookie        = "cookie"
	SourceLocalStorage  = "local_storage"
	SourceRequestHeader = "request_header"
	SourceRequestBody   = "request_body"
	// SourceSpecial names a value the window works out itself, such as
	// the browser's user agent, by the connector's namespaced name.
	SourceSpecial = "special"
)

// CookieSource is one place the sign-in window may read a field from. Any
// one source is enough.
type CookieSource struct {
	Type string `json:"type"`
	// Name is the cookie's name, the local storage key, the header's name,
	// the field inside a request body, or the special value's name.
	Name string `json:"name"`
	// RequestURLRegex limits a header or body source to requests whose URL
	// matches it.
	RequestURLRegex string `json:"request_url_regex,omitempty"`
	// CookieDomain is the domain a cookie source is set on.
	CookieDomain string `json:"cookie_domain,omitempty"`
}

// CookieField is one value the sign-in window reads from the site's page.
// Companion sends it back in login.submit under ID.
type CookieField struct {
	ID       string         `json:"id"`
	Required bool           `json:"required"`
	Sources  []CookieSource `json:"sources"`
	// Pattern is a regular expression a value must match.
	Pattern string `json:"pattern,omitempty"`
}

// Cookies is what a cookies step asks of Companion's sign-in window: open
// URL in a session of its own, let the Owner sign in on the site's own page,
// read each field from one of its sources, and send them in login.submit.
type Cookies struct {
	URL string `json:"url"`
	// UserAgent is the user agent the window must send, when the connector
	// names one.
	UserAgent string        `json:"user_agent,omitempty"`
	Fields    []CookieField `json:"fields"`
	// ExtractJS is a script the window runs in the page. It evaluates to a
	// promise of an object keyed by field ID, for the fields it finds.
	ExtractJS string `json:"extract_js,omitempty"`
	// WaitForURLPattern is a regular expression the page's URL must match
	// before the window closes by itself.
	WaitForURLPattern string `json:"wait_for_url_pattern,omitempty"`
	// Hidden asks the window to load the page and run ExtractJS without
	// showing it.
	Hidden bool `json:"hidden,omitempty"`
	// JSRequired means the sign-in fails if the window cannot run ExtractJS.
	JSRequired bool `json:"js_required,omitempty"`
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
	Type         string `json:"type"`
	StepID       string `json:"step_id,omitempty"`
	Instructions string `json:"instructions,omitempty"`
	QR           string `json:"qr,omitempty"`
	Code         string `json:"code,omitempty"`
	ExpiresAt    int64  `json:"expires_at,omitempty"`
	// Fields are an input step's fields.
	Fields []Field `json:"fields,omitempty"`
	// Cookies is a cookies step's whole request of the sign-in window.
	Cookies *Cookies `json:"cookies,omitempty"`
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

// The codes an account.state event can carry. A Session passes one of
// these to Sink.State and never text from a library, which could hold an ID.
const (
	// StateCodeNone goes with every state that is not a failure.
	StateCodeNone = ""
	// StateCodeNetworkUnreachable: the connection dropped and the Network's
	// library is reconnecting.
	StateCodeNetworkUnreachable = "network_unreachable"
	// StateCodeSignedOutByNetwork: the Network ended the sign-in. Only a new
	// sign-in brings the account back.
	StateCodeSignedOutByNetwork = "signed_out_by_network"
	// StateCodeInternal: a failure the program has no name for. With the
	// error state it is retried, as the README says.
	StateCodeInternal = "internal"
	// StateCodeStoppedByNetwork: the Network refused the connection in a way
	// a retry cannot fix, such as another client taking it over or a client
	// that is out of date. It is not retried.
	StateCodeStoppedByNetwork = "stopped_by_network"
	// StateCodeTemporarilyBanned: the Network has banned the account for a
	// time. The sign-in is still good, so a new sign-in is the wrong answer.
	// It is not retried: the Owner waits out the ban and starts the program
	// again.
	StateCodeTemporarilyBanned = "temporarily_banned"
	// StateCodeFolderDidNotOpen: the account's folder could not be opened at
	// start. It is not retried until the program starts again.
	StateCodeFolderDidNotOpen = "folder_did_not_open"
)

// FixedStateCode returns code when it is one of the fixed codes, and
// StateCodeInternal for anything else.
func FixedStateCode(code string) string {
	switch code {
	case StateCodeNone, StateCodeNetworkUnreachable, StateCodeSignedOutByNetwork, StateCodeInternal, StateCodeStoppedByNetwork, StateCodeTemporarilyBanned, StateCodeFolderDidNotOpen:
		return code
	}
	return StateCodeInternal
}

// Outgoing is a message to send.
type Outgoing struct {
	Text     string
	FilePath string
	FileName string
	Mime     string
	ReplyTo  *store.Message
	// Pressed is send's pressed: the Owner pressed this send himself. Only a
	// pressed text may go into a message request, which it accepts.
	Pressed bool
}

// Sent is what the Network reports about a message it accepted.
type Sent struct {
	ID     string
	Part   string
	Ref    string
	Sender string
	TS     int64
	// ReplyTo is the message the Network put the reply under, when it is not
	// the one asked for: on Slack a reply goes under its thread's first
	// message. Empty means the target asked for.
	ReplyTo string
	// NoReply says the Network sent the message as no reply, though one was
	// asked for: bridgev2 lost the target between the check and the send.
	NoReply bool
	// FileURI is the program's own copy of a file the Owner sent, which
	// file.get serves: the sending device gets no echo carrying the
	// Network's copy, so without it his own photo could not be shown.
	FileURI string
	// Width and Height are a sent image's, read from that copy.
	Width, Height int
}

// SeveralReactions is a Session whose Network keeps every reaction the
// account adds to a message, as Slack does, where the others keep one per
// person and a new one replaces the last.
type SeveralReactions interface {
	KeepsSeveralReactions() bool
}

func keepsSeveralReactions(sess Session) bool {
	r, ok := sess.(SeveralReactions)
	return ok && r.KeepsSeveralReactions()
}

// NotSentError wraps a failure where the Network is sure nothing was sent.
// Any other error from a write leaves the outcome unsure. Refusal, when set,
// says why the Network refused it.
type NotSentError struct {
	Err     error
	Refusal *Refusal
}

func (e *NotSentError) Error() string { return "not sent: " + e.Err.Error() }
func (e *NotSentError) Unwrap() error { return e.Err }

// NotSent marks err as a sure failure.
func NotSent(err error) error { return &NotSentError{Err: err} }

// Refusal is why a Network answered a write with a refusal: Reason is one of
// the Refusal reasons, and Status the Network's own status for it, omitted
// when it gave none. The Network's own error text isn't kept, since it could
// hold an ID.
type Refusal struct {
	Reason string `json:"reason"`
	Status int    `json:"status,omitempty"`
}

// Refusal reasons. RefusalRefused is about the request, such as a person
// the account may not message; the other three are about the account.
const (
	RefusalRefused     = "refused"
	RefusalRateLimited = "rate_limited"
	RefusalBlocked     = "blocked"
	RefusalSignedOut   = "signed_out"
)

// NotSentFor marks err as a sure failure the Network refused, for r.
func NotSentFor(err error, r Refusal) error { return &NotSentError{Err: err, Refusal: &r} }

// RefusalOf is why a sure failure was refused, or nil.
func RefusalOf(err error) *Refusal {
	var ns *NotSentError
	if errors.As(err, &ns) {
		return ns.Refusal
	}
	return nil
}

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

// Handle kinds.
const (
	// HandlePhone: Value is a phone number in international form, "+" and digits.
	HandlePhone = "phone"
	// HandleNetworkID: Value is the Network's own ID for the person, which
	// means nothing outside that Network.
	HandleNetworkID = "network_id"
)

// Handle is how a person can be recognised outside the Network: by a phone
// number when the Network's ID is one, and by the Network's ID otherwise.
type Handle struct {
	Kind  string `json:"kind"`
	Value string `json:"value"`
}

// NetworkIDHandle is the Handle of an ID that is not known to be a phone number.
func NetworkIDHandle(user string) Handle { return Handle{Kind: HandleNetworkID, Value: user} }

// Sink is how a Session tells the program what happened. Chat arguments are
// the Network's own Chat IDs.
type Sink interface {
	// State takes one of the StateCode constants as its code.
	State(state, code string)
	ChatChanged(chat, reason string)
	ChatGone(chat string)
	MessageNew(m store.Message)
	MessageChanged(chat, id, part string)
	MessageGone(chat, id, part string)
	Progress(p Progress)
	// Typing says sender is typing in chat, or has stopped when typing is
	// false. timeout is how long the Network says it lasts without another.
	// It goes out as a live line and is never stored.
	Typing(chat, sender string, typing bool, timeout time.Duration)
}

// Network is one messaging service.
type Network interface {
	Name() string
	Flows() []Flow
	// Open starts a Session on one account folder. The folder may hold a
	// signed-in account, or be empty and waiting for a sign-in.
	Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error)
	// OpenKept opens an account folder that holds only kept history: the
	// account signed out and its keys are gone. The Session answers from the
	// store and refuses every write, sign-in and fetch. A KeptSession is one.
	OpenKept(ctx context.Context, dir string, st *store.Store, account string) (Session, error)
	// HoldsSignIn reports whether an account folder that is not open still
	// holds what the Network's connector signs in with. It answers true when
	// it cannot tell, because false lets the program remove what is there.
	HoldsSignIn(dir string) bool
}

// SignOutTeller is a Session that knows whether the Network took its
// sign-out. Logout's nil says less: bridgev2 does not return a connector's
// failure to reach the Network.
type SignOutTeller interface {
	// SignOut is Logout, and reports whether the Network was told.
	SignOut(ctx context.Context) bool
}

// LoginAuthorizer is a Session that knows, while LoginWait still waits, that
// the Network has authorized the sign-in already. A wait cut short then would
// give no account to sign out, and the Network would go on listing the device.
type LoginAuthorizer interface {
	LoginAuthorized() bool
}

// ErrSignedOut is what a KeptSession answers to anything that needs the
// Network.
var ErrSignedOut = errors.New("the account signed out and kept its history")

// KeptSession is the Session of an account that signed out and kept its
// history. It holds no sign-in, so it can reach nothing on the Network.
type KeptSession struct {
	Name string
	// HandleOf is the Network's rule for its user IDs. Nil gives every ID as
	// a network_id Handle.
	HandleOf func(user string) Handle
	// StoredFile returns the path of a message's file when it was fetched
	// before the account signed out, and "" otherwise. May be nil.
	StoredFile func(m store.Message, dir string) string
	// Pictures names a custom emoji by a stored reaction key with no
	// sign-in, as Slack's keys hold the emoji, or gives "" for both. Its
	// picture comes only from StoredFile. May be nil.
	Pictures func(chat, key string) (name, uri string)
}

// ReactionPicture implements ReactionPictures through Pictures.
func (k *KeptSession) ReactionPicture(_ context.Context, chat, key string) (name, uri string) {
	if k.Pictures == nil {
		return "", ""
	}
	return k.Pictures(chat, key)
}

func (k *KeptSession) Account() string              { return k.Name }
func (k *KeptSession) OwnChats() []string           { return nil }
func (k *KeptSession) IsOwnChat(string) bool        { return false }
func (k *KeptSession) LoginCancel()                 {}
func (k *KeptSession) Logout(context.Context) error { return ErrSignedOut }
func (k *KeptSession) Close()                       {}

func (k *KeptSession) LoginStart(context.Context, string) (*Step, error) { return nil, ErrSignedOut }
func (k *KeptSession) LoginWait(context.Context) (*Step, error)          { return nil, ErrSignedOut }
func (k *KeptSession) LoginSubmit(context.Context, map[string]string) (*Step, error) {
	return nil, ErrSignedOut
}
func (k *KeptSession) Send(context.Context, string, Outgoing) (*Sent, error) {
	return nil, NotSent(ErrSignedOut)
}
func (k *KeptSession) React(context.Context, string, store.Message, string) (string, error) {
	return "", NotSent(ErrSignedOut)
}
func (k *KeptSession) Unreact(context.Context, string, store.Message, string) (string, error) {
	return "", NotSent(ErrSignedOut)
}
func (k *KeptSession) MarkRead(context.Context, string, *store.Message, bool) error {
	return NotSent(ErrSignedOut)
}
func (k *KeptSession) FetchOlder(context.Context, string) error { return ErrSignedOut }

// ReachedStart is false: what the Network said about a Chat's history was
// kept with the sign-in, and went with it.
func (k *KeptSession) ReachedStart(context.Context, string) bool { return false }

func (k *KeptSession) Handle(user string) Handle {
	if k.HandleOf == nil {
		return NetworkIDHandle(user)
	}
	return k.HandleOf(user)
}

func (k *KeptSession) File(_ context.Context, m store.Message, dir string) (string, error) {
	if k.StoredFile != nil {
		if path := k.StoredFile(m, dir); path != "" {
			return path, nil
		}
	}
	return "", ErrSignedOut
}

// What hello says each Network's writes may reach.
const (
	// WritesOwnChatOnly: only the account's own Chat, with OwnMessages's one
	// exception.
	WritesOwnChatOnly = "own_chat_only"
	// WritesAnyChat: any Chat the account is in that the Network has sent,
	// and that is not a message request.
	WritesAnyChat = "any_chat"
	// WritesCreatedChats: the own Chat, and each Chat a chats.create on the
	// account gave that is not a message request, with OwnMessages's one
	// exception everywhere else (LinkedIn, decision 39 of 2026-11-24).
	WritesCreatedChats = "created_chats"
	// WritesExistingChats: as WritesAnyChat for every write to a Chat the
	// Network has sent, but no chats.create and no contacts.check (Instagram,
	// the Owner's decision of 2026-11-26).
	WritesExistingChats = "existing_chats"
	// WritesExistingAndCreatedChats: WritesExistingChats and
	// WritesCreatedChats together (LinkedIn, the Owner's decision of
	// 2026-12-06, and X, decision 43). No contacts.check.
	WritesExistingAndCreatedChats = "existing_and_created_chats"
)

// reachesSentChats reports whether writes, a WritesOf value, reach the Chats
// the Network has sent, as the Session's CanWrite says.
func reachesSentChats(writes string) bool {
	return writes == WritesAnyChat || writes == WritesExistingChats || writes == WritesExistingAndCreatedChats
}

// reachesCreatedChats reports whether writes, a WritesOf value, reach the
// Chats a chats.create gave, as the Session's IsCreatedChat says.
func reachesCreatedChats(writes string) bool {
	return writes == WritesCreatedChats || writes == WritesExistingAndCreatedChats
}

// WriteScope is a Network that says which Chats its writes may reach. A
// Network that is not one, or that says anything but WritesAnyChat or
// WritesCreatedChats, writes to the own Chat only.
type WriteScope interface {
	Writes() string
}

// WritesOf is what hello says n's writes may reach.
func WritesOf(n Network) string {
	if ws, ok := n.(WriteScope); ok {
		switch w := ws.Writes(); w {
		case WritesAnyChat, WritesCreatedChats, WritesExistingChats, WritesExistingAndCreatedChats:
			return w
		}
	}
	return WritesOwnChatOnly
}

// Whether a new group on a Network takes a name.
const (
	GroupNameRequired = "required"
	GroupNameOptional = "optional"
	// GroupNameNone: the Network's groups have no name of their own, so
	// chats.create takes none (Slack's group DMs).
	GroupNameNone = "none"
)

// GroupRule is what a Network's new groups need. hello carries it per
// Network as groups, so a caller knows before it asks.
type GroupRule struct {
	Name string `json:"name"`
	// Least and Most count the members besides the account.
	Least int `json:"least"`
	Most  int `json:"most"`
}

// GroupScope is a Network that says whether chats.create makes a group.
type GroupScope interface {
	Groups() *GroupRule
}

// GroupsOf is what hello says about n's new groups: nil when the program
// makes none there.
func GroupsOf(n Network) *GroupRule {
	if gs, ok := n.(GroupScope); ok {
		return gs.Groups()
	}
	return nil
}

// SentKeeper is a Network whose edit and delete reach only the own Chat and
// the Chats chats.create gave, though its other writes reach every Chat it
// sent.
type SentKeeper interface {
	KeepsSentChats() bool
}

// CreatedChats is a Session on a Network whose writes reach the Chats
// chats.create gave. The gate asks it only when the Network says
// WritesCreatedChats.
type CreatedChats interface {
	// IsCreatedChat reports whether a chats.create on the account gave chat,
	// the store still holds it, and it is not a message request.
	IsCreatedChat(chat string) bool
}

// MemberChecker is a Session that says which user IDs chats.create may take
// on a Network whose writes don't reach any Chat. Those Networks check no
// phone numbers, so this is the only check on a member before the Network
// is asked. A Session that is not one answers chats.create there with
// unsupported.
type MemberChecker interface {
	ValidMember(user string) bool
}

// ChatWriter is a Session on a Network whose writes may reach any Chat.
// The gate asks it only when the Network says WritesAnyChat or
// WritesExistingChats.
type ChatWriter interface {
	// CanWrite reports whether a write may go to chat: a Chat the Network
	// has sent to this sign-in that is not a message request (a text send
	// may still reach one, as RequestSender says). It doesn't
	// check that the account is still a member; the Network refuses a write
	// to a group the account left.
	CanWrite(chat string) bool
}

// ChatReader is a Session that says which Chats a read mark may reach. A
// read mark never accepts a message request (no connector's read receipt
// handler does, and bridgev2 accepts one only before a message or a
// reaction, or the connector with the message itself), so it reaches the
// Chats CanWrite and IsCreatedChat allow and the message requests among the
// Chats the Network sent too.
type ChatReader interface {
	// CanRead reports whether markRead may go to chat: CanWrite's or
	// IsCreatedChat's rule, with a message request let through.
	CanRead(chat string) bool
}

// RequestSender is a Session that says which message requests a text send
// may go to. Sending into a request accepts it, so only a Network whose
// Adapter opts in takes one: LinkedIn, whose connector accepts with the
// message itself (the Owner's decision of 2026-12-11), and X, where the
// Session makes the connector's accept first and sends only once it went
// through (decision 43). Every other write, a send with a file among them,
// stays shut there. The gate
// asks it only where guardChat refuses, on a Network whose writes reach the
// Chats it sent.
type RequestSender interface {
	// CanSendToRequest reports whether a text message, with or without a
	// reply target, may go to chat: a Chat the Network sent that bridgev2
	// holds with a room and flags as a message request, on a Network whose
	// connector says it accepts the request in the way its Adapter takes.
	CanSendToRequest(chat string) bool
}

// OwnMessages is a Session on a Network where the account owns no Chat but
// may react to a message it sent itself, such as LinkedIn and X. A reaction
// and its removal on such a message are the only writes it lets out of the
// own Chat: guardReaction asks it, and every other write stays refused.
type OwnMessages interface {
	// IsOwnMessage reports whether one stored part is a message the account
	// itself sent in chat, by the Network's own record and not the store's.
	IsOwnMessage(ctx context.Context, chat string, target store.Message) bool
}

// Profile is the account's own name, handle and picture as its Network gave
// them, at sign-in or since. Any field may be empty: WhatsApp gives a phone
// number and no username, LinkedIn a name and no username.
type Profile struct {
	Name     string
	Username string
	Phone    string
	Email    string
	// Avatar is the picture's content URI, which File fetches. It never
	// leaves the program: accounts gives only its opaque name.
	Avatar string
	// TeamName is the name of the workspace the account belongs to, on a
	// Network where one sign-in is one workspace (Slack).
	TeamName string
}

// MemberPictures is a Session that knows the pictures of the people in its
// Chats. A Session that is not one, such as a KeptSession, has none, and a
// member's avatar is left out.
type MemberPictures interface {
	// MemberAvatar is the content URI of a user's picture, which File
	// fetches, or "" when the Network gave none. It never leaves the
	// program: chats.get gives only its opaque name.
	MemberAvatar(ctx context.Context, user string) string
}

// ReactionPictures is a Session that knows a custom emoji behind a stored
// reaction key in a Chat: a Slack workspace's emoji, kept as its picture's content
// URI, or a Roam emoji, kept as its ":code:". The key itself stays as
// stored; this only names and draws it.
type ReactionPictures interface {
	// ReactionPicture is the emoji's shortcode with no colons and the
	// content URI of its picture, which File fetches, or "" for both when
	// the key is no custom emoji the Session knows. The URI never leaves
	// the program: messages give only its opaque name.
	ReactionPicture(ctx context.Context, chat, key string) (name, uri string)
}

// CustomEmoji is a Session whose Network reacts with a workspace's custom
// emoji, named by its key: on Slack the picture's content URI
// (IsCustomEmojiKey), which the connector maps back to the emoji's
// shortcode, and on Roam its name (IsNamedEmojiKey), which the connector
// sends with the code of its picture in the Chat. A Session that is not
// one, or whose TakesCustomEmoji is false, answers a custom key in react or
// unreact with unsupported before the key is used.
type CustomEmoji interface {
	TakesCustomEmoji() bool
	// KnowsCustomEmoji reports whether the Network's connector knows key as
	// one of this account's custom emoji in chat, so a reaction with it goes
	// out as that emoji with its picture. react answers a key it doesn't
	// know with bad_request before the key is used, and a lookup that
	// failed with its error (internal), since the key may be good.
	KnowsCustomEmoji(ctx context.Context, chat, key string) (bool, error)
	// OwnsCustomEmoji reports whether key names an emoji of this account's
	// own workspace, whether or not the connector still knows it. unreact
	// answers any other key with bad_request before the key is used, since
	// another workspace's emoji can share a name with one of this one's.
	OwnsCustomEmoji(key string) bool
}

// CustomEmojiScope is a Network whose Sessions take custom emoji
// (CustomEmoji), so hello can say so before any account signs in.
type CustomEmojiScope interface {
	ReactsWithCustomEmoji() bool
}

// CustomEmojiOf is what hello says about n's custom emoji.
func CustomEmojiOf(n Network) bool {
	cs, ok := n.(CustomEmojiScope)
	return ok && cs.ReactsWithCustomEmoji()
}

func takesCustomEmoji(sess Session) (CustomEmoji, bool) {
	ce, ok := sess.(CustomEmoji)
	return ce, ok && ce.TakesCustomEmoji()
}

// MentionMarker is a Network whose messages say whether they mention the
// account (Slack). Its Chat rows then carry unread_mentions, and its
// messages mentions_me. On any other Network both are absent.
type MentionMarker interface {
	MarksMentions() bool
}

func marksMentions(n Network) bool {
	mm, ok := n.(MentionMarker)
	return ok && mm.MarksMentions()
}

// Profiler is a Session that knows its account's own profile. A Session that
// is not one, such as a KeptSession, has none, and accounts leaves its
// fields out.
type Profiler interface {
	Profile(ctx context.Context) Profile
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
	// React adds the account's reaction to one part of a message and returns
	// the reaction's bridge handle, or "" when there is none.
	React(ctx context.Context, chat string, target store.Message, emoji string) (string, error)
	// Unreact takes back the account's own reaction on one part of a message
	// and returns the bridge handle of the reaction it took back, or "".
	// emoji, when not "", names which of the account's reactions: a Unicode
	// emoji or a custom emoji's key, as react takes them. With "" it takes
	// back any one of them.
	Unreact(ctx context.Context, chat string, target store.Message, emoji string) (string, error)
	// MarkRead marks the Chat read through upTo. cutoff says upTo is the
	// caller's own limit (markRead's up_to), past which nothing may be
	// marked; without it upTo is the newest stored message, and the mark
	// means the whole Chat.
	MarkRead(ctx context.Context, chat string, upTo *store.Message, cutoff bool) error
	// FetchOlder asks the Network for messages older than the stored ones.
	FetchOlder(ctx context.Context, chat string) error
	// ReachedStart reports whether the Network has said that it holds no
	// history older than what the Chat has stored. It is false until the
	// Network says so, and an empty page is never taken as that.
	ReachedStart(ctx context.Context, chat string) bool
	// Handle turns one of the Network's user IDs into a Handle. Each Network
	// has its own rule for which IDs are phone numbers.
	Handle(user string) Handle
	// File puts a message's attachment in dir and returns its path.
	File(ctx context.Context, m store.Message, dir string) (string, error)

	Close()
}

// Editor is a Session that may change the text of a message the account
// sent. Every bridge Session has Edit, so TakesEdits says whether its
// Network's connector takes edits at all. A Session that is not one, or
// whose TakesEdits is false, answers edit with unsupported before the key is
// used. A Chat whose own rules refuse the edit, such as one past the
// Network's time for it, answers not_done.
type Editor interface {
	TakesEdits() bool
	Edit(ctx context.Context, chat string, target store.Message, text string) error
}

// Deleter is a Session that may remove a message the account sent, for
// everyone in the Chat. It answers as Editor does: unsupported before the
// key is used when TakesDeletes is false, and not_done when the Chat's own
// rules refuse.
type Deleter interface {
	TakesDeletes() bool
	Delete(ctx context.Context, chat string, target store.Message) error
}

// Leaver is a Session that may take the account out of a group or a channel
// at the Network (chats.leave). A Session that is not one answers
// chats.leave with unsupported before the key is used.
type Leaver interface {
	// CanLeave reports whether the account may leave chat now: a Chat the
	// Network sent to this sign-in, of a kind its Network lets the account
	// leave (a group or a channel, and on X a one-to-one Chat too), never a
	// message request.
	CanLeave(chat string) bool
	// Leave takes the account out of chat at the Network, and owns chat's
	// leave mark (store.MarkLeaving) from start to end: it marks the Chat
	// leaving just before the Network is asked, then marks it left and
	// calls the Sink's ChatGone once the Network takes the leave, clears a
	// mark it made when the Network surely refuses, and keeps the mark when
	// the answer is lost. A NotSent error says the Network surely did not
	// take it; any other error leaves the outcome unsure.
	Leave(ctx context.Context, chat string) error
}

// LeaveScope is a Network that says whether chats.leave can leave any of
// its Chats. hello carries it per Network as leave, beside writes, so a
// caller tells a Network that leaves nothing from a Chat it may not leave.
type LeaveScope interface {
	Leaves() bool
}

// LeavesOf is what hello says about n's leave.
func LeavesOf(n Network) bool {
	ls, ok := n.(LeaveScope)
	return ok && ls.Leaves()
}

// Muter is a Session that may mute a Chat for the account (chats.mute). A
// Session that is not one answers chats.mute with unsupported before the
// key is used.
type Muter interface {
	// Mute mutes chat with no end when until is -1, and unmutes it when
	// until is 0. It reaches the Network where the Network has a mute of
	// its own; where it has none, the mute is Companion's own and asks no
	// one. Once the Network took it, or at once where there is no Network
	// mute, Mute runs took, which stores the mute, in the Chat's turn: a
	// mute the Network reports in a later turn then lands after it, never
	// under it. When took fails where there is no Network mute, Mute
	// answers NotSent, since nothing took the mute; after the Network took
	// it, Mute answers took's error as it is, which reads as unsure. A
	// NotSent error says the Network surely did not take the mute, and any
	// other error leaves the outcome unsure; took has not run after
	// either, unless its own failure is the error.
	Mute(ctx context.Context, chat string, until int64, took func() error) error
}

// Tagger is a Session that may pin and unpin a Chat for the account
// (chats.tag). A Session that is not one answers chats.tag with unsupported
// before the key is used.
type Tagger interface {
	// Tag gives chat the one tag tag, store.TagPinned to pin it, or none
	// when tag is empty. It reaches the Network where the Network has a pin
	// (or a star) of its own; where it has none, the pin is Companion's own
	// and asks no one. took, its answer and its errors read as Muter.Mute's.
	Tag(ctx context.Context, chat, tag string, took func() error) error
}
