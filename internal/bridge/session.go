package bridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/picture"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/safe"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Adapter is what one Network adds on top of bridgev2.
type Adapter interface {
	Name() string
	Flows() []core.Flow
	// Connector builds a fresh connector for one account folder.
	Connector() (bridgev2.NetworkConnector, error)
	// OwnChats lists the portal IDs of the account's own Chat, preferred first.
	OwnChats(login *bridgev2.UserLogin) []networkid.PortalID
	// IsOwnChat reports whether a portal is the account's own Chat.
	IsOwnChat(login *bridgev2.UserLogin, portal networkid.PortalID) bool
	// Self is the account's own user ID on the Network, or "" when it is not known.
	Self(login *bridgev2.UserLogin) networkid.UserID
	// Handle says what one of the Network's user IDs is: a phone number, or
	// an ID that means nothing outside the Network. It must never give a
	// hidden ID as a phone number.
	Handle(user networkid.UserID) core.Handle
	// HistoryComplete reports whether the Network itself said it holds no
	// history for the Chat older than what it has sent. It is false whenever
	// the Network did not say so.
	HistoryComplete(ctx context.Context, login *bridgev2.UserLogin, portal networkid.PortalID) bool
	// CodeLifetime is how long the nth code of a sign-in stays valid.
	CodeLifetime(n int) time.Duration
	// Watch is called once per signed-in login. percent reports the
	// Network's own history progress from 0 to 100.
	Watch(login *bridgev2.UserLogin, percent func(int))
}

// LogLeveler is an Adapter whose connector logs more at trace level than the
// debug log may hold. Its debug log stops at LogLevel.
type LogLeveler interface {
	LogLevel() zerolog.Level
}

// Network makes a core.Network out of an Adapter.
type Network struct {
	Adapter Adapter
	// DebugLog receives the libraries' full logs, which hold IDs. Nil drops them.
	DebugLog io.Writer
	// CallLog receives one line of counts, by call and event type, each time
	// they change and at most twice a minute. It holds no names, numbers,
	// text or IDs, so it may be stderr. Nil drops the counts.
	CallLog io.Writer
}

func (n *Network) Name() string { return n.Adapter.Name() }

// bridgeDB is the one file of an account folder a connector's sign-in is in.
const bridgeDB = "bridge.db"

// HoldsSignIn implements core.Network. Every Adapter answers alike: each
// connector keeps its sign-in on bridgev2's login row or in tables of its
// own, all in bridge.db, and the only other thing written in an account
// folder besides the program's own store and marks is files/.
func (n *Network) HoldsSignIn(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, bridgeDB))
	return !errors.Is(err, fs.ErrNotExist)
}

// OpenKept implements core.Network. A folder with kept history has no
// bridge.db, so no bridge runs: the Session reads Handles by the Adapter's
// rule, custom emoji by what their keys hold (Slack's), and files from
// what was fetched before the sign-out.
func (n *Network) OpenKept(ctx context.Context, dir string, st *store.Store, account string) (core.Session, error) {
	files := &matrix{dir: dir}
	var pictures func(chat, key string) (string, string)
	if rp, ok := n.Adapter.(ReactionPicturer); ok {
		// With no login, only an Adapter whose keys hold the emoji answers.
		pictures = func(chat, key string) (string, string) {
			return rp.ReactionPicture(context.Background(), nil, chat, key)
		}
	}
	return &core.KeptSession{
		Pictures: pictures,
		Name:     account,
		HandleOf: func(user string) core.Handle { return n.Adapter.Handle(networkid.UserID(user)) },
		StoredFile: func(m store.Message, fetched string) string {
			if m.File == nil || m.File.URI == "" {
				return ""
			}
			path := files.localPath(id.ContentURIString(m.File.URI))
			if path == "" {
				path = fetchedPath(m.File.URI, fetched)
			}
			if info, err := os.Stat(path); err != nil || info.IsDir() {
				return ""
			}
			return path
		},
	}, nil
}

// fetchedPath is where file.get puts a file it fetched from the Network.
func fetchedPath(uri, dir string) string {
	sum := sha256.Sum256([]byte(uri))
	return filepath.Join(dir, "d"+hex.EncodeToString(sum[:16]))
}
func (n *Network) Flows() []core.Flow { return n.Adapter.Flows() }

// AnyChatWriter is an Adapter whose Network lets writes reach any Chat the
// account is in, not only its own. WhatsApp is one. Every other Adapter
// keeps the own Chat only.
type AnyChatWriter interface {
	WritesAnyChat() bool
}

func writesAnyChat(ad Adapter) bool {
	w, ok := ad.(AnyChatWriter)
	return ok && w.WritesAnyChat()
}

// ExistingChatWriter is an Adapter whose Network lets writes reach any Chat
// the Network has sent, as AnyChatWriter's do, but starts no Chat and checks
// no numbers (decision of 2026-11-26). Instagram and Slack are two.
// LinkedIn and X are ones too, and CreatedChatWriters, so they also start
// one-to-one Chats.
type ExistingChatWriter interface {
	WritesExistingChats() bool
}

func writesExistingChats(ad Adapter) bool {
	w, ok := ad.(ExistingChatWriter)
	return ok && w.WritesExistingChats() && !writesAnyChat(ad)
}

// RequestTextSender is an Adapter whose Network may take a text message
// into a message request, which accepts it. LinkedIn's connector accepts a
// request with the message itself, in the one call that sends it (the
// Owner's decision of 2026-12-11). X's accepts by a separate call before
// the message, which the program makes itself (RequestAccepter). Instagram
// is neither, so its requests stay shut.
type RequestTextSender interface {
	SendsIntoRequests() bool
}

func sendsIntoRequests(ad Adapter) bool {
	r, ok := ad.(RequestTextSender)
	return ok && r.SendsIntoRequests()
}

// RequestAccepter is a RequestTextSender whose connector accepts a message
// request by a separate call (bridgev2's MessageRequestAcceptingNetworkAPI)
// and not with the message. X is the one. bridgev2 would make that call
// before the message and send the message even when the accept failed, so
// the program makes it first itself (acceptRequest), and a text goes only
// once the accept went through.
type RequestAccepter interface {
	AcceptsRequestsFirst() bool
}

func acceptsRequestsFirst(ad Adapter) bool {
	r, ok := ad.(RequestAccepter)
	return ok && r.AcceptsRequestsFirst() && sendsIntoRequests(ad)
}

// CreateRefuser is a CreatedChatWriter or a GroupMaker that can tell, from the error its
// connector's create gave, that the Network answered the one request that
// could have sent anything with a refusal, so nothing was sent. It answers
// false for anything else, which stays unsure.
type CreateRefuser interface {
	CreateRefused(err error) (core.Refusal, bool)
}

// CreatedChatWriter is an Adapter whose Network lets writes reach, besides
// the own Chat, a one-to-one Chat chats.create gave (decision 39 of
// 2026-11-24 for LinkedIn, decision 43 for X).
type CreatedChatWriter interface {
	WritesCreatedChats() bool
	// ValidMember reports whether chats.create may take user as its one
	// member: a user ID in the Network's own shape.
	ValidMember(user networkid.UserID) bool
	// OpeningText is the text the connector sends as the account when it
	// opens a conversation that did not exist, which the program deletes for
	// everyone before anything else goes, or "" when it sends none.
	OpeningText() string
}

func writesCreatedChats(ad Adapter) (CreatedChatWriter, bool) {
	w, ok := ad.(CreatedChatWriter)
	if !ok || !w.WritesCreatedChats() || writesAnyChat(ad) {
		return nil, false
	}
	return w, true
}

// GroupMaker is an Adapter, other than an AnyChatWriter, whose program makes
// groups (the Owner's decision of 2026-12-17, which widened decisions 39 and
// 43). One request of its create makes the group, and an error its
// CreateRefused doesn't read as the Network's refusal leaves the group
// unsure: it may exist.
type GroupMaker interface {
	GroupRule() core.GroupRule
	CreateRefuser
	// ValidMember reports whether a group may take user: a user ID in the
	// Network's own shape.
	ValidMember(user networkid.UserID) bool
	// GroupType is the connector's own name for the kind of group made.
	GroupType() string
}

func groupMaker(ad Adapter) (GroupMaker, bool) {
	g, ok := ad.(GroupMaker)
	return g, ok && !writesAnyChat(ad)
}

// GroupCreator is a GroupMaker whose connector makes no group, so the
// Adapter makes it. X is the one. MakeGroup marks each failure it knows made
// no group as a NotSentError, and any other leaves the group unsure.
type GroupCreator interface {
	MakeGroup(ctx context.Context, login *bridgev2.UserLogin, params *bridgev2.GroupCreateParams) (*bridgev2.CreateChatResponse, error)
}

// LateGroupNamer is a GroupMaker whose connector drops the name a create
// gives, so the program names the group once it is made. Instagram is one.
type LateGroupNamer interface {
	NamesGroupsLate() bool
}

// LoginMember is a GroupMaker whose user IDs belong to one login's
// workspace. Slack is one.
type LoginMember interface {
	MemberOf(login *bridgev2.UserLogin, user networkid.UserID) bool
}

// Groups implements core.GroupScope.
func (n *Network) Groups() *core.GroupRule {
	if writesAnyChat(n.Adapter) {
		return &core.GroupRule{Name: core.GroupNameRequired, Least: 1, Most: core.MaxGroupMembers}
	}
	if g, ok := groupMaker(n.Adapter); ok {
		rule := g.GroupRule()
		return &rule
	}
	return nil
}

// WorkspaceNetwork is an Adapter whose Network is Slack's shape: one
// sign-in is one workspace, a workspace has channels besides groups, and a
// message says whom it mentions. Its Chat rows say which are channels, its
// messages whether they mention the account, and its account its
// workspace's name.
type WorkspaceNetwork interface {
	// TeamName is the name of the workspace login belongs to, or "".
	TeamName(ctx context.Context, login *bridgev2.UserLogin) string
}

func workspaceNetwork(ad Adapter) (WorkspaceNetwork, bool) {
	w, ok := ad.(WorkspaceNetwork)
	return w, ok
}

// MarksMentions implements core.MentionMarker.
func (n *Network) MarksMentions() bool {
	_, ok := workspaceNetwork(n.Adapter)
	return ok
}

// ReplyQuoter is an Adapter whose connector asks for the message a reply
// answers, and sends the reply as a plain message when it gets none.
// LinkedIn is one.
type ReplyQuoter interface {
	QuotesReplies() bool
}

// ShortcodeNetwork is an Adapter whose messages can hold emoji as
// :shortcodes: that the Network's own app shows as the emoji, and that its
// connector leaves as they are in some places (Slack, in a message's
// header). The stand-in puts the emoji in their place before it stores a
// message.
type ShortcodeNetwork interface {
	// Emoji is the Unicode emoji for a shortcode named without its colons,
	// or "" when it names none, such as a workspace's own emoji.
	Emoji(shortcode string) string
}

// BackfillTuner is an Adapter that changes the history settings every
// account folder runs with, for its Network alone.
type BackfillTuner interface {
	TuneBackfill(cfg *bridgeconfig.BackfillConfig)
}

// Writes implements core.WriteScope.
func (n *Network) Writes() string {
	if writesAnyChat(n.Adapter) {
		return core.WritesAnyChat
	}
	_, created := writesCreatedChats(n.Adapter)
	switch existing := writesExistingChats(n.Adapter); {
	case existing && created:
		return core.WritesExistingAndCreatedChats
	case existing:
		return core.WritesExistingChats
	case created:
		return core.WritesCreatedChats
	}
	return core.WritesOwnChatOnly
}

// KeepsSentChats implements core.SentKeeper for LinkedIn and X.
func (n *Network) KeepsSentChats() bool { return reactsOnOwnMessages(n.Adapter) }

// Session is one account folder running one bridge.
type Session struct {
	// leaving holds a lock per Chat, by the Chat's ID: a leave holds it
	// whole, and deliver holds it for reading, so no write reaches the
	// Network after a leave it waited on (chatLock).
	leaving sync.Map
	// refused sees the connector log, on the login's own log, that the
	// Network did not take a sign-out. Nil when it uses the call's.
	refused *errorSeen
	ad      Adapter
	br      *bridgev2.Bridge
	conn    bridgev2.NetworkConnector
	mx      *matrix
	st      *store.Store
	dir     string

	mu       sync.Mutex
	proc     bridgev2.LoginProcess
	lastStep bridgev2.LoginStepType
	codes    int
	watched  map[*bridgev2.UserLogin]bool
	closed   bool

	callLog  io.Writer
	stopLog  chan struct{}
	logEnded chan struct{}
}

const callLogEvery = 30 * time.Second

// stopTimeout is how long Close waits for the Network to disconnect. It is
// a variable so a test can shorten the wait.
var stopTimeout = 10 * time.Second

// logCalls writes the stand-in's counts while the Session runs, and once
// more when it closes.
func (s *Session) logCalls() {
	defer close(s.logEnded)
	defer safe.Catch("the call counts")
	tick := time.NewTicker(callLogEvery)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			s.writeCalls()
		case <-s.stopLog:
			s.writeCalls()
			return
		}
	}
}

func (s *Session) writeCalls() {
	if line, changed := s.mx.calls.line(); changed {
		fmt.Fprintln(s.callLog, "companion-bridges: "+s.ad.Name()+" bridge calls: "+line)
	}
}

// errorRetry is how long an account stays in the error state before the
// program reconnects it. bridgev2 adds or takes away up to a fifth.
const errorRetry = 2 * time.Minute

// bridgeConfig is the bridgev2 configuration every account folder runs with.
func bridgeConfig() *bridgeconfig.BridgeConfig {
	// bridgev2 runs a message that starts with the command prefix as a bridge
	// command and does not send it. Nothing here may run commands, and the
	// prefix is one no message can start with by accident.
	all := &bridgeconfig.Permissions{SendEvents: true, Commands: false, Login: true, DoublePuppet: true}
	// PortalEventBuffer stays 0: a send is then handled in line and
	// QueueMatrixEvent returns its real result.
	return &bridgeconfig.BridgeConfig{
		CommandPrefix: commandPrefix,
		// An account in the error state reconnects by itself: bridgev2
		// disconnects and connects again after errorRetry, and again after
		// each failure, until it connects. It makes no retry when the
		// connector says one cannot help, which reads as stopped_by_network.
		UnknownErrorAutoReconnect:     errorRetry,
		UnknownErrorMaxAutoReconnects: 1 << 30,
		// One-to-one Chats get their own names, so Companion can list them.
		PrivateChatPortalMeta: true,
		Permissions:           bridgeconfig.PermissionConfig{string(ownerMXID): all},
		Backfill: bridgeconfig.BackfillConfig{
			Enabled:              true,
			MaxInitialMessages:   50,
			MaxCatchupMessages:   500,
			UnreadHoursThreshold: 720,
			// The queue brings in the rest of the history the phone sent,
			// one page per Chat at a time, in the background.
			Queue: bridgeconfig.BackfillQueueConfig{Enabled: true, BatchSize: 100, BatchDelay: 1, MaxBatches: -1},
		},
	}
}

// bridgeConfigFor is bridgeConfig with the Adapter's own history settings.
func bridgeConfigFor(ad Adapter) *bridgeconfig.BridgeConfig {
	cfg := bridgeConfig()
	if t, ok := ad.(BackfillTuner); ok {
		t.TuneBackfill(&cfg.Backfill)
	}
	return cfg
}

// Open starts the bridge in dir. It connects any account already signed in there.
func (n *Network) Open(ctx context.Context, dir string, st *store.Store, sink core.Sink) (core.Session, error) {
	raw, err := store.OpenDB(filepath.Join(dir, bridgeDB))
	if err != nil {
		return nil, err
	}
	db, err := dbutil.NewWithDB(raw, "sqlite")
	if err != nil {
		raw.Close()
		return nil, err
	}
	conn, err := n.Adapter.Connector()
	if err != nil {
		raw.Close()
		return nil, err
	}
	log := zerolog.Nop()
	if n.DebugLog != nil {
		log = zerolog.New(n.DebugLog).With().Timestamp().Logger()
		if ll, ok := n.Adapter.(LogLeveler); ok {
			log = log.Level(ll.LogLevel())
		}
	}
	var refused *errorSeen
	if t, ok := n.Adapter.(signOutTeller); ok && t.SignOutFailed() != "" {
		refused = &errorSeen{line: t.SignOutFailed()}
		if n.DebugLog == nil {
			// A logger that is off runs no hook.
			log = zerolog.New(io.Discard).Level(zerolog.ErrorLevel)
		}
		log = log.Hook(refused)
	}
	s := &Session{refused: refused, ad: n.Adapter, conn: conn, st: st, dir: dir, watched: map[*bridgev2.UserLogin]bool{}}
	s.mx = &matrix{st: st, sink: sink, dir: dir}
	_, s.mx.channels = workspaceNetwork(n.Adapter)
	s.mx.mentions = s.mx.channels
	if q, ok := n.Adapter.(ReplyQuoter); ok {
		s.mx.quotes = q.QuotesReplies()
	}
	s.mx.threads = s.mx.channels
	if sc, ok := n.Adapter.(ShortcodeNetwork); ok {
		s.mx.emoji = sc.Emoji
	}
	s.mx.percent.Store(-1)
	s.mx.isOwn = s.isOwnUser
	s.mx.self = s.selfUser
	s.br = bridgev2.NewBridge(networkid.BridgeID(n.Adapter.Name()), db, log, bridgeConfigFor(n.Adapter), s.mx, conn, commands.NewProcessor)
	if dm, ok := conn.(bridgev2.DirectMediableNetwork); ok {
		// Files stay with the Network until file.get asks for one.
		dm.SetUseDirectMedia()
	}
	// bridgev2's Start, split so the request flags bridgev2 stored are kept
	// before any login connects: a change the Network reports while the
	// logins start is then told (requestFlag), not taken as the first look.
	startCtx := s.br.Log.WithContext(context.WithoutCancel(ctx))
	if err := s.br.StartConnectors(startCtx); err != nil {
		raw.Close()
		return nil, err
	}
	s.mx.seedRequests(startCtx)
	if err := s.br.StartLogins(startCtx); err != nil {
		raw.Close()
		return nil, err
	}
	go s.br.PostStart(startCtx)
	if login := s.login(); login != nil {
		s.watch(login)
	}
	s.seedMembers(ctx)
	if n.CallLog != nil {
		s.callLog, s.stopLog, s.logEnded = n.CallLog, make(chan struct{}), make(chan struct{})
		go s.logCalls()
	}
	return s, nil
}

func (s *Session) login() *bridgev2.UserLogin {
	logins := s.br.GetAllCachedUserLogins()
	if len(logins) == 0 {
		return nil
	}
	return logins[0]
}

func (s *Session) watch(login *bridgev2.UserLogin) {
	s.mu.Lock()
	seen := s.watched[login]
	s.watched[login] = true
	s.mu.Unlock()
	if seen {
		return
	}
	s.ad.Watch(login, func(percent int) {
		defer safe.Catch("a history progress notice")
		s.mx.percent.Store(int64(percent))
		s.mx.progress()
	})
}

func (s *Session) isOwnUser(user networkid.UserID) bool {
	login := s.login()
	if login == nil || login.Client == nil {
		return false
	}
	return login.Client.IsThisUser(context.Background(), user)
}

func (s *Session) selfUser() networkid.UserID {
	login := s.login()
	if login == nil {
		return ""
	}
	return s.ad.Self(login)
}

// seedMembers gives a one-to-one Chat with no member stored its two
// members, from what bridgev2 already keeps. A folder made before members
// were stored has none, and bridgev2 does not report a one-to-one Chat's
// members again by itself. A group's members come with the Network's next
// report of the group. It sends no event.
func (s *Session) seedMembers(ctx context.Context) {
	defer safe.Catch("the members of Chats stored earlier")
	chats, err := s.st.ChatsWithoutMembers("dm")
	if err != nil || len(chats) == 0 {
		return
	}
	portals, err := s.br.DB.Portal.GetAllWithMXID(ctx)
	if err != nil {
		return
	}
	other := map[networkid.PortalKey]networkid.UserID{}
	for _, p := range portals {
		if p.RoomType == database.RoomTypeDM && p.OtherUserID != "" {
			other[p.PortalKey] = p.OtherUserID
		}
	}
	for _, c := range chats {
		user, ok := other[networkid.PortalKey{ID: networkid.PortalID(c.ID), Receiver: networkid.UserLoginID(c.Receiver)}]
		if !ok {
			continue
		}
		var members []store.Member
		for _, mxid := range []id.UserID{s.mx.FormatGhostMXID(user), ownerMXID} {
			if who, ok := s.mx.memberFor(mxid); ok {
				members = append(members, who)
			}
		}
		s.st.SetMembers(c.ID, members)
	}
}

// ReachedStart implements core.Session. Two things must both hold. The
// Network said it holds nothing older for the Chat, which the Adapter
// answers. And everything the Network sent has been stored: bridgev2 keeps
// one history task per Chat and marks it done when the connector answers a
// request for older messages with "no more", and the connector takes the
// mark back when the phone sends more. The mark alone is not enough, because
// the connector also says "no more" when the phone still holds history.
func (s *Session) ReachedStart(ctx context.Context, chat string) bool {
	c, err := s.st.GetChat(chat)
	if err != nil || c == nil {
		return false
	}
	key := networkid.PortalKey{ID: networkid.PortalID(chat), Receiver: networkid.UserLoginID(c.Receiver)}
	task, err := s.br.DB.BackfillTask.GetNextForPortal(ctx, key, true)
	if err != nil || task == nil || !task.IsDone {
		return false
	}
	login := s.login()
	return login != nil && s.ad.HistoryComplete(ctx, login, key.ID)
}

// Handle implements core.Session.
func (s *Session) Handle(user string) core.Handle {
	return s.ad.Handle(networkid.UserID(user))
}

// Account implements core.Session.
func (s *Session) Account() string {
	if login := s.login(); login != nil {
		return string(login.ID)
	}
	return ""
}

// MemberAvatar implements core.MemberPictures: the picture bridgev2 keeps on
// the user's ghost in bridge.db, which the connector sets from the Network's
// profile.
func (s *Session) MemberAvatar(ctx context.Context, user string) string {
	ghost, err := s.br.DB.Ghost.GetByID(ctx, networkid.UserID(user))
	if err != nil || ghost == nil {
		return ""
	}
	return string(ghost.AvatarMXC)
}

// ReactionPicturer is an Adapter that knows the custom emoji behind a stored
// reaction key in a Chat (Slack, Roam). login may be nil, for an account
// that signed out and kept its history.
type ReactionPicturer interface {
	ReactionPicture(ctx context.Context, login *bridgev2.UserLogin, chat, key string) (name, uri string)
}

// ReactionPicture implements core.ReactionPictures through the Adapter.
func (s *Session) ReactionPicture(ctx context.Context, chat, key string) (name, uri string) {
	rp, ok := s.ad.(ReactionPicturer)
	if !ok {
		return "", ""
	}
	return rp.ReactionPicture(ctx, s.login(), chat, key)
}

// Profile implements core.Profiler: the account's own profile as the
// connector last saved it on the login, read from bridge.db, since a
// connector changes the login's copy in memory from its own goroutines.
// Before a connector names the account, its RemoteName stands in as the name.
func (s *Session) Profile(ctx context.Context) core.Profile {
	login := s.login()
	if login == nil {
		return core.Profile{}
	}
	saved, err := s.br.DB.UserLogin.GetByID(ctx, login.ID)
	if err != nil || saved == nil {
		return core.Profile{}
	}
	p := saved.RemoteProfile
	out := core.Profile{Name: p.Name, Username: p.Username, Phone: p.Phone, Email: p.Email, Avatar: string(p.Avatar)}
	if out.Name == "" && out.Username == "" && out.Phone == "" && out.Email == "" {
		out.Name = saved.RemoteName
	}
	// Instagram's connector keeps the account's picture on its own ghost and
	// copies it to the login only in memory, so the saved login has none. The
	// account's own ghost, as the Adapter names it, stands in.
	if out.Avatar == "" {
		if self := s.ad.Self(login); self != "" {
			if ghost, err := s.br.DB.Ghost.GetByID(ctx, self); err == nil && ghost != nil {
				out.Avatar = string(ghost.AvatarMXC)
			}
		}
	}
	if w, ok := workspaceNetwork(s.ad); ok {
		out.TeamName = w.TeamName(ctx, login)
	}
	return out
}

// OwnChats implements core.Session. A Chat the store already knows comes first.
func (s *Session) OwnChats() []string {
	login := s.login()
	if login == nil {
		return nil
	}
	var known, unknown []string
	for _, portal := range s.ad.OwnChats(login) {
		if c, _ := s.st.GetChat(string(portal)); c != nil {
			known = append(known, string(portal))
		} else {
			unknown = append(unknown, string(portal))
		}
	}
	return append(known, unknown...)
}

// IsOwnChat implements core.Session. A Chat the Network holds as a message
// request is never own: a write there would accept the request first. Only
// CanSendToRequest lets a write, a text send, into a request.
func (s *Session) IsOwnChat(chat string) bool {
	login := s.login()
	if login == nil || chat == "" || !s.ad.IsOwnChat(login, networkid.PortalID(chat)) {
		return false
	}
	key := networkid.PortalKey{ID: networkid.PortalID(chat), Receiver: login.ID}
	if c, _ := s.st.GetChat(chat); c != nil {
		key.Receiver = networkid.UserLoginID(c.Receiver)
	}
	return !s.messageRequest(context.Background(), key)
}

// CanWrite implements core.ChatWriter. On a Network whose Adapter writes to
// any Chat, a write may go to a Chat the store holds, which only the Network
// can have sent, unless bridgev2 holds it as a message request, which only
// markRead (CanRead) and, on LinkedIn, a text send (CanSendToRequest) may
// reach. On a Network that writes to the Chats it sent (Instagram), bridgev2
// must also hold a portal: a Chat with none, such as one a kept history
// joined into this sign-in that the Network hasn't sent again, is shut,
// since nothing says whether it is a request.
func (s *Session) CanWrite(chat string) bool {
	login := s.login()
	if login == nil || chat == "" {
		return false
	}
	key, ok := s.storedKey(chat)
	return ok && s.anyChat(login, key) && (!writesExistingChats(s.ad) || s.heldPortal(context.Background(), key)) && !s.messageRequest(context.Background(), key)
}

// CanRead implements core.ChatReader: CanWrite's rule, or IsCreatedChat's,
// with a message request let through. bridgev2 accepts a request only
// before it hands the connector a message or a reaction, and MarkRead hands
// the connector the receipt itself, whose handler on LinkedIn, Instagram,
// X, WhatsApp and Slack marks the conversation read and accepts nothing.
func (s *Session) CanRead(chat string) bool {
	login := s.login()
	if login == nil || chat == "" {
		return false
	}
	key, ok := s.storedKey(chat)
	if !ok {
		return false
	}
	return (s.anyChat(login, key) && (!writesExistingChats(s.ad) || s.heldPortal(context.Background(), key))) || s.createdChat(login, key)
}

// heldPortal reports whether bridgev2 holds a portal keyed key with a room,
// which it makes when the Network sends the Chat with its info, message
// request flag included. Any remote event, a typing notice or a receipt
// among them, leaves a bare portal row with no room and no such flag, so a
// row alone says nothing.
//
// A room the program's stand-in made a moment ago (matrix.madeRoom) counts
// too: bridgev2 records the room's ID only once the stand-in returns it,
// and the stand-in announces the new Chat before that, so the
// announcement's writable reads the room being made.
func (s *Session) heldPortal(ctx context.Context, key networkid.PortalKey) bool {
	portal := s.keyedPortal(ctx, key)
	switch {
	case portal == nil:
		return false
	case portal.MXID != "":
		s.mx.roomRecorded(key)
		return true
	}
	return s.mx.madeRoom(key)
}

// exactPortal is the portal bridgev2 holds under exactly key, with a room,
// or nil.
func (s *Session) exactPortal(ctx context.Context, key networkid.PortalKey) *bridgev2.Portal {
	portal := s.keyedPortal(ctx, key)
	if portal == nil || portal.MXID == "" {
		return nil
	}
	return portal
}

// keyedPortal is the portal bridgev2 holds under exactly key, or nil.
// bridgev2's own lookup falls back from a key with a receiver to the same
// ID with none, so a store row whose receiver kept history filled in would
// otherwise find a portal the Network sent under another key.
func (s *Session) keyedPortal(ctx context.Context, key networkid.PortalKey) *bridgev2.Portal {
	if s.br == nil {
		return nil
	}
	portal, err := s.br.GetExistingPortalByKey(ctx, key)
	if err != nil || portal == nil || portal.PortalKey != key {
		return nil
	}
	return portal
}

// IsCreatedChat implements core.CreatedChats. On a Network whose Adapter
// writes to the Chats chats.create gave, a write may go to a Chat the store
// holds and records as one a chats.create gave (Store.MarkCreated), unless
// bridgev2 holds it as a message request (see CanSendToRequest).
func (s *Session) IsCreatedChat(chat string) bool {
	login := s.login()
	if login == nil || chat == "" {
		return false
	}
	key, ok := s.storedKey(chat)
	return ok && s.createdChat(login, key) && !s.messageRequest(context.Background(), key)
}

// createdChat is deliver's half of IsCreatedChat: the Adapter writes to the
// Chats chats.create gave, an account is signed in, the store holds the
// portal under the same key, and records it as one a chats.create gave.
func (s *Session) createdChat(login *bridgev2.UserLogin, key networkid.PortalKey) bool {
	if _, ok := writesCreatedChats(s.ad); !ok || login == nil || s.st == nil {
		return false
	}
	stored, ok := s.storedKey(string(key.ID))
	return ok && stored == key && s.st.IsCreated(string(key.ID))
}

// ValidMember implements core.MemberChecker: a user ID the Adapter takes,
// never the account's own.
func (s *Session) ValidMember(user string) bool {
	id := networkid.UserID(user)
	w, ok := s.ad.(interface{ ValidMember(networkid.UserID) bool })
	if !ok || !s.CreatesChats() || user == "" || !w.ValidMember(id) || s.isOwnUser(id) {
		return false
	}
	lm, ok := s.ad.(LoginMember)
	return !ok || lm.MemberOf(s.login(), id)
}

// storedKey is the portal key of a Chat the store holds.
func (s *Session) storedKey(chat string) (networkid.PortalKey, bool) {
	c, err := s.st.GetChat(chat)
	if err != nil || c == nil {
		return networkid.PortalKey{}, false
	}
	return networkid.PortalKey{ID: networkid.PortalID(chat), Receiver: networkid.UserLoginID(c.Receiver)}, true
}

// anyChat is deliver's half of CanWrite: the Adapter writes to any Chat (or
// any Chat the Network has sent), an
// account is signed in, and the store holds the portal under the same key.
func (s *Session) anyChat(login *bridgev2.UserLogin, key networkid.PortalKey) bool {
	if !(writesAnyChat(s.ad) || writesExistingChats(s.ad)) || login == nil || s.st == nil {
		return false
	}
	stored, ok := s.storedKey(string(key.ID))
	return ok && stored == key
}

// messageRequest reports whether bridgev2 holds the portal keyed key as a
// message request. Sending a message or a reaction there accepts it: bridgev2
// accepts first (autoAcceptMessageRequest), or the connector accepts with the
// message itself. So no write but a read mark (CanRead) and, on LinkedIn and
// X, a text send (requestTakesText) may go to one. A portal it cannot read counts
// as one. requestTakesText never uses this fallback: it needs a portal it
// read and found flagged.
func (s *Session) messageRequest(ctx context.Context, key networkid.PortalKey) bool {
	if s.br == nil {
		return true
	}
	portal, err := s.br.GetExistingPortalByKey(ctx, key)
	return err != nil || (portal != nil && portal.MessageRequest)
}

// CanSendToRequest implements core.RequestSender: requestTakesText for a
// Chat the store holds.
func (s *Session) CanSendToRequest(chat string) bool {
	login := s.login()
	if login == nil || chat == "" {
		return false
	}
	key, ok := s.storedKey(chat)
	return ok && s.requestTakesText(context.Background(), login, key)
}

// requestTakesText reports whether a text message may go to the portal keyed
// key, a message request, and accept it: the Adapter opts in
// (RequestTextSender), the store holds the Chat under the same key (anyChat),
// bridgev2 holds the portal under exactly that key with a room, or one the
// stand-in is making (heldPortal), and flags it as a request, and the
// connector says how it accepts one.
//
// On LinkedIn the connector must say it accepts a request with the message
// itself (AcceptWithMessage fully supported). bridgev2 then calls no accept
// of its own, and the connector sends the message as the accept (LinkedIn's
// conversationState ACCEPTED). A connector that stops saying so would have
// bridgev2 accept by a separate call first, a path nobody reviewed there, so
// the send is refused.
//
// On X (RequestAccepter) the connector must take an accept call and say it
// accepts by one (AcceptWithButton fully supported). deliver makes that call
// before the text, and refuses the text when it fails (acceptRequest).
func (s *Session) requestTakesText(ctx context.Context, login *bridgev2.UserLogin, key networkid.PortalKey) bool {
	if !sendsIntoRequests(s.ad) || login == nil || login.Client == nil || !s.anyChat(login, key) {
		return false
	}
	// A room the stand-in is making counts, as for writable (heldPortal), so
	// the new Chat's announcement already reads sendable.
	portal := s.keyedPortal(ctx, key)
	if portal == nil || !portal.MessageRequest || !s.heldPortal(ctx, key) {
		return false
	}
	caps := login.Client.GetCapabilities(ctx, portal)
	if caps == nil || caps.MessageRequest == nil {
		return false
	}
	if acceptsRequestsFirst(s.ad) {
		_, accepts := login.Client.(bridgev2.MessageRequestAcceptingNetworkAPI)
		return accepts && caps.MessageRequest.AcceptWithButton == event.CapLevelFullySupported
	}
	return caps.MessageRequest.AcceptWithMessage == event.CapLevelFullySupported
}

// acceptRequest accepts the message request in msg's room through
// bridgev2's own accept, as a Matrix client's accept button would, before
// msg, a text message, goes. bridgev2 hands the connector the accept in the
// portal's turn and clears the portal's request flag once it went through.
// A failed accept, or a portal still flagged after it, refuses msg with
// nothing sent: bridgev2's accept before a message logs a failure and sends
// the message anyway, so the text must not reach it while the Chat is still
// a request. An accept that went through stays, whatever happens to msg.
func (s *Session) acceptRequest(ctx context.Context, key networkid.PortalKey, msg *event.Event) error {
	content := &event.BeeperAcceptMessageRequestEventContent{IsImplicit: true}
	accept := &event.Event{
		Type: event.BeeperAcceptMessageRequest, ID: s.mx.newEventID(), RoomID: msg.RoomID, Sender: ownerMXID,
		Timestamp: time.Now().UnixMilli(), Content: event.Content{Parsed: content},
	}
	res := s.br.QueueMatrixEvent(ctx, accept)
	switch {
	case res.Error != nil:
		return core.NotSent(fmt.Errorf("the request's accept failed: %w", res.Error))
	case !res.Success:
		return core.NotSent(errors.New("the bridge did not take the request's accept"))
	case s.messageRequest(ctx, key):
		return core.NotSent(errors.New("the Chat is still a message request after its accept"))
	}
	return nil
}

// plainText reports whether evt is a text message: no file, no edit, and
// nothing but MsgText. A reply is one.
func plainText(evt *event.Event) bool {
	if evt.Type != event.EventMessage {
		return false
	}
	content, ok := evt.Content.Parsed.(*event.MessageEventContent)
	return ok && content.MsgType == event.MsgText && content.URL == "" && content.File == nil && content.NewContent == nil && content.RelatesTo.GetReplaceID() == ""
}

// ---------- sign-in ----------

// LoginStart implements core.Session.
func (s *Session) LoginStart(ctx context.Context, flow string) (*core.Step, error) {
	user, err := s.br.GetUserByMXID(ctx, ownerMXID)
	if err != nil {
		return nil, err
	}
	proc, err := s.br.Network.CreateLogin(ctx, user, flow)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.proc, s.codes = proc, 0
	s.mu.Unlock()
	step, err := proc.Start(ctx)
	if err != nil {
		return nil, err
	}
	return s.step(step)
}

// LoginWait implements core.Session.
func (s *Session) LoginWait(ctx context.Context) (*core.Step, error) {
	s.mu.Lock()
	proc := s.proc
	s.mu.Unlock()
	waiter, ok := proc.(bridgev2.LoginProcessDisplayAndWait)
	if !ok {
		return nil, errors.New("this sign-in step does not wait")
	}
	step, err := waiter.Wait(ctx)
	if err != nil {
		return nil, err
	}
	return s.step(step)
}

// loginAuthorizer is an Adapter whose connector says that the Network has
// authorized a sign-in before its wait gives the account. WhatsApp's does,
// and it is the one Network whose listed flows wait.
type loginAuthorizer interface {
	LoginAuthorized(proc bridgev2.LoginProcess) bool
}

// LoginAuthorized implements core.LoginAuthorizer through the Adapter.
func (s *Session) LoginAuthorized() bool {
	s.mu.Lock()
	proc := s.proc
	s.mu.Unlock()
	a, ok := s.ad.(loginAuthorizer)
	return ok && proc != nil && a.LoginAuthorized(proc)
}

// LoginSubmit implements core.Session.
func (s *Session) LoginSubmit(ctx context.Context, fields map[string]string) (*core.Step, error) {
	s.mu.Lock()
	proc, last := s.proc, s.lastStep
	s.mu.Unlock()
	var step *bridgev2.LoginStep
	var err error
	switch last {
	case bridgev2.LoginStepTypeUserInput:
		input, ok := proc.(bridgev2.LoginProcessUserInput)
		if !ok {
			return nil, errors.New("this sign-in takes no input")
		}
		step, err = input.SubmitUserInput(ctx, fields)
	case bridgev2.LoginStepTypeCookies:
		cookies, ok := proc.(bridgev2.LoginProcessCookies)
		if !ok {
			return nil, errors.New("this sign-in takes no cookies")
		}
		step, err = cookies.SubmitCookies(ctx, fields)
	default:
		return nil, errors.New("this sign-in step takes nothing")
	}
	if err != nil {
		// The connector's error can repeat what was submitted, so its text
		// goes no further than here. Only its fixed code is read.
		return nil, protocol.Err(refusalCode(err))
	}
	return s.step(step)
}

// inputFields passes an input step's fields on, with two left out. Validate
// is a function, and bridgev2 runs it only in its commands package, never in
// SubmitUserInput, so no one runs it here: Companion checks pattern,
// min_length and max_length itself. DefaultValue is dropped: a step's
// events are kept in events.db and a default can be the Owner's own value,
// such as a username, and none of the flows the program lists sets one.
func inputFields(in []bridgev2.LoginInputDataField) []core.Field {
	out := make([]core.Field, 0, len(in))
	for _, f := range in {
		out = append(out, core.Field{
			ID: f.ID, Name: f.Name.String(), Type: string(f.Type), Description: f.Description.String(),
			Placeholder: f.Placeholder.String(), Pattern: f.Pattern, MinLength: f.MinLength, MaxLength: f.MaxLength,
			Optional: f.Optional, Options: optionValues(f.Options), AutofillDomain: f.AutofillDomain,
		})
	}
	return out
}

// optionValues gives a select field's options as the values Companion
// submits. bridgev2 gives each option a label besides its value since
// mautrix-go cd9fbdd; the wire keeps the list of values it always sent, and
// none of the flows the program lists has a select field.
func optionValues(in []bridgev2.LoginInputOption) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	for i, o := range in {
		out[i] = o.Value
	}
	return out
}

// cookiesStep passes a cookies step on whole: the page, the user agent, the
// script, the URL to wait for, and each field with all of its sources.
func cookiesStep(p *bridgev2.LoginCookiesParams) *core.Cookies {
	out := &core.Cookies{
		URL: p.URL, UserAgent: p.UserAgent, ExtractJS: p.ExtractJS,
		WaitForURLPattern: p.WaitForURLPattern, Hidden: p.Hidden, JSRequired: p.JSRequired,
		Fields: make([]core.CookieField, 0, len(p.Fields)),
	}
	for _, f := range p.Fields {
		field := core.CookieField{ID: f.ID, Required: f.Required, Pattern: f.Pattern, Sources: make([]core.CookieSource, 0, len(f.Sources))}
		for _, src := range f.Sources {
			field.Sources = append(field.Sources, core.CookieSource{
				Type: string(src.Type), Name: src.Name, RequestURLRegex: src.RequestURLRegex, CookieDomain: src.CookieDomain,
			})
		}
		out.Fields = append(out.Fields, field)
	}
	return out
}

func (s *Session) step(step *bridgev2.LoginStep) (*core.Step, error) {
	if step == nil {
		return nil, errors.New("the connector returned no step")
	}
	s.mu.Lock()
	s.lastStep = step.Type
	s.mu.Unlock()
	out := &core.Step{StepID: step.StepID, Instructions: step.Instructions.String()}
	switch step.Type {
	case bridgev2.LoginStepTypeDisplayAndWait:
		params := step.DisplayAndWaitParams
		if params == nil {
			return nil, errors.New("a display step with nothing to display")
		}
		out.Waits = true
		s.mu.Lock()
		n := s.codes
		s.codes++
		s.mu.Unlock()
		// The connector does not say when a code runs out, so the adapter does.
		if life := s.ad.CodeLifetime(n); life > 0 {
			out.ExpiresAt = time.Now().Add(life).UnixMilli()
		}
		switch params.Type {
		case bridgev2.LoginDisplayTypeQR:
			out.Type, out.QR = core.StepQR, params.Data
		default:
			out.Type, out.Code = core.StepCode, params.Data
		}
	case bridgev2.LoginStepTypeUserInput:
		out.Type = core.StepInput
		if step.UserInputParams == nil || len(step.UserInputParams.Fields) == 0 {
			return nil, errors.New("an input step with no fields")
		}
		out.Fields = inputFields(step.UserInputParams.Fields)
	case bridgev2.LoginStepTypeCookies:
		out.Type = core.StepCookies
		if step.CookiesParams == nil {
			return nil, errors.New("a cookies step with no page to open")
		}
		// Cookies set before the page loads carry a sign-in's own values,
		// and a step's events are kept in events.db, so the program does not
		// pass them on. None of the connectors it carries sets them on the
		// flows it lists.
		if len(step.CookiesParams.InitialCookies) > 0 {
			return nil, errors.New("a cookies step that sets cookies first is not supported")
		}
		out.Cookies = cookiesStep(step.CookiesParams)
	case bridgev2.LoginStepTypeComplete:
		out.Type = core.StepComplete
		if step.CompleteParams == nil {
			return nil, errors.New("a complete step with no account")
		}
		out.Account = string(step.CompleteParams.UserLoginID)
		if step.CompleteParams.UserLogin != nil {
			s.watch(step.CompleteParams.UserLogin)
		}
	default:
		return nil, fmt.Errorf("sign-in step type %q is not supported", step.Type)
	}
	return out, nil
}

// LoginCancel implements core.Session.
func (s *Session) LoginCancel() {
	s.mu.Lock()
	proc := s.proc
	s.proc = nil
	s.mu.Unlock()
	if proc != nil {
		proc.Cancel()
	}
}

// Logout implements core.Session. It unlinks this device on the Network.
func (s *Session) Logout(ctx context.Context) error {
	login := s.login()
	if login == nil {
		return errors.New("not signed in")
	}
	login.Logout(ctx)
	s.forget(login)
	return nil
}

// signOutTeller is an Adapter whose connector needs more than the log of a
// sign-out's own call to say whether the Network was told. Slack and Roam
// are the two.
type signOutTeller interface {
	// AsksSignOut reports whether the connector's sign-out asks the Network
	// to end login's sign-in at all.
	AsksSignOut(login *bridgev2.UserLogin) bool
	// SignOutFailed is what the connector writes to the login's own log when
	// the Network did not take the sign-out, or "" when it writes that to the
	// call's log, as the others do.
	SignOutFailed() string
}

// errorSeen is a log hook that remembers an error: any, or only the one that
// says line.
type errorSeen struct {
	line string
	seen atomic.Bool
}

func (e *errorSeen) Run(_ *zerolog.Event, level zerolog.Level, message string) {
	if level >= zerolog.ErrorLevel && level < zerolog.NoLevel && (e.line == "" || e.line == message) {
		e.seen.Store(true)
	}
}

// SignOut implements core.SignOutTeller. bridgev2's Logout returns nothing,
// and each connector only logs that the Network did not take it, so the
// answer is read from what it logs. An account that was not connected as
// signed in counts as one whose Network was not told.
func (s *Session) SignOut(ctx context.Context) bool {
	login := s.login()
	if login == nil || login.Client == nil {
		return false
	}
	told := login.Client.IsLoggedIn()
	if t, ok := s.ad.(signOutTeller); ok && !t.AsksSignOut(login) {
		told = false
	}
	if s.refused != nil {
		s.refused.seen.Store(false)
	}
	failed := &errorSeen{}
	login.Logout(zerolog.New(io.Discard).Level(zerolog.ErrorLevel).Hook(failed).WithContext(ctx))
	s.forget(login)
	return told && !failed.seen.Load() && (s.refused == nil || !s.refused.seen.Load())
}

// forgetter is an Adapter that keeps signed-in accounts across folders, as
// Instagram's does to tell which Chat is own. It drops one when its folder
// closes or it signs out.
type forgetter interface {
	Forget(login *bridgev2.UserLogin)
}

func (s *Session) forget(login *bridgev2.UserLogin) {
	if f, ok := s.ad.(forgetter); ok && login != nil {
		f.Forget(login)
	}
}

// Close implements core.Session.
func (s *Session) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	s.forget(s.login())
	// A disconnect that hangs must not hold the program's exit.
	s.br.StopWithTimeout(stopTimeout)
	s.mx.flushMembers()
	if s.stopLog != nil {
		close(s.stopLog)
		<-s.logEnded
	}
}

// ---------- writes ----------

// portal finds a Chat's portal and makes sure the bridge has a room for it.
func (s *Session) portal(ctx context.Context, login *bridgev2.UserLogin, chat string) (*bridgev2.Portal, error) {
	// One-to-one Chats, the own Chat among them, are keyed per account.
	key := networkid.PortalKey{ID: networkid.PortalID(chat), Receiver: login.ID}
	if c, _ := s.st.GetChat(chat); c != nil {
		key.Receiver = networkid.UserLoginID(c.Receiver)
	} else if !s.ad.IsOwnChat(login, key.ID) {
		// GetPortalByKey makes a portal for any key it is given. Only the
		// own Chat may be made this way; every other Chat comes from the
		// Network first, which also settles whether it is keyed per account.
		return nil, errors.New("the Network has not sent this Chat")
	}
	// On a Network that writes to the Chats it sent (Instagram), where message
	// requests are common, only the own Chat gets a portal made here. Any other
	// Chat needs the one bridgev2 made when the Network sent it: a new portal
	// would read as no message request whatever the Network holds, and would
	// open writes to it. WhatsApp, which has no requests, still makes one, so
	// its older history loads for a Chat a kept history joined.
	// That portal is the one used: GetPortalByKey would make a new one for a
	// key the Network never sent.
	if writesExistingChats(s.ad) && !s.ad.IsOwnChat(login, key.ID) && !s.createdChat(login, key) {
		if portal := s.exactPortal(ctx, key); portal != nil {
			return portal, nil
		}
		return nil, errors.New("the Network has not sent this Chat to this sign-in")
	}
	portal, err := s.br.GetPortalByKey(ctx, key)
	if err != nil {
		return nil, err
	}
	if portal == nil {
		return nil, errors.New("no portal")
	}
	if portal.MXID == "" {
		if err := portal.CreateMatrixRoom(ctx, login, nil); err != nil {
			return nil, err
		}
	}
	return portal, nil
}

// deliver hands one event to bridgev2 as if the Owner had sent it from a
// Matrix client, and reads back what the Network did with it.
//
// It is the only call that hands bridgev2 something to send, so it repeats
// the gate in core: an event for any room but the account's own Chat is
// refused here, whatever the caller checked. On a Network whose Adapter
// writes to any Chat (WhatsApp) or any Chat it sent (Instagram), a room for
// a Chat the store holds is let through too, and on one whose Adapter writes to the Chats chats.create
// gave (LinkedIn, X), a room for such a Chat. The other exception is
// reactionOnOwnMessage's, on a Network whose Adapter opts in. A room that is
// a message request is refused whatever else holds, but for a read receipt
// and, on LinkedIn and X, a text message that accepts it: LinkedIn's
// connector sends it as the accept, and on X the program accepts first
// (acceptRequest).
func (s *Session) deliver(ctx context.Context, login *bridgev2.UserLogin, evt *event.Event) error {
	key, ok := portalKeyFor(evt.RoomID)
	if !ok {
		return s.deliverNow(ctx, login, evt)
	}
	return s.gated(string(key.ID), func() error { return s.deliverNow(ctx, login, evt) })
}

// deliverNow is deliver once the Chat's leave gate lets the write through.
func (s *Session) deliverNow(ctx context.Context, login *bridgev2.UserLogin, evt *event.Event) error {
	if !s.allows(ctx, login, evt) {
		return core.NotSent(errNotOwnChat)
	}
	// allows let a text into a request only where requestTakesText holds.
	if key, ok := portalKeyFor(evt.RoomID); ok && acceptsRequestsFirst(s.ad) && evt.Type == event.EventMessage && s.messageRequest(ctx, key) {
		if !plainText(evt) {
			return core.NotSent(errNotOwnChat)
		}
		if err := s.acceptRequest(ctx, key, evt); err != nil {
			return err
		}
	}
	res := s.br.QueueMatrixEvent(ctx, evt)
	if res.Error != nil {
		return networkError(res.Error)
	}
	if res.Ignored {
		return core.NotSent(errors.New("the bridge ignored the event"))
	}
	if !res.Success {
		return errors.New("the bridge reported no success")
	}
	return nil
}

// gated runs a write to chat under the Chat's leave gate, held for reading:
// a write that came in while a leave waited on the Network goes after it,
// and not at all once the account is out, which on X would bring back the
// conversation the leave deleted. A Chat whose mark can't be read takes no
// write; one whose leave is still unsure takes them. Every write that
// reaches the connector goes through it: deliver, Delete and MarkRead.
func (s *Session) gated(chat string, write func() error) error {
	if s.st == nil {
		return write()
	}
	lock := s.chatLock(chat)
	lock.RLock()
	defer lock.RUnlock()
	if s.st.MayHaveLeft(chat) {
		return core.NotSent(errNotOwnChat)
	}
	return write()
}

// chatLock is chat's leave gate: a leave holds it for writing, and every
// write (gated) for reading. It is always taken before the portal's turn.
func (s *Session) chatLock(chat string) *sync.RWMutex {
	lock, _ := s.leaving.LoadOrStore(chat, &sync.RWMutex{})
	return lock.(*sync.RWMutex)
}

// allows is deliver's gate, which MarkRead's direct call to the connector
// passes too. A message request takes no event but a read receipt, which
// never accepts it (CanRead), and a text message the Owner pressed
// (withPressed) where requestTakesText says the connector accepts the
// request with it. A file, an edit, a reaction, a removal and a text nobody
// pressed stay shut there. It reads the portal's request flag as bridgev2
// holds it now, so a Chat that became a request after core's gate passed is
// shut too.
func (s *Session) allows(ctx context.Context, login *bridgev2.UserLogin, evt *event.Event) bool {
	key, ok := portalKeyFor(evt.RoomID)
	return ok && (evt.Type == event.EphemeralEventReceipt || !s.messageRequest(ctx, key) || (plainText(evt) && pressed(ctx) && s.requestTakesText(ctx, login, key))) && (s.ad.IsOwnChat(login, key.ID) || (s.anyChat(login, key) && s.fitsSentChat(ctx, login, key, evt)) || s.createdChat(login, key) || s.reactionOnOwnMessage(ctx, login, key, evt))
}

// networkError is a write's failure as the connector gave it: a sure
// refusal when the connector said it is certain, and unsure otherwise.
func networkError(err error) error {
	var ms bridgev2.MessageStatus
	if errors.As(err, &ms) && ms.IsCertain {
		return core.NotSent(err)
	}
	return err
}

func (s *Session) ready() (*bridgev2.UserLogin, error) {
	login := s.login()
	if login == nil || login.Client == nil || !login.Client.IsLoggedIn() {
		return nil, core.NotSent(errors.New("not signed in"))
	}
	return login, nil
}

var errNotOwnChat = errors.New("not the account's own Chat")

// pressedKey marks a context whose write the Owner pressed himself (send's
// pressed), which deliver's gate needs before a text may accept a message
// request.
type pressedKey struct{}

// withPressed is ctx for a send the Owner pressed.
func withPressed(ctx context.Context) context.Context {
	return context.WithValue(ctx, pressedKey{}, true)
}

// pressed reports whether ctx carries the Owner's press (withPressed).
func pressed(ctx context.Context) bool {
	p, _ := ctx.Value(pressedKey{}).(bool)
	return p
}

// commandPrefix starts with a control character, which no typed message does.
const commandPrefix = "\x01companion-bridges-no-commands\x01"

// Send implements core.Session.
func (s *Session) Send(ctx context.Context, chat string, out core.Outgoing) (*core.Sent, error) {
	login, err := s.ready()
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(out.Text, commandPrefix) {
		return nil, core.NotSent(errors.New("the text starts like a bridge command"))
	}
	portal, err := s.portal(ctx, login, chat)
	if err != nil {
		return nil, core.NotSent(err)
	}
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: out.Text}
	// kept is the program's own copy of the file, taken before the send and
	// the one the connector uploads, so what file.get serves later is what
	// went. A copy that can't be taken sends the caller's file, with no copy.
	var kept keptFile
	if out.FilePath != "" {
		path := out.FilePath
		if k, err := s.mx.keep(out.FilePath); err == nil {
			kept, path = k, k.path
		}
		info, err := os.Stat(path)
		if err != nil {
			return nil, core.NotSent(err)
		}
		uri, done := id.ContentURIString(kept.uri), func() {}
		if kept.uri == "" {
			uri, done = s.mx.offer(path)
		}
		defer done()
		content.MsgType = msgTypeFor(out.Mime)
		content.URL = uri
		content.FileName = out.FileName
		content.Body = out.FileName
		if out.Text != "" {
			content.Body = out.Text
		}
		content.Info = &event.FileInfo{MimeType: out.Mime, Size: int(info.Size())}
	}
	var root networkid.MessageID
	if out.ReplyTo != nil {
		if root, err = s.checkReply(ctx, login, portal, out.ReplyTo.Ref); err != nil {
			return nil, core.NotSent(err)
		}
		content.RelatesTo = (&event.RelatesTo{}).SetReplyTo(id.EventID(out.ReplyTo.Ref))
	}
	evt := &event.Event{
		Type: event.EventMessage, ID: s.mx.newEventID(), RoomID: portal.MXID, Sender: ownerMXID,
		Timestamp: time.Now().UnixMilli(), Content: event.Content{Parsed: content},
	}
	// Only the Owner's press accepts a request: deliver's gate (allows)
	// reads it, so a Chat that became a request after core's gate passed
	// still takes no text nobody pressed.
	if out.Pressed {
		ctx = withPressed(ctx)
	}
	if err := s.deliver(ctx, login, evt); err != nil {
		return nil, err
	}
	sent := &core.Sent{Ref: string(evt.ID), TS: evt.Timestamp, Sender: string(login.ID), ReplyTo: string(root), FileURI: kept.uri}
	if kept.path != "" && msgTypeFor(out.Mime) == event.MsgImage {
		// From the copy that went, so the size is that image's.
		sent.Width, sent.Height = imageSize(kept.path)
	}
	if row, err := s.br.DB.Message.GetPartByMXID(ctx, evt.ID); err == nil && row != nil {
		sent.ID, sent.Part, sent.Sender = string(row.ID), string(row.PartID), string(row.SenderID)
		if !row.Timestamp.IsZero() {
			sent.TS = row.Timestamp.UnixMilli()
		}
		// bridgev2 looks the target up again as it sends, and sends the
		// reply as a plain message when the target went in between, as
		// when the Network deleted it. Its row says where the message
		// went: a reply records its target, and on Slack the thread it
		// went under, or none for the channel.
		switch {
		case out.ReplyTo == nil:
		case s.mx.threads && row.ThreadRoot != "":
			sent.ReplyTo = string(row.ThreadRoot)
		case s.mx.threads || row.ReplyTo.MessageID == "":
			sent.ReplyTo, sent.NoReply = "", true
		}
	} else {
		// Sent, but the bridge kept no row. The event ID still names it here.
		sent.ID = string(evt.ID)
	}
	return sent, nil
}

// checkReply is replyTarget in the portal's turn (checkInTurn). The send
// itself follows in a turn of its own, and Send reads bridgev2's row for
// where it went.
func (s *Session) checkReply(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal, ref string) (networkid.MessageID, error) {
	var root networkid.MessageID
	err := s.checkInTurn(ctx, login, portal, func(ctx context.Context, portal *bridgev2.Portal) (err error) {
		root, err = s.replyTarget(ctx, portal, ref)
		return err
	})
	return root, err
}

// checkInTurn runs a write's check of bridgev2's record in the portal's turn
// (inTurn), so a message the Network is still delivering, which Companion
// may already answer, edit or delete, is in bridgev2's record before the
// check looks. A sign-in bridgev2 does not count in the Chat checks outside
// the turn: queueing a turn would record it there.
func (s *Session) checkInTurn(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal, check func(ctx context.Context, portal *bridgev2.Portal) error) error {
	if _, err := s.readLogin(ctx, login, portal); err != nil {
		return check(ctx, portal)
	}
	return s.inTurn(login, portal, check)
}

// replyTarget checks a reply's target, by its bridge handle, in bridgev2's
// record of portal. bridgev2 sends a reply whose target it cannot find as a
// plain message, and on Slack that posts to the channel what was meant for a
// thread, so a target it does not hold in this Chat, such as a message kept
// history brought back that this sign-in's bridge never saw, refuses the
// send. On a Network whose Chats keep replies in threads (Slack) the reply
// goes under the thread's first message, which it returns; elsewhere it
// returns "", the target itself.
func (s *Session) replyTarget(ctx context.Context, portal *bridgev2.Portal, ref string) (networkid.MessageID, error) {
	if ref == "" {
		return "", errors.New("the bridge does not know the message replied to")
	}
	row, err := s.br.DB.Message.GetPartByMXID(ctx, id.EventID(ref))
	if err != nil || row == nil || row.Room != portal.PortalKey {
		return "", errors.New("the bridge has no record of the message replied to in this Chat")
	}
	if !s.mx.threads {
		return "", nil
	}
	if row.ThreadRoot != "" {
		return row.ThreadRoot, nil
	}
	return row.ID, nil
}

func msgTypeFor(mime string) event.MessageType {
	switch {
	case len(mime) >= 6 && mime[:6] == "image/":
		return event.MsgImage
	case len(mime) >= 6 && mime[:6] == "video/":
		return event.MsgVideo
	case len(mime) >= 6 && mime[:6] == "audio/":
		return event.MsgAudio
	}
	return event.MsgFile
}

// React implements core.Session.
func (s *Session) React(ctx context.Context, chat string, target store.Message, emoji string) (string, error) {
	login, err := s.ready()
	if err != nil {
		return "", err
	}
	if target.Ref == "" {
		return "", core.NotSent(errors.New("the bridge does not know this message"))
	}
	portal, err := s.portal(ctx, login, chat)
	if err != nil {
		return "", core.NotSent(err)
	}
	evt := &event.Event{
		Type: event.EventReaction, ID: s.mx.newEventID(), RoomID: portal.MXID, Sender: ownerMXID,
		Timestamp: time.Now().UnixMilli(),
		Content: event.Content{Parsed: &event.ReactionEventContent{
			RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: id.EventID(target.Ref), Key: emoji},
		}},
	}
	// bridgev2 keeps the reaction under this event's ID, the handle Unreact
	// gives back when it takes the reaction back.
	if err := s.deliver(ctx, login, evt); err != nil {
		return "", err
	}
	return string(evt.ID), nil
}

// KeepsSeveralReactions implements core.SeveralReactions: an Adapter whose
// Network keeps every reaction the account adds to a message (Slack, whose
// connector sets no limit) says so itself. Every other keeps one per person.
func (s *Session) KeepsSeveralReactions() bool {
	r, ok := s.ad.(core.SeveralReactions)
	return ok && r.KeepsSeveralReactions()
}

// Unreact implements core.Session. bridgev2 takes a reaction back when the
// Owner redacts its event, so this finds the account's own reaction on the
// part in bridgev2's record and hands over a redaction of it. emoji, when
// not "", names the reaction (sameReaction), and one with another emoji is
// never taken back.
func (s *Session) Unreact(ctx context.Context, chat string, target store.Message, emoji string) (string, error) {
	login, err := s.ready()
	if err != nil {
		return "", err
	}
	portal, err := s.portal(ctx, login, chat)
	if err != nil {
		return "", core.NotSent(err)
	}
	reactions, err := s.br.DB.Reaction.GetAllToMessage(ctx, portal.Receiver, networkid.MessageID(target.ID))
	if err != nil {
		return "", core.NotSent(err)
	}
	var own *database.Reaction
	for _, r := range reactions {
		if r.MXID == "" || !login.Client.IsThisUser(ctx, r.SenderID) || (emoji != "" && !s.sameReaction(emoji, r)) {
			continue
		}
		// The reaction on the part named wins; WhatsApp keeps one reaction
		// per person per message, so one on another part is the same one.
		if own == nil || string(r.MessagePartID) == target.Part {
			own = r
		}
	}
	if own == nil {
		return "", core.NotSent(errors.New("the account has no such reaction on this message"))
	}
	evt := &event.Event{
		Type: event.EventRedaction, ID: s.mx.newEventID(), RoomID: portal.MXID, Sender: ownerMXID,
		Timestamp: time.Now().UnixMilli(), Redacts: own.MXID,
		Content: event.Content{Parsed: &event.RedactionEventContent{Redacts: own.MXID}},
	}
	if err := s.deliver(ctx, login, evt); err != nil {
		return "", err
	}
	if s.KeepsSeveralReactions() {
		s.adoptStoredReaction(chat, target.ID, own)
	}
	return string(own.MXID), nil
}

// adoptStoredReaction gives the store's copy of own its bridge handle when
// the store kept it with none, as it did before it recorded handles, so the
// caller's removal by handle finds it. The copy is the account's own
// reaction on the message with the same emoji (sameReaction); one with
// another emoji stays as it is.
func (s *Session) adoptStoredReaction(chat, message string, own *database.Reaction) {
	if s.st == nil {
		return
	}
	kept, err := s.st.OwnReactionsWithoutRef(chat, message)
	if err != nil {
		return
	}
	for _, r := range kept {
		if s.sameReaction(r.Emoji, own) {
			s.st.SetReactionRef(chat, message, r, string(own.MXID))
			return
		}
	}
}

// reactionMatcher is an Adapter that says whether a stored reaction's emoji
// is the one bridgev2 keeps for a reaction, where bridgev2 keeps the
// Network's own name for it (Slack's shortcode).
type reactionMatcher interface {
	SameReaction(emoji string, r *database.Reaction) bool
}

// sameReaction reports whether emoji, as the store keeps it, names r. A
// variation selector on either side doesn't count: Networks keep ❤️ with
// or without one.
func (s *Session) sameReaction(emoji string, r *database.Reaction) bool {
	if r.Emoji == emoji || (r.EmojiID != "" && string(r.EmojiID) == emoji) {
		return true
	}
	if bare := withoutVariation(emoji); bare != "" && (withoutVariation(r.Emoji) == bare || withoutVariation(string(r.EmojiID)) == bare) {
		return true
	}
	m, ok := s.ad.(reactionMatcher)
	return ok && m.SameReaction(emoji, r)
}

// withoutVariation is s without its emoji and text presentation selectors.
func withoutVariation(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\uFE0F' || r == '\uFE0E' {
			return -1
		}
		return r
	}, s)
}

// CustomEmojiReactor is an Adapter whose Network reacts with a custom emoji
// named by its key (Slack, Roam). KnowsCustomEmoji reports whether the
// connector, signed in as login, knows key as one of the account's emoji
// in chat, the portal's ID. OwnsCustomEmoji reports whether key names an
// emoji of login's own workspace, known to the connector or not.
type CustomEmojiReactor interface {
	KnowsCustomEmoji(ctx context.Context, login *bridgev2.UserLogin, chat, key string) (bool, error)
	OwnsCustomEmoji(login *bridgev2.UserLogin, key string) bool
}

// ReactsWithCustomEmoji implements core.CustomEmojiScope.
func (n *Network) ReactsWithCustomEmoji() bool {
	_, ok := n.Adapter.(CustomEmojiReactor)
	return ok
}

// TakesCustomEmoji implements core.CustomEmoji: the Adapter reacts with
// custom emoji.
func (s *Session) TakesCustomEmoji() bool {
	_, ok := s.ad.(CustomEmojiReactor)
	return ok
}

// KnowsCustomEmoji implements core.CustomEmoji through the Adapter, for the
// signed-in account.
func (s *Session) KnowsCustomEmoji(ctx context.Context, chat, key string) (bool, error) {
	ce, ok := s.ad.(CustomEmojiReactor)
	login := s.login()
	if !ok || login == nil {
		return false, nil
	}
	return ce.KnowsCustomEmoji(ctx, login, chat, key)
}

// OwnsCustomEmoji implements core.CustomEmoji through the Adapter, for the
// signed-in account.
func (s *Session) OwnsCustomEmoji(key string) bool {
	ce, ok := s.ad.(CustomEmojiReactor)
	login := s.login()
	return ok && login != nil && ce.OwnsCustomEmoji(login, key)
}

// TakesEdits implements core.Editor: the Network's connector handles edits,
// as bridgev2 asks it to. Each Chat's own rules come later, in Edit.
func (s *Session) TakesEdits() bool {
	login := s.login()
	if login == nil || login.Client == nil {
		return false
	}
	_, ok := login.Client.(bridgev2.EditHandlingNetworkAPI)
	return ok
}

// TakesDeletes implements core.Deleter: the Network's connector handles the
// removal of a message, as bridgev2 asks it to. Each Chat's own rules come
// later, in Delete.
func (s *Session) TakesDeletes() bool {
	_, ok := s.remover()
	return ok
}

// remover is the signed-in connector's removal of a message, when it has one.
func (s *Session) remover() (bridgev2.RedactionHandlingNetworkAPI, bool) {
	login := s.login()
	if login == nil || login.Client == nil {
		return nil, false
	}
	r, ok := login.Client.(bridgev2.RedactionHandlingNetworkAPI)
	return r, ok
}

// messagePortal is the portal of the Chat target is in, for an edit or a
// delete of it.
func (s *Session) messagePortal(ctx context.Context, login *bridgev2.UserLogin, chat string, target store.Message) (*bridgev2.Portal, error) {
	if target.Ref == "" {
		return nil, core.NotSent(errors.New("the bridge does not know this message"))
	}
	portal, err := s.portal(ctx, login, chat)
	if err != nil {
		return nil, core.NotSent(err)
	}
	return portal, nil
}

// ownMessage finds target in bridgev2's record of portal, and the rules the
// connector gives the Chat. The message must be one the account sent, by the
// sender the Network gave.
func (s *Session) ownMessage(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal, target store.Message) (*database.Message, *event.RoomFeatures, error) {
	row, err := s.br.DB.Message.GetPartByMXID(ctx, id.EventID(target.Ref))
	if err != nil || row == nil || row.Room != portal.PortalKey {
		return nil, nil, core.NotSent(errors.New("the bridge has no record of this message"))
	}
	if !login.Client.IsThisUser(ctx, row.SenderID) {
		return nil, nil, core.NotSent(errors.New("only the account's own message can be changed"))
	}
	caps := login.Client.GetCapabilities(ctx, portal)
	if caps == nil {
		return nil, nil, core.NotSent(errors.New("the connector gave no rules for this Chat"))
	}
	return row, caps, nil
}

// tooOld reports whether a message sent at sent is past a limit of maxAge,
// where a missing or zero limit is none.
func tooOld(sent time.Time, maxAge *jsontime.Seconds) bool {
	return maxAge != nil && maxAge.Duration > 0 && time.Since(sent) > maxAge.Duration
}

// Edit implements core.Editor. It checks the Chat's rules as the connector
// gives them, the same ones bridgev2 checks (whether the Chat takes edits,
// how long after the send and how many times), in bridgev2's record of the
// message before anything goes to the Network, and then hands over a
// replacement of it as the Owner's. The check runs in the portal's turn
// (checkInTurn), so the account's own message from another device, which
// Companion may edit as soon as it hears of it, is in bridgev2's record
// before the check looks. bridgev2 checks the same rules again in the turn
// the replacement goes in.
func (s *Session) Edit(ctx context.Context, chat string, target store.Message, text string) error {
	if !s.TakesEdits() {
		return core.NotSent(errors.New("this Network takes no edits"))
	}
	login, err := s.ready()
	if err != nil {
		return err
	}
	if text == "" || strings.HasPrefix(text, commandPrefix) {
		return core.NotSent(errors.New("the edit's text cannot be sent"))
	}
	portal, err := s.messagePortal(ctx, login, chat, target)
	if err != nil {
		return err
	}
	err = s.checkInTurn(ctx, login, portal, func(ctx context.Context, portal *bridgev2.Portal) error {
		row, caps, err := s.ownMessage(ctx, login, portal, target)
		switch {
		case err != nil:
			return err
		case !caps.Edit.Partial():
			return errors.New("this Chat takes no edits")
		case tooOld(row.Timestamp, caps.EditMaxAge):
			return errors.New("the message is too old to edit")
		case caps.EditMaxCount > 0 && row.EditCount >= caps.EditMaxCount:
			return errors.New("the message has been edited as often as the Network allows")
		}
		return nil
	})
	if err != nil {
		// Nothing has gone to the Network yet.
		return core.NotSent(err)
	}
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: text}
	content.SetEdit(id.EventID(target.Ref))
	evt := &event.Event{
		Type: event.EventMessage, ID: s.mx.newEventID(), RoomID: portal.MXID, Sender: ownerMXID,
		Timestamp: time.Now().UnixMilli(), Content: event.Content{Parsed: content},
	}
	return s.deliver(ctx, login, evt)
}

// Delete implements core.Deleter. It runs whole in the portal's turn of
// bridgev2's event queue (inTurn), as MarkRead does, and hands the connector
// the removal itself, as bridgev2's redaction handling would. bridgev2
// checks no rules for a removal, so the turn checks them, in bridgev2's
// record of the message, right before the removal goes: a check made sooner
// could pass a message whose time runs out while a slow event in the Chat
// holds the removal back. The account's own message from another device,
// which Companion may delete as soon as it hears of it, is in bridgev2's
// record by the turn.
//
// The Chat must take a removal for everyone, which bridgev2 itself does not
// check (X's connector removes a message only for the account where it can
// do no more), and the message must be within the Network's time for it.
// It removes only through the sign-in bridgev2 counts in the Chat
// (readLogin), as bridgev2 does, and past deliver's gate.
//
// bridgev2 drops its record of the part named only. The Network removed the
// whole message, so the turn drops every part's: a reply to another part is
// then refused as one to a message bridgev2 does not hold, and the Network's
// own report of the removal finds nothing left to remove a second time.
func (s *Session) Delete(ctx context.Context, chat string, target store.Message) error {
	return s.gated(chat, func() error { return s.delete(ctx, chat, target) })
}

// delete is Delete under the Chat's leave gate.
func (s *Session) delete(ctx context.Context, chat string, target store.Message) error {
	remover, ok := s.remover()
	if !ok {
		return core.NotSent(errors.New("this Network takes no deletes"))
	}
	login, err := s.ready()
	if err != nil {
		return err
	}
	portal, err := s.messagePortal(ctx, login, chat, target)
	if err != nil {
		return err
	}
	redaction := &event.RedactionEventContent{Redacts: id.EventID(target.Ref)}
	evt := &event.Event{
		Type: event.EventRedaction, ID: s.mx.newEventID(), RoomID: portal.MXID, Sender: ownerMXID,
		Timestamp: time.Now().UnixMilli(), Redacts: redaction.Redacts,
		Content: event.Content{Parsed: redaction},
	}
	if !s.allows(ctx, login, evt) {
		return core.NotSent(errNotOwnChat)
	}
	// Checked before the turn too: queueing the turn records the sign-in
	// in the portal, which is what this check reads.
	if _, err := s.readLogin(ctx, login, portal); err != nil {
		return core.NotSent(err)
	}
	return s.inTurn(login, portal, func(ctx context.Context, portal *bridgev2.Portal) error {
		if !s.allows(ctx, login, evt) {
			return core.NotSent(errNotOwnChat)
		}
		if _, err := s.readLogin(ctx, login, portal); err != nil {
			return core.NotSent(err)
		}
		row, caps, err := s.ownMessage(ctx, login, portal, target)
		switch {
		case err != nil:
			return err
		case !caps.Delete.Partial():
			return core.NotSent(errors.New("this Chat takes no delete for everyone"))
		case tooOld(row.Timestamp, caps.DeleteMaxAge):
			return core.NotSent(errors.New("the message is too old to delete"))
		}
		err = remover.HandleMatrixMessageRemove(ctx, &bridgev2.MatrixMessageRemove{
			MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{Event: evt, Content: redaction, Portal: portal},
			TargetMessage:   row,
		})
		if err != nil {
			return networkError(err)
		}
		// What bridgev2 does after the connector takes a removal, for every
		// part. The Network has the removal, so a failure here still
		// answers done.
		if err := s.br.DB.Message.DeleteAllParts(ctx, portal.Receiver, row.ID); err != nil {
			zerolog.Ctx(ctx).Err(err).Msg("Failed to drop a removed message's parts")
		}
		return nil
	})
}

// MarkRead implements core.Session. It hands the connector the receipt
// itself, as bridgev2's receipt handling would, past the same gate deliver
// keeps: bridgev2 logs the connector's error there and answers success, and
// the program must not mark the Chat read when the Network refused.
//
// It does so in the portal's turn of bridgev2's event queue (inTurn), as
// bridgev2's own receipt handling would: after a message the Network is
// still delivering, so a cutoff Companion has just heard of is found, and
// never beside another mark or a send in the same Chat. It marks only
// through the sign-in bridgev2 counts in the Chat (readLogin), as bridgev2
// does.
//
// The receipt names upTo, and bridgev2's record of it in this Chat gives
// how far to mark. A cutoff it holds no record of is refused: the
// connector would read the receipt's own time instead, and Slack would mark
// its newest message before now. A mark of the whole Chat (no cutoff) goes
// through now when the newest stored message is one this sign-in's bridge
// never saw, such as one kept history brought back. A record in another Chat
// is refused either way.
func (s *Session) MarkRead(ctx context.Context, chat string, upTo *store.Message, cutoff bool) error {
	return s.gated(chat, func() error { return s.markRead(ctx, chat, upTo, cutoff) })
}

// markRead is MarkRead under the Chat's leave gate.
func (s *Session) markRead(ctx context.Context, chat string, upTo *store.Message, cutoff bool) error {
	login, err := s.ready()
	if err != nil {
		return err
	}
	if upTo == nil || upTo.Ref == "" {
		if cutoff {
			return core.NotSent(errors.New("the bridge does not know this message"))
		}
		return nil // nothing to mark
	}
	portal, err := s.portal(ctx, login, chat)
	if err != nil {
		return core.NotSent(err)
	}
	now := time.Now()
	eventID := id.EventID(upTo.Ref)
	receipts := event.ReceiptEventContent{}
	receipts.Set(eventID, event.ReceiptTypeRead, ownerMXID, event.ReadReceipt{Timestamp: now})
	evt := &event.Event{
		Type: event.EphemeralEventReceipt, RoomID: portal.MXID,
		Timestamp: now.UnixMilli(), Content: event.Content{Parsed: &receipts},
	}
	evt.Mautrix.EventSource = event.SourceEphemeral
	if !s.allows(ctx, login, evt) {
		return core.NotSent(errNotOwnChat)
	}
	// Checked before the turn too: queueing the turn records the sign-in
	// in the portal, which is what this check reads.
	if _, err := s.readLogin(ctx, login, portal); err != nil {
		return core.NotSent(err)
	}
	return s.inTurn(login, portal, func(ctx context.Context, portal *bridgev2.Portal) error {
		if !s.allows(ctx, login, evt) {
			return core.NotSent(errNotOwnChat)
		}
		up, err := s.readLogin(ctx, login, portal)
		if err != nil {
			return core.NotSent(err)
		}
		exact, err := s.br.DB.Message.GetPartByMXID(ctx, eventID)
		switch {
		case err != nil:
			return core.NotSent(err)
		case exact != nil && exact.Room != portal.PortalKey:
			return core.NotSent(errors.New("the message is in another Chat"))
		case exact == nil && cutoff:
			return core.NotSent(errors.New("the bridge has no record of the message to mark read through"))
		}
		rr, ok := login.Client.(bridgev2.ReadReceiptHandlingNetworkAPI)
		if !ok {
			return nil // the Network takes no receipts, as bridgev2 would skip it
		}
		receipt := &bridgev2.MatrixReadReceipt{Portal: portal, EventID: eventID, Receipt: event.ReadReceipt{Timestamp: now}, ExactMessage: exact, ReadUpTo: now}
		if exact != nil {
			receipt.ReadUpTo = exact.Timestamp
		}
		if up != nil {
			receipt.LastRead = up.LastRead
			up = up.CopyWithoutValues()
		} else {
			up = database.UserPortalFor(login.UserLogin, portal.PortalKey)
		}
		if err := rr.HandleMatrixReadReceipt(ctx, receipt); err != nil {
			return networkError(err)
		}
		// What bridgev2 does after the connector takes a receipt.
		up.LastRead = receipt.ReadUpTo
		s.br.DB.UserPortal.Put(ctx, up)
		if s.br.DisappearLoop != nil {
			s.br.DisappearLoop.StartAllBefore(ctx, portal.MXID, receipt.ReadUpTo)
		}
		return nil
	})
}

// Mute implements core.Muter.
func (s *Session) Mute(ctx context.Context, chat string, until int64, took func() error) error {
	return s.gated(chat, func() error { return s.mute(ctx, chat, until, took) })
}

// mute is Mute under the Chat's leave gate. Where the connector handles
// mutes (WhatsApp, Instagram, LinkedIn, X), it hands it the mute as
// bridgev2 does with Beeper's mute account data, in the Chat's turn,
// through the sign-in bridgev2 counts in the Chat, and runs took in that
// turn once the connector took it. Where it doesn't (Slack, Roam), the
// mute is Companion's own: took runs at once and no Network hears of it.
func (s *Session) mute(ctx context.Context, chat string, until int64, took func() error) error {
	login, err := s.ready()
	if err != nil {
		return err
	}
	mh, ok := login.Client.(bridgev2.MuteHandlingNetworkAPI)
	if !ok {
		if err := took(); err != nil {
			return core.NotSent(err)
		}
		return nil
	}
	portal, err := s.portal(ctx, login, chat)
	if err != nil {
		return core.NotSent(err)
	}
	// Checked before the turn too, as markRead does: queueing the turn
	// records the sign-in in the portal, which is what this check reads.
	if _, err := s.readLogin(ctx, login, portal); err != nil {
		return core.NotSent(err)
	}
	return s.inTurn(login, portal, func(ctx context.Context, portal *bridgev2.Portal) error {
		up, err := s.readLogin(ctx, login, portal)
		if err != nil {
			return core.NotSent(err)
		}
		content := &event.BeeperMuteEventContent{MutedUntil: until}
		// What handleMatrixAccountData hands the connector.
		evt := &event.Event{
			Type: event.AccountDataBeeperMute, RoomID: portal.MXID, Sender: ownerMXID,
			Timestamp: time.Now().UnixMilli(), Content: event.Content{Parsed: content},
		}
		evt.Mautrix.EventSource = event.SourceAccountData
		msg := &bridgev2.MatrixMute{MatrixEventBase: bridgev2.MatrixEventBase[*event.BeeperMuteEventContent]{
			Event: evt, Content: content, Portal: portal,
		}}
		if err := mh.HandleMute(ctx, msg); err != nil {
			return networkError(err)
		}
		// The Network took it, so a failure from here on is no refusal.
		if err := took(); err != nil {
			// bridgev2's record stays as it was, so the Network's next
			// report of this mute differs from it and reaches the store.
			return err
		}
		// bridgev2 passes on a mute the Network reports only when it
		// differs from its record of the account in the Chat, so the record
		// takes the mute the Network now holds: a later change made on the
		// phone, back to what the record held before, then reaches the store.
		if up != nil {
			up = up.CopyWithoutValues()
		} else {
			up = database.UserPortalFor(login.UserLogin, portal.PortalKey)
		}
		up.MutedUntil = bridgev2.Unmuted
		if until != 0 {
			up.MutedUntil = time.UnixMilli(event.MutedForever.UnixMilli())
		}
		return s.br.DB.UserPortal.Put(ctx, up)
	})
}

// Tag implements core.Tagger.
func (s *Session) Tag(ctx context.Context, chat, tag string, took func() error) error {
	return s.gated(chat, func() error { return s.tag(ctx, chat, tag, took) })
}

// tag is Tag under the Chat's leave gate, mute's twin for a pin. Where the
// connector handles room tags (WhatsApp, Instagram, LinkedIn, X, Slack), it
// hands it the tags bridgev2 builds from Beeper's room tags account data,
// the favourite tag alone for a pin and no tag for an unpin, in the Chat's
// turn, through the sign-in bridgev2 counts in the Chat, and runs took in
// that turn once the connector took it. Each connector reads the favourite
// tag as its own: a pin on WhatsApp, Instagram and X, a star on LinkedIn
// and Slack. Where the connector has none (Roam), the pin is Companion's
// own: took runs in the turn and no Network hears of it.
func (s *Session) tag(ctx context.Context, chat, tag string, took func() error) error {
	login, err := s.ready()
	if err != nil {
		return err
	}
	th, handles := login.Client.(bridgev2.TagHandlingNetworkAPI)
	portal, err := s.portal(ctx, login, chat)
	if err != nil {
		return core.NotSent(err)
	}
	// Checked before the turn too, as mute does.
	if handles {
		if _, err := s.readLogin(ctx, login, portal); err != nil {
			return core.NotSent(err)
		}
	}
	return s.inTurn(login, portal, func(ctx context.Context, portal *bridgev2.Portal) error {
		if handles {
			if _, err := s.readLogin(ctx, login, portal); err != nil {
				return core.NotSent(err)
			}
		}
		// A leave still unsure passed the gate, and the Network's word that
		// it went may have come in an earlier turn: read the mark again.
		if s.st != nil && s.st.MayHaveLeft(chat) {
			return core.NotSent(errNotOwnChat)
		}
		if !handles {
			if err := took(); err != nil {
				return core.NotSent(err)
			}
			return nil
		}
		content := &event.TagEventContent{Tags: event.Tags{}}
		if tag != "" {
			content.Tags[event.RoomTag(tag)] = event.TagMetadata{}
		}
		// What handleMatrixAccountData hands the connector.
		evt := &event.Event{
			Type: event.AccountDataRoomTags, RoomID: portal.MXID, Sender: ownerMXID,
			Timestamp: time.Now().UnixMilli(), Content: event.Content{Parsed: content},
		}
		evt.Mautrix.EventSource = event.SourceAccountData
		msg := &bridgev2.MatrixRoomTag{MatrixEventBase: bridgev2.MatrixEventBase[*event.TagEventContent]{
			Event: evt, Content: content, Portal: portal,
		}}
		if err := th.HandleRoomTag(ctx, msg); err != nil {
			return networkError(err)
		}
		// The Network took it, so a failure from here on is no refusal.
		return took()
	})
}

// readLogin is bridgev2's check before it hands the connector a receipt:
// the sign-in it prefers for the portal, which must be this one. In a Chat
// keyed to an account that is the account; in one shared by sign-ins, such
// as a channel, it is one bridgev2 counts in the Chat, so a room an earlier
// sign-in shared is refused. It returns this sign-in's record of the
// portal, or nil when it has none.
func (s *Session) readLogin(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) (*database.UserPortal, error) {
	preferred, up, err := portal.FindPreferredLogin(ctx, login.User, false)
	if err != nil {
		return nil, err
	}
	if preferred == nil || preferred.ID != login.ID {
		return nil, errors.New("bridgev2 counts another sign-in in this Chat")
	}
	return up, nil
}

// inTurn runs fn in portal's turn of bridgev2's event queue, which handles
// a portal's events one at a time: the Network's messages, deletions and
// receipts as they come, and the program's own writes. A message the
// Network is delivering is then in bridgev2's record before fn looks, and
// nothing else in the Chat runs beside fn. PortalEventBuffer is 0, so the
// queue is the portal's lock, and inTurn returns once fn has run.
//
// The turn is a remote event that bridgev2 hands to its own pre-handler
// (RemotePreHandlerWithResult), which runs fn and ends the event there.
// Queueing it records the sign-in in the portal, as any remote event does.
// fn's error comes back as it is. A turn that never ran (the portal has no
// room, or is being deleted) is a sure refusal; one still running when
// bridgev2 stops waiting for it is unsure.
func (s *Session) inTurn(login *bridgev2.UserLogin, portal *bridgev2.Portal, fn func(ctx context.Context, portal *bridgev2.Portal) error) error {
	turn := &portalTurn{key: portal.PortalKey, fn: fn, started: make(chan struct{}), done: make(chan struct{})}
	res := s.br.QueueRemoteEvent(login, turn)
	select {
	case <-turn.done:
		return turn.err
	default:
	}
	select {
	case <-turn.started:
		return errors.New("the write is taking long, and bridgev2 stopped waiting for it")
	default:
	}
	if res.Error != nil {
		return core.NotSent(res.Error)
	}
	return core.NotSent(errors.New("the bridge did not take the write"))
}

// portalTurn is inTurn's remote event.
type portalTurn struct {
	key     networkid.PortalKey
	fn      func(ctx context.Context, portal *bridgev2.Portal) error
	started chan struct{}
	done    chan struct{}
	err     error
}

func (t *portalTurn) GetType() bridgev2.RemoteEventType { return bridgev2.RemoteEventUnknown }
func (t *portalTurn) GetPortalKey() networkid.PortalKey { return t.key }
func (t *portalTurn) GetSender() bridgev2.EventSender   { return bridgev2.EventSender{} }
func (t *portalTurn) AddLogContext(c zerolog.Context) zerolog.Context {
	return c.Str("companion_turn", "write")
}

// PreHandleWithResult runs the turn and ends the event. A turn that panics
// leaves its error unsure, and bridgev2 recovers the panic.
func (t *portalTurn) PreHandleWithResult(ctx context.Context, portal *bridgev2.Portal) *bridgev2.EventHandlingResult {
	close(t.started)
	t.err = errors.New("the write stopped before it finished")
	defer close(t.done)
	if portal.PortalKey != t.key {
		t.err = core.NotSent(errors.New("bridgev2 handed the write to another portal"))
	} else {
		t.err = t.fn(ctx, portal)
	}
	res := bridgev2.EventHandlingResultSuccess
	return &res
}

// historyPortal is portal for FetchOlder. On a Network that writes to the
// Chats it sent, portal refuses a Chat the store holds that bridgev2 has no
// room for, such as one kept history brought back that the Network hasn't
// sent this sign-in yet, since a room made from the store row alone would
// open writes to it. An Adapter that can ask its Network about the Chat
// (ChatConfirmer, Slack) makes the room from the Network's own answer
// instead, under the key the Network gives, so the Chat's history loads.
// The room then stands for the Network having sent the Chat, writes
// included. Instagram has no such Adapter and keeps the refusal.
func (s *Session) historyPortal(ctx context.Context, login *bridgev2.UserLogin, chat string) (*bridgev2.Portal, error) {
	portal, err := s.portal(ctx, login, chat)
	cc, confirms := s.ad.(ChatConfirmer)
	if err == nil || !confirms || !writesExistingChats(s.ad) {
		return portal, err
	}
	key, stored := s.storedKey(chat)
	if !stored || s.messageRequest(ctx, key) {
		return nil, err
	}
	info, cerr := cc.ConfirmChat(ctx, login, key)
	if cerr != nil {
		return nil, cerr
	}
	if portal, err = s.br.GetPortalByKey(ctx, key); err != nil {
		return nil, err
	}
	if portal == nil {
		return nil, errors.New("no portal")
	}
	if portal.MXID == "" {
		if err := portal.CreateMatrixRoom(ctx, login, info); err != nil {
			return nil, err
		}
	}
	return portal, nil
}

// ChatConfirmer is an Adapter whose Network can say, for this sign-in,
// whether it holds a Chat and under which key, and which holds no message
// requests. Slack is one.
type ChatConfirmer interface {
	// ConfirmChat asks the Network for the Chat keyed key as this sign-in
	// sees it and returns its info. It fails when the account is not in the
	// Chat, when the Network keys it otherwise, and for anything that is no
	// Chat.
	ConfirmChat(ctx context.Context, login *bridgev2.UserLogin, key networkid.PortalKey) (*bridgev2.ChatInfo, error)
}

// FetchOlder implements core.Session. It runs one page of backwards
// history for the Chat ahead of the queue.
func (s *Session) FetchOlder(ctx context.Context, chat string) error {
	login, err := s.ready()
	if err != nil {
		return err
	}
	portal, err := s.historyPortal(ctx, login, chat)
	if err != nil {
		return err
	}
	done := make(chan error, 1)
	s.br.WakeupBackfillQueue(&bridgev2.ManualBackfill{
		Source: login, Portal: portal, RequestCtx: ctx,
		DoneCallback: func(err error) {
			select {
			case done <- err:
			default:
			}
		},
	})
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// File implements core.Session.
func (s *Session) File(ctx context.Context, m store.Message, dir string) (string, error) {
	if m.File == nil || m.File.URI == "" {
		return "", errors.New("no file")
	}
	uri := id.ContentURIString(m.File.URI)
	if local := s.mx.localPath(uri); local != "" {
		return local, nil
	}
	dest := fetchedPath(m.File.URI, dir)
	if _, err := os.Stat(dest); err == nil {
		return dest, nil
	}
	dm, ok := s.conn.(bridgev2.DirectMediableNetwork)
	if !ok {
		return "", errors.New("this Network cannot fetch files")
	}
	mediaID, err := s.mx.ParseContentURI(ctx, uri)
	if err != nil {
		return "", err
	}
	resp, err := dm.Download(ctx, mediaID, nil)
	if errors.Is(err, bridgev2.ErrNotLoggedIn) {
		// The Network signed the account out: file.get answers
		// not_signed_in.
		return "", core.ErrSignedOut
	}
	if err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(dir, "tmp-*")
	if err != nil {
		return "", err
	}
	source := tmp.Name()
	switch r := resp.(type) {
	case *mediaproxy.GetMediaResponseData:
		_, err = io.Copy(tmp, r.Reader)
		r.Reader.Close()
	case *mediaproxy.GetMediaResponseCallback:
		_, err = r.Callback(tmp)
	case *mediaproxy.GetMediaResponseFile:
		var meta *mediaproxy.FileMeta
		meta, err = r.Callback(tmp)
		if err == nil && meta != nil && meta.ReplacementFile != "" {
			os.Remove(tmp.Name())
			source = meta.ReplacementFile
		}
	case *mediaproxy.GetMediaResponseURL:
		err = s.fetchLink(ctx, mediaID, r.URL, tmp)
	default:
		err = errors.New("the Network answered with something other than the file")
	}
	tmp.Close()
	if err != nil {
		os.Remove(source)
		return "", err
	}
	if err := os.Rename(source, dest); err != nil {
		os.Remove(source)
		return "", err
	}
	os.Chmod(dest, 0o600)
	return dest, nil
}

// LinkFetcher is an Adapter whose connector answers some files with a link
// to fetch, as Slack's does for a workspace's custom emoji. It names the
// links the program fetches, by the media they stand for and where they
// point; any other link is refused, so a Slack file shared from another
// service stays unfetched.
type LinkFetcher interface {
	FetchesLink(media networkid.MediaID, u *url.URL) bool
}

// linkClienter is a LinkFetcher with its own HTTP client, for tests.
type linkClienter interface {
	LinkClient() *http.Client
}

// maxLinkBytes is the most a file fetched by link may hold. A Slack custom
// emoji is at most 128 KB.
const maxLinkBytes = 4 << 20

var errLinkRefused = errors.New("the Network answered with a link the program does not fetch")

// fetchLink writes the picture at a link the connector gave to w: over
// https only, from a host the Adapter allows, with no token or cookie,
// following no redirect to another host, an image by its first bytes, and
// no bigger than maxLinkBytes.
func (s *Session) fetchLink(ctx context.Context, media networkid.MediaID, raw string, w io.Writer) error {
	lf, ok := s.ad.(LinkFetcher)
	if !ok {
		return errLinkRefused
	}
	var hc *http.Client
	if c, ok := s.ad.(linkClienter); ok {
		hc = c.LinkClient()
	}
	allowed := func(u *url.URL) bool { return lf.FetchesLink(media, u) }
	return fetchLink(ctx, hc, raw, allowed, maxLinkBytes, w)
}

func fetchLink(ctx context.Context, hc *http.Client, raw string, allowed func(*url.URL) bool, limit int64, w io.Writer) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || !allowed(u) {
		return errLinkRefused
	}
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	out := *hc
	out.Jar = nil
	out.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if req.URL.Scheme != "https" || req.URL.Host != u.Host || req.URL.User != nil || len(via) >= 5 {
			return errLinkRefused
		}
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	resp, err := out.Do(req)
	if err != nil {
		// The error names the link; the caller logs none of it.
		return errors.New("the link did not answer")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the link answered with status %d", resp.StatusCode)
	}
	if resp.ContentLength > limit {
		return errors.New("the file at the link is too big")
	}
	// Only a picture is kept: Session.File removes what a failed copy left.
	body, err := picture.Reader(resp.Body, limit)
	if err != nil {
		return err
	}
	_, err = io.Copy(w, body)
	return err
}

// ---------- new Chats ----------

// PhoneChecker is an Adapter that can ask its Network which phone numbers
// have an account, without opening a Chat. WhatsApp is one.
type PhoneChecker interface {
	CheckPhones(ctx context.Context, login *bridgev2.UserLogin, phones []string) ([]core.Contact, error)
}

// ChecksPhones implements core.ContactChecker.
func (s *Session) ChecksPhones() bool {
	_, ok := s.ad.(PhoneChecker)
	return ok
}

// CheckPhones implements core.ContactChecker.
func (s *Session) CheckPhones(ctx context.Context, phones []string) ([]core.Contact, error) {
	pc, ok := s.ad.(PhoneChecker)
	if !ok {
		return nil, errors.New("this Network checks no numbers")
	}
	login, err := s.ready()
	if err != nil {
		return nil, err
	}
	return pc.CheckPhones(ctx, login, phones)
}

// CreatesChats implements core.ChatCreator: a Network whose writes reach any
// Chat, or the Chats chats.create gave, starts new ones, and so does one the
// program makes groups on.
func (s *Session) CreatesChats() bool {
	_, created := writesCreatedChats(s.ad)
	_, groups := groupMaker(s.ad)
	return writesAnyChat(s.ad) || created || groups
}

// CreateChat implements core.ChatCreator through the connector's own calls
// for a new Chat, as bridgev2's provisioning makes one: CreateChatWithGhost
// for the one-to-one Chat, which sends nothing anyone sees, and CreateGroup
// for a group, or the Adapter's own GroupCreator where the connector makes
// none. The portal gets its room, which puts the Chat in the store.
//
// A group's failure from the call on is unsure on every Network, since the
// group may exist, but a refusal the Adapter's CreateRefuser reads and a
// failure its GroupCreator marks sure.
//
// On a Network whose writes reach the Chats chats.create gave (LinkedIn, X)
// LinkedIn's connector may send a message
// as the account to open the conversation, so every failure from the call on
// is unsure there too, but a refusal its CreateRefuser reads. X's start of a
// one-to-one Chat sends nothing
// (OpeningText ""): it asks X whether the account may message the person and
// names the conversation, so every failure there is sure, and its
// CreateRefuser says why. Once the store holds the Chat it is recorded as
// one chats.create gave, and the connector's opening message, if any, is
// deleted for everyone (clearOpening).
func (s *Session) CreateChat(ctx context.Context, members []string, name string) (core.Created, error) {
	created, onCreated := writesCreatedChats(s.ad)
	maker, makes := groupMaker(s.ad)
	group := name != "" || len(members) != 1
	if !writesAnyChat(s.ad) && !(group && makes) && !(!group && onCreated) {
		return core.Created{}, core.NotSent(errNotOwnChat)
	}
	// sends is whether the connector's create may have sent a message.
	sends := onCreated && created.OpeningText() != ""
	login, err := s.ready()
	if err != nil {
		return core.Created{}, err
	}
	began := time.Now()
	var resp *bridgev2.CreateChatResponse
	if !group {
		api, ok := login.Client.(bridgev2.GhostDMCreatingNetworkAPI)
		if !ok {
			return core.Created{}, core.NotSent(errors.New("the connector starts no one-to-one Chat"))
		}
		ghost, err := s.br.GetGhostByID(ctx, networkid.UserID(members[0]))
		if err != nil || ghost == nil {
			return core.Created{}, core.NotSent(errors.New("no ghost for the member"))
		}
		resp, err = api.CreateChatWithGhost(ctx, ghost)
		if err != nil {
			if onCreated {
				if r, ok := created.(CreateRefuser); ok {
					if refusal, sure := r.CreateRefused(err); sure {
						return core.Created{}, core.NotSentFor(err, refusal)
					}
				}
				// The connector may have sent its opening message first,
				// unless the Network refused the request that sends it.
				if sends {
					return core.Created{}, err
				}
			}
			return core.Created{}, core.NotSent(err)
		}
	} else {
		create, ok := s.groupCreate(login)
		if !ok {
			return core.Created{}, core.NotSent(errors.New("the connector makes no group"))
		}
		ids := make([]networkid.UserID, len(members))
		for i, m := range members {
			ids[i] = networkid.UserID(m)
		}
		params := &bridgev2.GroupCreateParams{Name: &event.RoomNameEventContent{Name: name}, Participants: ids}
		if makes {
			params.Type = maker.GroupType()
		}
		resp, err = create(ctx, params)
		if err != nil {
			if core.IsNotSent(err) {
				return core.Created{}, err
			}
			if makes {
				if refusal, sure := maker.CreateRefused(err); sure {
					return core.Created{}, core.NotSentFor(err, refusal)
				}
			}
			// The Network may have made the group before it failed.
			return core.Created{}, err
		}
		if resp != nil {
			s.addSelf(login, resp.PortalInfo)
		}
	}
	// Past a group's making, a failure leaves a group that exists, so it is
	// unsure, and so is any failure where the connector may have sent its
	// opening message.
	fail := func(err error) (core.Created, error) {
		if group || sends {
			return core.Created{}, err
		}
		return core.Created{}, core.NotSent(err)
	}
	if resp == nil {
		return fail(errors.New("the connector answered nothing"))
	}
	portal := resp.Portal
	if portal == nil {
		if portal, err = s.br.GetPortalByKey(ctx, resp.PortalKey); err != nil || portal == nil {
			return fail(errors.New("no portal for the new Chat"))
		}
	}
	if portal.MXID == "" {
		if err := portal.CreateMatrixRoom(ctx, login, resp.PortalInfo); err != nil {
			return fail(err)
		}
	}
	chat := string(portal.ID)
	if c, err := s.st.GetChat(chat); err != nil || c == nil {
		return fail(errors.New("the new Chat was not stored"))
	}
	out := core.Created{Chat: chat}
	if onCreated {
		if err := s.st.MarkCreated(chat, began.UnixMilli()); err != nil {
			return fail(err)
		}
		out.Opening = s.clearOpening(ctx, login, portal, created.OpeningText(), began)
	}
	if late, ok := s.ad.(LateGroupNamer); ok && group && name != "" && late.NamesGroupsLate() {
		out.Unnamed = s.nameGroup(ctx, login, portal, name) != nil
	}
	return out, nil
}

// groupCreate is the call that makes a group: the Adapter's own, else the
// connector's.
func (s *Session) groupCreate(login *bridgev2.UserLogin) (func(context.Context, *bridgev2.GroupCreateParams) (*bridgev2.CreateChatResponse, error), bool) {
	if gc, ok := s.ad.(GroupCreator); ok {
		return func(ctx context.Context, params *bridgev2.GroupCreateParams) (*bridgev2.CreateChatResponse, error) {
			return gc.MakeGroup(ctx, login, params)
		}, true
	}
	api, ok := login.Client.(bridgev2.GroupCreatingNetworkAPI)
	if !ok {
		return nil, false
	}
	return api.CreateGroup, true
}

// addSelf puts the account in a new group's member list when the connector
// listed only the people it was given, as LinkedIn's does.
func (s *Session) addSelf(login *bridgev2.UserLogin, info *bridgev2.ChatInfo) {
	self := s.selfUser()
	if info == nil || info.Members == nil || info.Members.MemberMap == nil || self == "" {
		return
	}
	if _, ok := info.Members.MemberMap[self]; !ok {
		info.Members.MemberMap[self] = bridgev2.ChatMember{
			EventSender: bridgev2.EventSender{IsFromMe: true, SenderLogin: login.ID, Sender: self}, Membership: event.MembershipJoin,
		}
	}
}

// nameGroup names a group the account just made, at the Network and then in
// the store. bridgev2 saves a name only for a rename it handed the connector
// itself, and the Network's own notice of this one may come late or never. The
// group stands whatever this answers, and an error says the Network didn't
// take the name.
func (s *Session) nameGroup(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal, name string) error {
	api, ok := login.Client.(bridgev2.RoomNameHandlingNetworkAPI)
	if !ok {
		return errors.New("the connector names no group")
	}
	before := portal.Name
	took, err := api.HandleMatrixRoomName(ctx, &bridgev2.MatrixRoomName{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.RoomNameEventContent]{Content: &event.RoomNameEventContent{Name: name}, Portal: portal},
	})
	if err != nil {
		return err
	}
	if !took {
		return errors.New("the connector didn't apply the name")
	}
	if err := s.inTurn(login, portal, func(ctx context.Context, portal *bridgev2.Portal) error {
		// A name the Network sent meanwhile is at least as new as this one.
		if portal.Name == before {
			portal.UpdateInfo(ctx, &bridgev2.ChatInfo{Name: &name}, login, nil, time.Now())
		}
		return nil
	}); err != nil {
		login.Log.Warn().Err(err).Msg("A new group was named, but the name wasn't stored yet")
	}
	return nil
}

// How long clearOpening waits for the connector's opening message to reach
// the store, and how often it looks. LinkedIn stamps the message with its own
// clock, so one from up to openingSkew before the create counts as this one.
var (
	openingWait  = 6 * time.Second
	openingPoll  = 200 * time.Millisecond
	openingSkew  = time.Minute
	openingFetch = 20
)

// clearOpening finds the message the connector sent as the account to open a
// Chat that did not exist, text exactly, sent since began, and deletes it for
// everyone through the connector, as bridgev2 hands over a redaction. It
// answers nil when none reached the store in openingWait: the conversation
// was there before, or the message came late. Only the newest message that
// matches is deleted, and only in a Chat this create gave.
func (s *Session) clearOpening(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal, text string, began time.Time) *core.Opening {
	if text == "" {
		return nil
	}
	since := began.Add(-openingSkew).UnixMilli()
	find := func() *store.Message {
		msgs, err := s.st.Page(string(portal.ID), nil, openingFetch)
		if err != nil {
			return nil
		}
		for i := range msgs {
			m := msgs[i]
			if m.FromMe && !m.Gone && m.Text == text && m.TS >= since {
				return &m
			}
		}
		return nil
	}
	deadline := time.Now().Add(openingWait)
	m := find()
	for m == nil && time.Now().Before(deadline) {
		time.Sleep(openingPoll)
		m = find()
	}
	if m == nil {
		return nil
	}
	opening := &core.Opening{ID: m.ID, Part: m.Part}
	if m.Ref == "" {
		return opening
	}
	evt := &event.Event{
		Type: event.EventRedaction, ID: s.mx.newEventID(), RoomID: portal.MXID, Sender: ownerMXID,
		Timestamp: time.Now().UnixMilli(), Redacts: id.EventID(m.Ref),
		Content: event.Content{Parsed: &event.RedactionEventContent{Redacts: id.EventID(m.Ref)}},
	}
	opening.Deleted = s.deliver(ctx, login, evt) == nil
	return opening
}

// imageSize reads a PNG, JPEG or GIF's size from its header, or 0, 0.
func imageSize(path string) (int, int) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0
	}
	defer f.Close()
	c, _, err := image.DecodeConfig(f)
	if err != nil {
		return 0, 0
	}
	return c.Width, c.Height
}
