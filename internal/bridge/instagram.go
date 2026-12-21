package bridge

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"time"

	"go.mau.fi/mautrix-meta/pkg/igconnector"
	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/dgw"
	"go.mau.fi/mautrix-meta/pkg/messagix/graphql"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	metatypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/mautrix-meta/pkg/metaid"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// Instagram's connector handles mutes, so chats.mute reaches Instagram (Session.Mute).
var _ bridgev2.MuteHandlingNetworkAPI = (*igconnector.IGClient)(nil)

// Instagram's connector handles room tags, so chats.tag's pin reaches Instagram as its pin (Session.Tag).
var _ bridgev2.TagHandlingNetworkAPI = (*igconnector.IGClient)(nil)

// Instagram is the Adapter for mautrix-meta's Instagram connector, and no
// other mode of mautrix-meta. It signs in through the cookies flow only:
// Companion's window reads Instagram's cookies from the site's own page.
//
// Instagram keys a one-to-one Chat by the other person's number, and the
// account by its own, so a Chat ID is the bare thread number. The own Chat
// of an account is the one-to-one Chat with another Instagram account
// signed in to this same program, and nothing else. Every account folder
// runs its own bridge, so the Adapter keeps the list of signed-in accounts
// that all of them share. Make it with NewInstagram.
type Instagram struct{ peers *igPeers }

// NewInstagram makes the Instagram Adapter with an empty list of signed-in
// accounts. The zero Instagram has no list, so it owns no Chat.
func NewInstagram() Instagram {
	return Instagram{peers: &igPeers{logins: map[networkid.UserLoginID]*bridgev2.UserLogin{}}}
}

func (Instagram) Name() string { return "instagram" }

func (Instagram) Flows() []core.Flow {
	return listedFlows((&igconnector.IGConnector{}).GetLoginFlows(), igconnector.FlowIDCookies)
}

// Instagram's connector leaves the fetch of older Chats off in its example,
// so only the inbox's first page would ever arrive. The Owner decided on
// 2026-11-23 to fetch at most 20 pages, one every 2 seconds, since Instagram
// can lock an account it reads as automated. The connector counts the pages
// after the first (igconnector chatsync.go doChatBackfill), so 19 makes 20.
// Pages after the first hold 5 Chats, about 110 in all. A login that hasn't
// finished resumes at its next connect, and the connector counts a resumed
// run from 1 again, so the cap holds per run, not per login.
const (
	instagramThreadPages = 19
	instagramThreadDelay = 2 * time.Second
)

func (Instagram) Connector() (bridgev2.NetworkConnector, error) {
	conn := &igconnector.IGConnector{}
	if err := exampleConfig(igconnector.ExampleConfig, "", &conn.Config); err != nil {
		return nil, err
	}
	conn.Config.ThreadBackfill.BatchCount = instagramThreadPages
	conn.Config.ThreadBackfill.BatchDelay = instagramThreadDelay
	return conn, nil
}

// igPeers is every Instagram account signed in to this program, by its ID.
type igPeers struct {
	mu     sync.Mutex
	logins map[networkid.UserLoginID]*bridgev2.UserLogin
}

func (p *igPeers) add(login *bridgev2.UserLogin) {
	if p == nil || login == nil {
		return
	}
	p.mu.Lock()
	p.logins[login.ID] = login
	p.mu.Unlock()
}

func (p *igPeers) remove(login *bridgev2.UserLogin) {
	if p == nil || login == nil {
		return
	}
	p.mu.Lock()
	if p.logins[login.ID] == login {
		delete(p.logins, login.ID)
	}
	p.mu.Unlock()
}

// signedIn reports whether the account is signed in to this program now: it
// is on the list, its bridge still holds it, which stops when it signs out,
// and its connector says it is signed in, which stops when Instagram drops
// its cookies.
func (p *igPeers) signedIn(account networkid.UserLoginID) bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	login := p.logins[account]
	p.mu.Unlock()
	return login != nil && login.Bridge != nil && login.Bridge.GetCachedUserLoginByID(account) == login &&
		login.Client != nil && login.Client.IsLoggedIn()
}

func (p *igPeers) ids() []networkid.UserLoginID {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]networkid.UserLoginID, 0, len(p.logins))
	for account := range p.logins {
		out = append(out, account)
	}
	return out
}

// isThreadNumber reports whether s is a Chat ID as Instagram's connector
// makes it: a positive number of 1 to 20 digits with no sign, no leading
// zero and nothing else.
func isThreadNumber(s string) bool {
	if len(s) < 1 || len(s) > 20 || s[0] == '0' {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// OwnChats lists the Chats with each other signed-in account that the
// Network has sent. A Chat it has not sent yet is not listed: until then
// nothing can be written to it.
func (a Instagram) OwnChats(login *bridgev2.UserLogin) []networkid.PortalID {
	var out []networkid.PortalID
	for _, account := range a.peers.ids() {
		if a.IsOwnChat(login, networkid.PortalID(account)) {
			out = append(out, networkid.PortalID(account))
		}
	}
	return out
}

// IsOwnChat holds for one Chat only: the one-to-one Chat of this account,
// as the Network sent it, whose other member is another Instagram account
// signed in to this program now. Its ID is that account's number. A group,
// a person not signed in here, the account's own note-to-self, and a Chat
// the Network has not sent all fail.
func (a Instagram) IsOwnChat(login *bridgev2.UserLogin, portal networkid.PortalID) bool {
	if login == nil || login.Bridge == nil || !isThreadNumber(string(portal)) {
		return false
	}
	other := networkid.UserLoginID(portal)
	if other == login.ID || !a.peers.signedIn(other) {
		return false
	}
	row, err := login.Bridge.DB.Portal.GetByKey(context.Background(), networkid.PortalKey{ID: portal, Receiver: login.ID})
	return err == nil && row != nil && row.RoomType == database.RoomTypeDM && row.OtherUserID == networkid.UserID(portal)
}

// Self is the account's own number, which its messages carry as sender.
func (Instagram) Self(login *bridgev2.UserLogin) networkid.UserID {
	if login == nil {
		return ""
	}
	return networkid.UserID(login.ID)
}

// Handle gives every user ID as the Network's own: Instagram keys people by
// its own numbers, never by phone number.
func (Instagram) Handle(user networkid.UserID) core.Handle {
	return core.NetworkIDHandle(string(user))
}

// HistoryComplete is false: the connector answers "no more" for an empty
// page and for a Chat it has no place to start from, as well as when
// Instagram says it holds nothing older, and the two cannot be told apart.
func (Instagram) HistoryComplete(context.Context, *bridgev2.UserLogin, networkid.PortalID) bool {
	return false
}

// CodeLifetime is 0: the cookies sign-in shows no codes.
func (Instagram) CodeLifetime(int) time.Duration { return 0 }

// Watch puts the signed-in account on the shared list. Instagram gives no
// figure for how far history has come.
func (a Instagram) Watch(login *bridgev2.UserLogin, _ func(int)) { a.peers.add(login) }

// Forget takes the account off the shared list when its folder closes or
// it signs out.
func (a Instagram) Forget(login *bridgev2.UserLogin) { a.peers.remove(login) }

// WritesExistingChats is the Owner's decision of 2026-11-26: on Instagram
// the program may send, reply, react, edit, delete and mark read in any
// Chat the Network has sent that is not a message request. It starts no
// one-to-one Chat, and makes groups (GroupRule).
func (Instagram) WritesExistingChats() bool { return true }

// instagramCreateGroup is the GraphQL document the connector makes a group
// with.
const instagramCreateGroup = "useCreateOpenGroupThreadOffMsysMutation"

// The connector sends a document again after a 5xx or a dropped connection,
// up to five times, so one create could make several groups. This one goes
// once: its outcome is then unsure, and the caller asks.
func init() {
	doc := graphql.GraphQLDocs[instagramCreateGroup]
	doc.NoRetry = true
	graphql.GraphQLDocs[instagramCreateGroup] = doc
}

// GroupRule implements GroupMaker (the Owner's decision of 2026-12-17). The
// most is the connector's own figure or the program's, whichever is less.
func (Instagram) GroupRule() core.GroupRule {
	return core.GroupRule{Name: core.GroupNameOptional, Least: 2, Most: core.MaxGroupMembers}
}

// GroupType implements GroupMaker.
func (Instagram) GroupType() string { return "group" }

// NamesGroupsLate implements LateGroupNamer: the connector's create sends
// only the members.
func (Instagram) NamesGroupsLate() bool { return true }

// ValidMember takes the number the connector keys people by: 1 to 19 ASCII
// digits with no leading zero, since it reads them as an int64.
func (Instagram) ValidMember(user networkid.UserID) bool {
	n, err := strconv.ParseInt(string(user), 10, 64)
	return err == nil && n > 0 && strconv.FormatInt(n, 10) == string(user)
}

// CreateRefused reads a group create's error. Only an answer to the create
// itself counts: the connector wraps that one in a RespError, and reads the
// new thread after it, whose own rate limit or sign-out comes unwrapped and
// means the group was made. A GraphQL error can come with a group made, and
// so can any code not named here, so those stay unsure.
func (Instagram) CreateRefused(err error) (core.Refusal, bool) {
	var re bridgev2.RespError
	if !errors.As(err, &re) {
		return core.Refusal{}, false
	}
	switch {
	case errors.Is(err, httpclient.ErrRateLimited):
		return core.Refusal{Reason: core.RefusalRateLimited, Status: http.StatusTooManyRequests}, true
	case errors.Is(err, httpclient.ErrTokenInvalidatedRedirect), errors.Is(err, metatypes.ErrPleaseLogIn):
		return core.Refusal{Reason: core.RefusalSignedOut}, true
	case errors.Is(err, httpclient.ErrChallengeRequired), errors.Is(err, httpclient.ErrCheckpointRequired):
		return core.Refusal{Reason: core.RefusalBlocked}, true
	case errors.Is(err, metatypes.ErrContentUnavailable), errors.Is(err, metatypes.ErrPleaseReloadPage):
		return core.Refusal{Reason: core.RefusalRefused}, true
	}
	return core.Refusal{}, false
}

// Leavable implements ChatLeaver: a group. The Session has already refused
// a one-to-one Chat, which Instagram has no leave for.
func (Instagram) Leavable(portal *bridgev2.Portal) bool { return true }

// Leave implements ChatLeaver through the connector's membership handling,
// which leaves the thread (LeaveGroup). That handling first looks up the
// account's Instagram ID and fails without it, though the leave needs none,
// so with no ID found the leave goes to the client's LeaveGroup directly.
// Its error there is sorted as the connector's own handling sorts it
// (instagramLeaveError).
func (Instagram) Leave(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) error {
	ic, ok := login.Client.(*igconnector.IGClient)
	if !ok || ic == nil || ic.Client == nil || ic.Main == nil || ic.Main.DB == nil {
		return core.NotSent(errors.New("not signed in"))
	}
	if igid, err := ic.Main.DB.GetIGUserForFBID(ctx, metaid.ParseUserLoginID(login.ID)); err == nil && igid != "" {
		return leaveByMembership(ctx, login, portal)
	}
	thread := metaid.ParseFBPortalID(portal.ID)
	if thread == 0 {
		return core.NotSent(errors.New("not a thread"))
	}
	_, err := ic.Client.LeaveGroup(ctx, &slidetypes.LeaveThreadRequest{ThreadID: strconv.FormatInt(thread, 10)})
	return instagramLeaveError(err)
}

// instagramLeaveError sorts an error from the client's LeaveGroup as the
// connector's membership handling would (wrapInstagramError, which it does
// not export): a sure refusal for a client that isn't connected, a sign-in
// Instagram ended or holds for a check, content Instagram rejected, and a
// thread it doesn't know. Anything else, a timeout or a retried request
// among them, may have gone through and stays unsure.
func instagramLeaveError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, instameow.ErrClientIsNil), errors.Is(err, dgw.ErrSocketNotOpen),
		errors.Is(err, httpclient.ErrTokenInvalidated),
		errors.Is(err, httpclient.ErrChallengeRequired), errors.Is(err, httpclient.ErrCheckpointRequired),
		errors.Is(err, httpclient.ErrConsentRequired), errors.Is(err, httpclient.ErrAccountSuspended),
		errors.Is(err, metatypes.ErrContentUnavailable), errors.Is(err, instameow.ErrThreadNotFound):
		return core.NotSent(err)
	}
	return err
}
