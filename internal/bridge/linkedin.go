package bridge

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	linkedin "go.mau.fi/mautrix-linkedin/pkg/connector"
	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// LinkedIn's connector handles mutes, so chats.mute reaches LinkedIn (Session.Mute).
var _ bridgev2.MuteHandlingNetworkAPI = (*linkedin.LinkedInClient)(nil)

// LinkedIn's connector handles room tags, so chats.tag's pin reaches LinkedIn as its star (Session.Tag).
var _ bridgev2.TagHandlingNetworkAPI = (*linkedin.LinkedInClient)(nil)

// LinkedIn is the Adapter for mautrix-linkedin. It signs in through the
// cookies flow only: Companion's window reads the Cookie header and two
// LinkedIn headers from the site's own page.
//
// A Chat's ID is the connector's portal ID, the conversation's URN
// ("urn:li:msg_conversation:..."), as LinkedIn gives it. A person's ID is
// the bare profile ID from their URN, and the account's own is its login ID.
//
// LinkedIn has no Chat of the account with itself, so no Chat is own. The
// gate lets writes into any Chat LinkedIn has sent (WritesExistingChats) and
// a Chat chats.create gave (decision 39, WritesCreatedChats). A
// message request takes a read mark and a text send, which accepts it
// (SendsIntoRequests). Every other write stays shut there.
type LinkedIn struct{}

func (LinkedIn) Name() string { return "linkedin" }

func (LinkedIn) Flows() []core.Flow {
	return listedFlows((&linkedin.LinkedInConnector{}).GetLoginFlows(), linkedin.FlowIDCookies)
}

func (LinkedIn) Connector() (bridgev2.NetworkConnector, error) {
	conn := &linkedin.LinkedInConnector{}
	// The name template ends every person's name with " (LinkedIn)".
	// Companion shows the name alone.
	if err := exampleConfig(linkedin.ExampleConfig, ` (LinkedIn)`, &conn.Config); err != nil {
		return nil, err
	}
	conn.Config.Sync.CreateLimit = linkedinChats
	conn.Config.Sync.UpdateLimit = linkedinChats
	return conn, nil
}

// The connector reads the inbox a page at a time by cursor, newest first,
// with no pause between pages, and stops at the inbox's end or after
// UpdateLimit conversations (chatsync.go syncConversations). A 429 waits 1,
// 2, 4, 8 and 16 minutes before it gives up. Its example makes Chats for the
// first 10 only but still reads every page. The Owner decided on 2026-11-23
// that a sign-in reads and lists the 200 most recent, about 10 pages, with no
// added pause. When a sync ends the connector saves when it started and later
// syncs stop at conversations older than that, so an older conversation
// arrives only once it has new activity. Since a83107d a sync saves its
// progress after each page, and one cut off resumes past what it covered. The
// limit holds per sync, so past 200 conversations changed while the program
// was off, the rest wait for their next activity. That commit renamed the
// saved boundary, so an account signed in before it reads the newest 200
// again once.
const linkedinChats = 200

// OwnChats is empty: LinkedIn has no Chat of the account with itself.
func (LinkedIn) OwnChats(*bridgev2.UserLogin) []networkid.PortalID { return nil }

// IsOwnChat is false for every Chat.
func (LinkedIn) IsOwnChat(*bridgev2.UserLogin, networkid.PortalID) bool { return false }

// ReactsOnOwnMessages lets a reaction on the account's own message through.
func (LinkedIn) ReactsOnOwnMessages() bool { return true }

// WritesCreatedChats is the Owner's decision of 2026-11-24 (decision 39): on
// LinkedIn the program may start a one-to-one Chat (chats.create) and send,
// react and mark read in a Chat it gave. The Owner widened it to groups on
// 2026-12-17 (GroupRule).
func (LinkedIn) WritesCreatedChats() bool { return true }

// GroupRule implements GroupMaker. The connector says LinkedIn's groups need
// a name. It makes one as it makes a one-to-one Chat, by sending its "New
// chat" into it, which the program deletes (OpeningText).
func (LinkedIn) GroupRule() core.GroupRule {
	return core.GroupRule{Name: core.GroupNameRequired, Least: 2, Most: core.MaxGroupMembers}
}

// GroupType implements GroupMaker.
func (LinkedIn) GroupType() string { return "group" }

// WritesExistingChats is the Owner's decision of 2026-12-06: on LinkedIn the
// program may send, reply, react and mark read in any Chat LinkedIn has sent
// that is not a message request. The connector marks a whole conversation
// read, whatever message a mark names.
func (LinkedIn) WritesExistingChats() bool { return true }

// SendsIntoRequests is the Owner's decision of 2026-12-11: a text message,
// a reply among them, may go to a message request, and accepts it as a reply
// on linkedin.com does. The connector declares AcceptWithMessage, so
// bridgev2 calls no separate accept, and its HandleMatrixMessage sends with
// conversationState ACCEPTED while the portal is flagged. It clears the flag
// when the account's own message comes back, or at the next sync. Files,
// reactions, edits and removals stay shut in a request.
func (LinkedIn) SendsIntoRequests() bool { return true }

// QuotesReplies implements ReplyQuoter: without the message a reply answers,
// the connector sends the reply with no quote.
func (LinkedIn) QuotesReplies() bool { return true }

// ValidMember takes a profile ID as the connector does (ValidateUserID):
// "ACoAA" and 39 characters in all, and nothing but letters, digits, "-" and
// "_", which the connector itself doesn't check.
func (LinkedIn) ValidMember(user networkid.UserID) bool {
	id := string(user)
	if len(id) != 39 || !strings.HasPrefix(id, "ACoAA") {
		return false
	}
	for _, r := range id {
		if !(r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

// CreateRefused reads a create's error. The connector makes a conversation
// with one request, which also sends its "New chat" (linkedingo NewChat),
// and a ResponseError comes only from a status LinkedIn answered: a 4xx or
// its 999 is a refusal of that request, so nothing was sent. A 3xx or 5xx,
// a timeout, a transport error and a body that didn't decode stay unsure.
// LinkedIn's own error code isn't kept: it could hold an ID.
func (LinkedIn) CreateRefused(err error) (core.Refusal, bool) {
	var re *linkedingo.ResponseError
	if !errors.As(err, &re) {
		return core.Refusal{}, false
	}
	r := core.Refusal{Status: re.StatusCode}
	switch {
	case re.StatusCode == http.StatusUnauthorized:
		r.Reason = core.RefusalSignedOut
	case re.StatusCode == http.StatusTooManyRequests:
		r.Reason = core.RefusalRateLimited
	case re.StatusCode == linkedInBlockedStatus:
		r.Reason = core.RefusalBlocked
	case re.StatusCode >= 400 && re.StatusCode < 500:
		r.Reason = core.RefusalRefused
	default:
		return core.Refusal{}, false
	}
	return r, true
}

// linkedInBlockedStatus is the status LinkedIn answers a request it blocks.
const linkedInBlockedStatus = 999

// OpeningText is what the connector sends as the account to make a
// conversation that did not exist: LinkedIn makes one only by sending into
// it, and linkedingo's NewChat sends these words.
func (LinkedIn) OpeningText() string { return "New chat" }

// Self is the account's profile ID, which the connector uses as both its
// login ID and the sender ID of its own messages.
func (LinkedIn) Self(login *bridgev2.UserLogin) networkid.UserID {
	if login == nil {
		return ""
	}
	return networkid.UserID(login.ID)
}

// Handle gives every user ID as the Network's own: LinkedIn keys people by
// profile ID, never by phone number.
func (LinkedIn) Handle(user networkid.UserID) core.Handle {
	return core.NetworkIDHandle(string(user))
}

// HistoryComplete is true for every Chat: the connector ends a Chat's
// history task only when LinkedIn answers a request for older messages with
// none, which is LinkedIn's own word that it holds nothing older.
// Session.ReachedStart also needs that task done, so this alone says
// nothing.
func (LinkedIn) HistoryComplete(context.Context, *bridgev2.UserLogin, networkid.PortalID) bool {
	return true
}

// CodeLifetime is 0: the cookies sign-in shows no codes.
func (LinkedIn) CodeLifetime(int) time.Duration { return 0 }

// Watch does nothing: LinkedIn gives no history progress.
func (LinkedIn) Watch(*bridgev2.UserLogin, func(int)) {}

// Leavable implements ChatLeaver: a group. The Session has already refused
// a one-to-one Chat, whose delete on LinkedIn removes the conversation.
func (LinkedIn) Leavable(portal *bridgev2.Portal) bool { return true }

// Leave implements ChatLeaver through the connector's membership handling,
// which removes the account from the conversation's participants.
func (LinkedIn) Leave(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) error {
	return leaveByMembership(ctx, login, portal)
}
