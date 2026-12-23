package bridge

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// X's connector handles mutes, so chats.mute reaches X (Session.Mute).
var _ bridgev2.MuteHandlingNetworkAPI = (*twitter.TwitterClient)(nil)

// X's connector handles room tags, so chats.tag's pin reaches X as its pin (Session.Tag).
var _ bridgev2.TagHandlingNetworkAPI = (*twitter.TwitterClient)(nil)

// X is the Adapter for mautrix-twitter. It signs in through the cookies flow
// only. After the cookies the connector asks for the X Chat passcode as an
// input step, which Companion asks the Owner for once and keeps nowhere.
//
// A Chat's ID is the connector's portal ID: a one-to-one Chat's two user IDs
// joined by "-" in the order X gives them, an X Chat group's ID with a
// leading "g", and an older direct-message group's bare number. Companion's
// chat-match.ts sorts the first and drops the "g" itself.
//
// X has no Chat of the account with itself that the program writes to, so
// no Chat is own. The gate lets writes into any Chat X has sent that is not
// a message request (WritesExistingChats), and into a Chat chats.create gave
// (decision 43, WritesCreatedChats, and a group by the Owner's decision of
// 2026-12-17, MakeGroup). A message request
// takes a read mark and a text send, which the program accepts first
// (SendsIntoRequests, AcceptsRequestsFirst). Every other write stays shut
// there.
type X struct{}

func (X) Name() string { return "x" }

func (X) Flows() []core.Flow {
	return listedFlows((&twitter.TwitterConnector{}).GetLoginFlows(), twitter.LoginFlowIDCookies)
}

func (X) Connector() (bridgev2.NetworkConnector, error) {
	conn := &twitter.TwitterConnector{}
	// The name template ends every person's name with " (Twitter)".
	// Companion shows the name alone.
	if err := exampleConfig(twitter.ExampleConfig, ` (Twitter)`, &conn.Config); err != nil {
		return nil, err
	}
	// The connector names itself X, not Twitter.
	conn.Config.X = true
	return conn, nil
}

// OwnChats is empty: no X Chat is the account's own.
func (X) OwnChats(*bridgev2.UserLogin) []networkid.PortalID { return nil }

// IsOwnChat is false for every Chat. The connector does know a Chat of the
// account with itself, but the Owner chose to treat none as own on X.
func (X) IsOwnChat(*bridgev2.UserLogin, networkid.PortalID) bool { return false }

// ReactsOnOwnMessages is true: a reaction on a message the account sent,
// and taking it back, passes in a Chat the existing-Chats rule shuts too.
func (X) ReactsOnOwnMessages() bool { return true }

// WritesExistingChats is the Owner's decision of 2026-12-06: on X the
// program may send, reply, react and mark read in any Chat X has sent that
// is not a message request.
func (X) WritesExistingChats() bool { return true }

// WritesCreatedChats is the Owner's decision 43, as decision 39 was for
// LinkedIn: on X the program may start a one-to-one Chat (chats.create) and
// write in a Chat it gave. His decision of 2026-12-17 adds groups.
func (X) WritesCreatedChats() bool { return true }

// ValidMember takes an X user ID, the number the connector keys people by:
// 1 to 25 ASCII digits and nothing else.
func (X) ValidMember(user networkid.UserID) bool {
	id := string(user)
	if len(id) == 0 || len(id) > 25 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < '0' || id[i] > '9' {
			return false
		}
	}
	return true
}

// OpeningText is "": the connector's start of a one-to-one Chat
// (CreateChatWithGhost, createDMWithUser) asks X whether the account may
// message the person (GetDMPermissions) and names the conversation from
// the two user IDs. It sends nothing, so nothing needs deleting, and a
// failed create sent nothing.
func (X) OpeningText() string { return "" }

// CreateRefused reads a one-to-one create's error; MakeGroup marks its own.
// The connector answers an account X
// says may not message the person with bridgev2's ErrCannotMessageUser, and
// X's rate limit with M_LIMIT_EXCEEDED. The status on those is bridgev2's
// own, not X's, so none is kept. Every other error is still a sure failure
// with no reason, since the one-to-one create sends nothing.
func (X) CreateRefused(err error) (core.Refusal, bool) {
	var re bridgev2.RespError
	if errors.As(err, &re) {
		switch re.ErrCode {
		case bridgev2.ErrCannotMessageUser.ErrCode:
			return core.Refusal{Reason: core.RefusalRefused}, true
		case mautrix.MLimitExceeded.ErrCode:
			return core.Refusal{Reason: core.RefusalRateLimited}, true
		}
	}
	if errors.Is(err, twittermeow.ErrRatelimitExceeded) {
		return core.Refusal{Reason: core.RefusalRateLimited}, true
	}
	return core.Refusal{}, false
}

// SendsIntoRequests is the Owner's decision 43 together with his of
// 2026-12-11 for LinkedIn: a text message, a reply among them, may go to a
// message request, and accepts it, as replying on x.com does. Companion
// sends one only when the Owner pressed it. Files, reactions, edits and
// removals stay shut in a request.
func (X) SendsIntoRequests() bool { return true }

// AcceptsRequestsFirst says the connector accepts a request by a separate
// call (HandleMatrixAcceptMessageRequest: AcceptMessageRequest for an X
// Chat conversation, AcceptConversation for an older one), and its
// capabilities say AcceptWithButton only. The program makes that call
// before the text and sends the text only once it went through
// (Session.acceptRequest).
func (X) AcceptsRequestsFirst() bool { return true }

// Self is the account's X user ID, which the connector uses as the login's ID
// and as the sender of the account's own messages.
func (X) Self(login *bridgev2.UserLogin) networkid.UserID {
	if login == nil {
		return ""
	}
	return twitter.MakeUserID(twitter.ParseUserLoginID(login.ID))
}

// Handle gives every user ID as the Network's own: X keys people by a
// number that is not a phone number.
func (X) Handle(user networkid.UserID) core.Handle {
	return core.NetworkIDHandle(string(user))
}

// HistoryComplete is false. The connector answers "no more" also when a page
// held nothing it could read or X sent the same page again, so that answer
// does not say X holds nothing older.
func (X) HistoryComplete(context.Context, *bridgev2.UserLogin, networkid.PortalID) bool {
	return false
}

// CodeLifetime is 0: X's sign-in shows no codes.
func (X) CodeLifetime(int) time.Duration { return 0 }

// Watch does nothing: X gives no figure for how far history has come in.
func (X) Watch(*bridgev2.UserLogin, func(int)) {}

// Leavable implements ChatLeaver by xLeavable.
func (X) Leavable(portal *bridgev2.Portal) bool { return xLeavable(portal) }

// LeavesOneToOne implements OneToOneLeaver by xLeavable's rule.
func (X) LeavesOneToOne() bool {
	return xLeavable(&bridgev2.Portal{Portal: &database.Portal{RoomType: database.RoomTypeDM}})
}

// xLeavable is X's whole rule for which Chats the account may leave: a
// group of X's older direct messages, and a one-to-one Chat, whose leave
// deletes the conversation for the account alone (the Owner's decision of
// 2026-12-10). The Session refuses a message request before this rule.
//
// An X Chat group, the encrypted kind whose ID is "g" and digits, can't be
// left: the connector's only call for it (DeleteXChatConversation) takes
// the group out of the account's inbox and leaves the account a member,
// so others' messages keep coming (the User's first live leave, 2026-12-11).
// Leaving one needs a membership change the connector doesn't send.
func xLeavable(portal *bridgev2.Portal) bool {
	if xChatGroup(portal.ID) {
		return false
	}
	switch portal.RoomType {
	case database.RoomTypeDM, database.RoomTypeGroupDM, database.RoomTypeDefault:
		return true
	}
	return false
}

// xChatGroup reports whether id is an X Chat group's: "g" and digits, the
// connector's own rule (restGroupPortalAliasKey).
func xChatGroup(id networkid.PortalID) bool {
	rest, ok := strings.CutPrefix(string(id), "g")
	if !ok || rest == "" {
		return false
	}
	_, err := strconv.ParseUint(rest, 10, 64)
	return err == nil
}

// Leave implements ChatLeaver through the connector's chat delete for the
// account alone, which is how X leaves a group of its older direct
// messages (the REST delete) and deletes a one-to-one conversation for the
// account. X may then report the Chat deleted; its
// history stays (DeleteRoom). Someone writing in the one-to-one Chat again
// brings it back (the stand-in's insert).
func (X) Leave(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) error {
	return leaveByDeleteChat(ctx, login, portal)
}
