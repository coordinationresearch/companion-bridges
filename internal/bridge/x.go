package bridge

import (
	"context"
	"strconv"
	"strings"
	"time"

	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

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
// a message request (WritesExistingChats).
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
// is not a message request. It starts no Chat.
func (X) WritesExistingChats() bool { return true }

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
