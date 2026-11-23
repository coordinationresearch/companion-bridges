package bridge

import (
	"context"
	"time"

	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// X is the Adapter for mautrix-twitter. It signs in through the cookies flow
// only. After the cookies the connector asks for the X Chat passcode as an
// input step, which Companion asks the Owner for once and keeps nowhere.
//
// A Chat's ID is the connector's portal ID: a one-to-one Chat's two user IDs
// joined by "-" in the order X gives them, and a group's ID with a leading
// "g". Companion's chat-match.ts sorts the first and drops the "g" itself.
//
// X has no Chat of the account with itself that the program writes to, so
// no Chat is own. The one write the gate lets through is a reaction, and
// taking it back, on a message the account itself sent.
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
// and taking it back, is the one write X allows outside an own Chat.
func (X) ReactsOnOwnMessages() bool { return true }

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
