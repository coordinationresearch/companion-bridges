package bridge

import (
	"context"
	"time"

	linkedin "go.mau.fi/mautrix-linkedin/pkg/connector"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// LinkedIn is the Adapter for mautrix-linkedin. It signs in through the
// cookies flow only: Companion's window reads the Cookie header and two
// LinkedIn headers from the site's own page.
//
// A Chat's ID is the connector's portal ID, the conversation's URN
// ("urn:li:msg_conversation:..."), as LinkedIn gives it. A person's ID is
// the bare profile ID from their URN, and the account's own is its login ID.
//
// LinkedIn has no Chat of the account with itself, so no Chat is own. The
// one write the gate lets through is a reaction, or its removal, on a
// message the account sent itself (OwnMessageReactions).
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

// The connector reads the inbox 20 conversations a page, newest first, with
// no pause between pages, and stops at the inbox's end or after UpdateLimit
// conversations (chatsync.go syncConversations). Its example makes Chats for
// the first 10 only but still reads every page. The Owner decided on
// 2026-11-23 that a sign-in reads and lists the 200 most recent, about 10
// pages, with no added pause. When a sync ends the connector saves when it
// started and later syncs stop at conversations older than that, so an older
// conversation arrives only once it has new activity. A sync cut off before
// it ends saves nothing, and the next starts from the newest again. The
// limit holds per sync, so past 200 conversations changed while the program
// was off, the rest wait for their next activity.
const linkedinChats = 200

// OwnChats is empty: LinkedIn has no Chat of the account with itself.
func (LinkedIn) OwnChats(*bridgev2.UserLogin) []networkid.PortalID { return nil }

// IsOwnChat is false for every Chat.
func (LinkedIn) IsOwnChat(*bridgev2.UserLogin, networkid.PortalID) bool { return false }

// ReactsOnOwnMessages lets a reaction on the account's own message through.
func (LinkedIn) ReactsOnOwnMessages() bool { return true }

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
