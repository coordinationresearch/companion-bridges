package bridge

import (
	"context"
	"errors"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	roam "github.com/coordinationresearch/companion-bridges/internal/roam/connector"
)

// Roam is the Adapter for the program's own Roam connector
// (internal/roam/connector), on Roam's private client protocol. Roam has
// no mautrix connector.
//
// It signs in through the roam flow only, one cookies step: Companion's
// window opens the login page Roam's server gave the connector's own
// socket, and closes once Roam's site says the sign-in worked. The step
// reads no cookie: the server hands the account's token to that socket,
// and the step's submit waits for it.
//
// The account's ID is its email in lower case. A Chat's ID is Roam's Chat
// ID, a UUID, and a person's is a Roam address ID, a UUID too, the
// account's own among them.
//
// The program brings in every DM, group DM, channel and meeting Chat
// (decision 51 of 2026-12-07), and marks channels and meeting Chats as
// channels, as Slack's (WorkspaceNetwork). Writes reach every Chat Roam
// has sent (WritesExistingChats). The own Chat is the address Chat whose
// only member is the account, once Roam has sent it.
type Roam struct {
	// Config replaces the connector's servers and pace, for tests.
	Config roam.Config
}

func (Roam) Name() string { return "roam" }

func (Roam) Flows() []core.Flow {
	return listedFlows((&roam.RoamConnector{}).GetLoginFlows(), roam.LoginFlowID)
}

func (r Roam) Connector() (bridgev2.NetworkConnector, error) {
	return &roam.RoamConnector{Config: r.Config}, nil
}

// AsksSignOut implements signOutTeller. Roam has no call that ends one
// client's token, so its own list of sessions still shows the sign-in.
func (Roam) AsksSignOut(*bridgev2.UserLogin) bool { return false }

// SignOutFailed implements signOutTeller.
func (Roam) SignOutFailed() string { return "" }

// roamThreadMessages is how many replies of a thread a run of history
// brings in with the thread's first message, as on Slack.
const roamThreadMessages = 50

// TuneBackfill implements BackfillTuner.
func (Roam) TuneBackfill(cfg *bridgeconfig.BackfillConfig) {
	cfg.Threads.MaxInitialMessages = roamThreadMessages
}

// Self is the account's own address, which its JWT names.
func (Roam) Self(login *bridgev2.UserLogin) networkid.UserID {
	if login == nil {
		return ""
	}
	meta, ok := login.Metadata.(*roam.UserLoginMetadata)
	if !ok || meta == nil {
		return ""
	}
	return roam.MakeUserID(meta.AddressID)
}

// OwnChats lists the account's Chat with itself, once Roam has sent it.
func (r Roam) OwnChats(login *bridgev2.UserLogin) []networkid.PortalID {
	self := r.Self(login)
	if self == "" || login.Bridge == nil {
		return nil
	}
	row, err := login.Bridge.DB.Portal.GetDM(context.Background(), login.ID, self)
	if err != nil || row == nil {
		return nil
	}
	return []networkid.PortalID{row.ID}
}

// IsOwnChat holds for a one-to-one portal whose other member is the account.
func (r Roam) IsOwnChat(login *bridgev2.UserLogin, portal networkid.PortalID) bool {
	self := r.Self(login)
	if self == "" || login.Bridge == nil || portal == "" {
		return false
	}
	row, err := login.Bridge.DB.Portal.GetByKey(context.Background(), roam.MakePortalKey(string(portal), login.ID))
	return err == nil && row != nil && row.RoomType == database.RoomTypeDM && row.OtherUserID == self
}

// WritesExistingChats: on Roam the program may send, reply, react and mark
// read in any Chat Roam has sent, as on Slack. It starts no Chat.
func (Roam) WritesExistingChats() bool { return true }

// KeepsSeveralReactions: Roam keeps each emoji a person adds to a message.
func (Roam) KeepsSeveralReactions() bool { return true }

// SameReaction: the connector keys a reaction by its emoji.
func (Roam) SameReaction(emoji string, r *database.Reaction) bool {
	return emoji != "" && string(r.EmojiID) == emoji
}

// TeamName implements WorkspaceNetwork, which marks channels, mentions and
// threads as on Slack. Roam names no workspace for a sign-in.
func (Roam) TeamName(context.Context, *bridgev2.UserLogin) string { return "" }

// Handle gives every address ID as the Network's own: Roam keys people by
// UUIDs, never by phone number.
func (Roam) Handle(user networkid.UserID) core.Handle {
	return core.NetworkIDHandle(string(user))
}

// HistoryComplete is true for every Chat: the connector ends a Chat's
// history task only when Roam says a page holds the Chat's first message.
func (Roam) HistoryComplete(context.Context, *bridgev2.UserLogin, networkid.PortalID) bool {
	return true
}

// CodeLifetime is 0: the sign-in shows no codes.
func (Roam) CodeLifetime(int) time.Duration { return 0 }

// Watch does nothing: Roam gives no figure for how far history has come.
func (Roam) Watch(*bridgev2.UserLogin, func(int)) {}

// ReactionPicture implements ReactionPicturer: a Roam custom emoji is kept
// under its code, ":invented:", and the connector knows which asset holds
// its picture in a Chat once a reaction there or Roam's list has named it.
// react takes the same key (KnowsCustomEmoji).
func (Roam) ReactionPicture(ctx context.Context, login *bridgev2.UserLogin, chat, key string) (name, uri string) {
	return roam.ReactionPicture(ctx, login, chat, key)
}

// OwnsCustomEmoji implements CustomEmojiReactor: a key of a custom emoji's
// name, ":invented:", as Roam keys a reaction. Roam's list of the account's
// custom emoji spans every workspace it is in, and Roam's own picker offers
// them all in every Chat, so any name is the account's own.
func (Roam) OwnsCustomEmoji(_ *bridgev2.UserLogin, key string) bool {
	return core.IsNamedEmojiKey(key)
}

// KnowsCustomEmoji implements CustomEmojiReactor: the connector knows the
// picture key names in chat, from a reaction there or from Roam's list.
// A reaction with it then goes out with that picture's code; with no
// picture known it would go out as a bare name, so it is refused.
func (r Roam) KnowsCustomEmoji(_ context.Context, login *bridgev2.UserLogin, chat, key string) (bool, error) {
	return r.OwnsCustomEmoji(login, key) && roam.KnowsCustomEmoji(login, chat, key), nil
}

// Leavable implements ChatLeaver: a plain channel, as Roam's app offers
// Leave Channel, by what Roam has sent this session. A group DM has no
// leave on Roam, and a meeting or magicast Chat is left out until it is
// known that Roam's leave takes one.
func (Roam) Leavable(portal *bridgev2.Portal) bool {
	if portal.RoomType != database.RoomTypeDefault || portal.Bridge == nil {
		return false
	}
	login := portal.Bridge.GetCachedUserLoginByID(portal.Receiver)
	if login == nil {
		return false
	}
	rc, ok := login.Client.(*roam.RoamClient)
	if !ok || rc == nil {
		return false
	}
	_, ok = rc.Channel(string(portal.ID))
	return ok
}

// Leave implements ChatLeaver through Roam's Leave Channel call
// (RoamClient.LeaveChannel), which takes only the account out. Roam's
// answer says whether the account is out; one that doesn't is unsure.
func (Roam) Leave(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) error {
	rc, ok := login.Client.(*roam.RoamClient)
	if !ok || rc == nil {
		return core.NotSent(errors.New("not signed in"))
	}
	return roamLeaveError(rc.LeaveChannel(ctx, string(portal.ID)))
}

// roamLeaveError makes a leave Roam surely didn't take a NotSent error;
// every other error stays unsure.
func roamLeaveError(err error) error {
	if err != nil && errors.Is(err, roam.ErrLeaveRefused) {
		return core.NotSent(err)
	}
	return err
}
