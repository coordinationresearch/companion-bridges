package bridge

import (
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/rs/zerolog"
	slackgo "github.com/slack-go/slack"
	slack "go.mau.fi/mautrix-slack/pkg/connector"
	slackemoji "go.mau.fi/mautrix-slack/pkg/emoji"
	"go.mau.fi/mautrix-slack/pkg/slackid"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// Slack's connector handles room tags, so chats.tag's pin reaches Slack as
// its star (Session.Tag).
var _ bridgev2.TagHandlingNetworkAPI = (*slack.SlackClient)(nil)

// Slack is the Adapter for mautrix-slack. It signs in through the token
// flow only, which is a cookies step: Companion's window opens
// slack.com/signin and reads the xoxc- token from the page's local storage
// and the d cookie (xoxd-). One sign-in is one workspace, so several
// workspaces are several accounts.
//
// The account's ID is the connector's login ID, "<TEAM>-<USER>" in Slack's
// own upper case, such as T0INVENTED-U0INVENTED. A Chat's ID is the
// connector's portal ID, "<TEAM>-<CHANNEL>" in upper case, such as
// T0INVENTED-C0INVENTED for a channel and T0INVENTED-D0INVENTED for a DM. A
// person's ID is "<team>-<user>" in lower case, the account's own among
// them, which is the sender of its own messages.
//
// The program brings in every DM, group DM and channel the account is in
// (decision 44 of 2026-11-26): the connector's full sync with dm_only off.
// The own Chat is the DM with yourself, once Slack has sent it (OwnChats).
// Writes reach every Chat Slack has sent (WritesExistingChats).
type Slack struct{}

func (Slack) Name() string { return "slack" }

func (Slack) Flows() []core.Flow {
	return listedFlows((&slack.SlackConnector{}).GetLoginFlows(), slack.LoginFlowIDAuthToken)
}

func (Slack) Connector() (bridgev2.NetworkConnector, error) {
	conn := &slack.SlackConnector{}
	if err := exampleConfig(slack.ExampleConfig, "", &conn.Config); err != nil {
		return nil, err
	}
	// Every DM, group DM and channel, by decision 44.
	conn.Config.DMOnly = false
	conn.Config.Backfill.ConversationCount = slackConversations
	conn.Config.MuteChannelsByDefault = false
	return slackConnector{conn}, nil
}

// slackConnector is the connector with each account's Slack client swapped
// for one of the program's own (slackClient): the same token, cookie, log
// and retries, through an HTTP client that paces history calls for that
// account alone and with slackgo's debug off. bridgev2 loads every account
// through LoadUserLogin, a new sign-in's among them, before it connects.
type slackConnector struct{ *slack.SlackConnector }

func (c slackConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	if err := c.SlackConnector.LoadUserLogin(ctx, login); err != nil {
		return err
	}
	sc, ok := login.Client.(*slack.SlackClient)
	meta, metaOK := login.Metadata.(*slackid.UserLoginMetadata)
	if !ok || !metaOK || sc.Client == nil || !sc.IsRealUser {
		// No token, or a bot token, which the token flow never makes.
		return nil
	}
	sc.Client = slackClient(login.Log, meta.Token, meta.CookieToken)
	sc.RTM = sc.Client.NewRTM()
	return nil
}

// LogLevel implements LogLeveler: the connector turns slackgo's debug on
// when its log is at trace level, and that debug writes every response from
// Slack whole, Set-Cookie headers among them. Slack's debug log stops at
// debug level, so a sign-in's first client keeps it off too.
func (Slack) LogLevel() zerolog.Level { return zerolog.DebugLevel }

// AsksSignOut implements signOutTeller. The connector asks Slack to end a
// person's session and skips a bot's token.
func (Slack) AsksSignOut(login *bridgev2.UserLogin) bool {
	sc, ok := login.Client.(*slack.SlackClient)
	return ok && sc.Client != nil && sc.IsRealUser
}

// SignOutFailed implements signOutTeller, with mautrix-slack's own words
// (SlackClient.LogoutRemote). TestSlackSignOutSaysWhenSlackWasNotTold fails
// when a new version changes them.
func (Slack) SignOutFailed() string { return "Failed to send sign out request to Slack" }

// slackConversations is how many conversations a sync lists: all of them.
// The example's -1 takes the workspace's boot answer as the list, which
// holds only the DMs open in Slack's sidebar. A positive count lists every
// channel, private channel, group DM and DM the account is in instead, by
// users.conversations, 200 a page until Slack's cursor ends (at most 1000
// pages). Archived channels the account was in are among them.
const slackConversations = 1 << 30

// slackThreadMessages is how many replies of a thread a run of history
// brings in with the thread's first message. bridgev2 brings in none by
// default, and Slack keeps most of a channel's talk in threads. Each thread
// is one more call to Slack, paced as the history calls are (slackPacer).
const slackThreadMessages = 50

// TuneBackfill implements BackfillTuner: a run of history also brings in
// each thread's replies.
func (Slack) TuneBackfill(cfg *bridgeconfig.BackfillConfig) {
	cfg.Threads.MaxInitialMessages = slackThreadMessages
}

// self is the account's own user ID: the login ID in lower case.
func slackSelf(login *bridgev2.UserLogin) networkid.UserID {
	if login == nil {
		return ""
	}
	return slackid.UserLoginIDToUserID(login.ID)
}

// OwnChats lists the account's DM with itself, once the Network has sent it.
// The connector makes a DM's portal only when Slack has a message in it, so
// a workspace where the account never wrote to itself has none yet.
func (Slack) OwnChats(login *bridgev2.UserLogin) []networkid.PortalID {
	self := slackSelf(login)
	if self == "" || login.Bridge == nil {
		return nil
	}
	row, err := login.Bridge.DB.Portal.GetDM(context.Background(), login.ID, self)
	if err != nil || row == nil {
		return nil
	}
	return []networkid.PortalID{row.ID}
}

// IsOwnChat holds for the account's DM with itself, as the Network sent it:
// a one-to-one portal of this account whose other member is the account.
func (Slack) IsOwnChat(login *bridgev2.UserLogin, portal networkid.PortalID) bool {
	self := slackSelf(login)
	if self == "" || login.Bridge == nil || portal == "" {
		return false
	}
	row, err := login.Bridge.DB.Portal.GetByKey(context.Background(), networkid.PortalKey{ID: portal, Receiver: login.ID})
	return err == nil && row != nil && row.RoomType == database.RoomTypeDM && row.OtherUserID == self
}

// WritesExistingChats is the Owner's decision of 2026-11-30: on Slack the
// program may send, reply, react and mark read in any Chat Slack has sent,
// DMs, group DMs and channels alike, as on Instagram. It starts no
// one-to-one Chat, and makes group DMs (GroupRule).
func (Slack) WritesExistingChats() bool { return true }

// GroupRule implements GroupMaker (the Owner's decision of 2026-12-17): a
// group DM, which has no name and takes eight people besides the account.
// Slack opens the one that exists when the same people share one, and tells
// nobody until a message goes in.
func (Slack) GroupRule() core.GroupRule {
	return core.GroupRule{Name: core.GroupNameNone, Least: 2, Most: 8}
}

// GroupType implements GroupMaker: the connector's other types are channels.
func (Slack) GroupType() string { return "group" }

// ValidMember takes a user ID as the connector writes one: "<team>-<user>"
// in lower case.
func (Slack) ValidMember(user networkid.UserID) bool {
	team, id, ok := strings.Cut(string(user), "-")
	if !ok || !strings.HasPrefix(team, "t") && !strings.HasPrefix(team, "e") || !strings.HasPrefix(id, "u") && !strings.HasPrefix(id, "w") {
		return false
	}
	for _, r := range team + id {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}

// MemberOf implements LoginMember: the connector takes only its own
// workspace's people.
func (Slack) MemberOf(login *bridgev2.UserLogin, user networkid.UserID) bool {
	if login == nil {
		return false
	}
	team, _ := slackid.ParseUserLoginID(login.ID)
	theirs, _ := slackid.ParseUserID(user)
	return team != "" && team == theirs
}

// slackUnsureErrors are the answers Slack gives when it failed partway, so
// the group DM may be open.
var slackUnsureErrors = map[string]bool{
	"internal_error": true, "fatal_error": true, "service_unavailable": true, "request_timeout": true,
}

// CreateRefused reads a group DM's error: Slack's own answer is a refusal,
// but one it gives when it failed partway. A timeout or a dropped connection
// stays unsure, and so does an error the connector did not wrap in a
// RespError, which comes from reading the group DM once it is open.
func (Slack) CreateRefused(err error) (core.Refusal, bool) {
	var re bridgev2.RespError
	if !errors.As(err, &re) {
		return core.Refusal{}, false
	}
	var limited *slackgo.RateLimitedError
	if errors.As(err, &limited) {
		return core.Refusal{Reason: core.RefusalRateLimited, Status: http.StatusTooManyRequests}, true
	}
	var answered slackgo.SlackErrorResponse
	if !errors.As(err, &answered) || slackUnsureErrors[answered.Err] {
		return core.Refusal{}, false
	}
	switch answered.Err {
	case "ratelimited", "rate_limited":
		return core.Refusal{Reason: core.RefusalRateLimited}, true
	case "invalid_auth", "not_authed", "token_revoked", "token_expired", "account_inactive":
		return core.Refusal{Reason: core.RefusalSignedOut}, true
	}
	return core.Refusal{Reason: core.RefusalRefused}, true
}

// KeepsSeveralReactions implements core.SeveralReactions: Slack keeps every
// reaction the account adds to a message, and its connector sets no limit
// for bridgev2 to enforce.
func (Slack) KeepsSeveralReactions() bool { return true }

// OwnsCustomEmoji implements CustomEmojiReactor: the key is a custom
// emoji's of login's own workspace, by the team it holds.
func (Slack) OwnsCustomEmoji(login *bridgev2.UserLogin, key string) bool {
	emoji := slackCustomEmoji(key)
	if emoji == nil || login == nil {
		return false
	}
	team, _ := slackid.ParseUserLoginID(login.ID)
	return team != "" && strings.EqualFold(team, emoji.TeamID)
}

// SameReaction implements reactionMatcher: bridgev2 keeps a Slack
// reaction under Slack's shortcode for the emoji, such as "+1" for 👍, and
// a custom emoji's under its name, which its key holds. One the account
// added through the bridge has no picture URI beside the name.
func (Slack) SameReaction(emoji string, r *database.Reaction) bool {
	if custom := slackCustomEmoji(emoji); custom != nil {
		// A reaction kept with its own key must be of the same workspace;
		// one the account added through the bridge has only the name.
		if kept := slackCustomEmoji(r.Emoji); kept != nil {
			return strings.EqualFold(kept.TeamID, custom.TeamID) && kept.EmojiID == custom.EmojiID
		}
		// Slack lets no custom emoji take a standard emoji's name, so a key
		// naming one matches no reaction kept by name alone.
		return r.Emoji == "" && string(r.EmojiID) == custom.EmojiID && slackemoji.GetUnicode(custom.EmojiID) == ""
	}
	code := slackemoji.GetShortcode(emoji)
	return code != "" && string(r.EmojiID) == code
}

// Emoji implements ShortcodeNetwork with Slack's own list of shortcodes.
// The connector turns them into emoji in most of a message, but leaves them
// in a header block, which bots post.
func (Slack) Emoji(shortcode string) string { return slackemoji.GetUnicode(shortcode) }

// ConfirmChat implements ChatConfirmer through the connector's own chat
// info, which asks Slack (conversations.info) with this sign-in's token.
//
// The connector reads only the channel out of a portal ID and posts to that
// channel under any team, so the key's team must be this sign-in's own
// workspace. Whether the account is in a channel comes from Slack's answer
// now (freshConversation): the connector keeps its answers for an hour and
// does not drop one when the account leaves. Slack has no message requests,
// and the connector keys a DM or group DM with the account and a channel
// with no one, so a stored key that differs is refused, as is the
// workspace's space.
func (Slack) ConfirmChat(ctx context.Context, login *bridgev2.UserLogin, key networkid.PortalKey) (*bridgev2.ChatInfo, error) {
	if login == nil || login.Client == nil || login.Bridge == nil {
		return nil, errors.New("not signed in")
	}
	team, channel := slackid.ParsePortalID(key.ID)
	ownTeam, _ := slackid.ParseUserLoginID(login.ID)
	if team == "" || channel == "" || team != ownTeam {
		return nil, errors.New("the Chat is not in this sign-in's workspace")
	}
	fresh, err := freshConversation(ctx, login, channel)
	if err != nil {
		return nil, err
	}
	if fresh == nil || (fresh.IsChannel && !fresh.IsMember) {
		return nil, errors.New("the account is not in this channel")
	}
	bare := &bridgev2.Portal{Portal: &database.Portal{BridgeID: login.Bridge.ID, PortalKey: key}, Bridge: login.Bridge}
	info, err := login.Client.GetChatInfo(ctx, bare)
	if err != nil {
		return nil, err
	}
	if info == nil || info.Type == nil || *info.Type == database.RoomTypeSpace {
		return nil, errors.New("Slack gave no Chat")
	}
	private := *info.Type == database.RoomTypeDM || *info.Type == database.RoomTypeGroupDM
	if (private && key.Receiver != login.ID) || (!private && key.Receiver != "") {
		return nil, errors.New("Slack keys this Chat otherwise")
	}
	return info, nil
}

// conversationAsker is a Slack client that asks Slack about one
// conversation itself. The tests' stand-in for Slack is one.
type conversationAsker interface {
	AskConversation(ctx context.Context, channelID string) (*slackgo.Channel, error)
}

// freshConversation is Slack's answer about one conversation now
// (conversations.info), past the connector's copy of it.
func freshConversation(ctx context.Context, login *bridgev2.UserLogin, channelID string) (*slackgo.Channel, error) {
	switch c := login.Client.(type) {
	case *slack.SlackClient:
		if c.Client == nil {
			return nil, bridgev2.ErrNotLoggedIn
		}
		return c.Client.GetConversationInfoContext(ctx, &slackgo.GetConversationInfoInput{ChannelID: channelID})
	case conversationAsker:
		return c.AskConversation(ctx, channelID)
	}
	return nil, errors.New("this sign-in cannot ask Slack about a Chat")
}

// Self is the account's own user ID, which its messages carry as sender.
func (Slack) Self(login *bridgev2.UserLogin) networkid.UserID { return slackSelf(login) }

// Handle gives every user ID as the Network's own: Slack keys people by its
// own IDs, never by phone number.
func (Slack) Handle(user networkid.UserID) core.Handle {
	return core.NetworkIDHandle(string(user))
}

// HistoryComplete is true for every Chat: the connector ends a Chat's history
// task only when Slack's own has_more says nothing older is left, or the
// channel is gone. Session.ReachedStart also needs that task done.
func (Slack) HistoryComplete(context.Context, *bridgev2.UserLogin, networkid.PortalID) bool {
	return true
}

// CodeLifetime is 0: the cookies sign-in shows no codes.
func (Slack) CodeLifetime(int) time.Duration { return 0 }

// Watch does nothing: Slack gives no figure for how far history has come.
func (Slack) Watch(*bridgev2.UserLogin, func(int)) {}

// TeamName implements WorkspaceNetwork: the name of the workspace's own
// portal, which the connector keeps as the workspace's space and names by
// its team_name_template, the bare name.
func (Slack) TeamName(ctx context.Context, login *bridgev2.UserLogin) string {
	if login == nil || login.Bridge == nil {
		return ""
	}
	team, _ := slackid.ParseUserLoginID(login.ID)
	if team == "" {
		return ""
	}
	row, err := login.Bridge.DB.Portal.GetByKey(ctx, networkid.PortalKey{ID: slackid.MakeTeamPortalID(team)})
	if err != nil || row == nil {
		return ""
	}
	return row.Name
}

// Leavable implements ChatLeaver: a channel, public or private. Slack lets
// no one leave a group DM.
func (Slack) Leavable(portal *bridgev2.Portal) bool {
	return portal.RoomType == database.RoomTypeDefault
}

// Leave implements ChatLeaver through the connector's membership handling,
// which leaves the channel (conversations.leave). Slack refuses a leave of
// the workspace's default channel.
func (Slack) Leave(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) error {
	return leaveByMembership(ctx, login, portal)
}

// slackEmojiHost is where Slack serves a workspace's custom emoji, which
// need no token.
const slackEmojiHost = "emoji.slack-edge.com"

// ReactionPicture implements ReactionPicturer. The connector keeps a
// reaction with a workspace's custom emoji under its picture's content URI,
// whose media ID holds the emoji's name and where its picture is, so the
// key alone answers, signed in or not. Any other key, a file's URI among
// them, is no custom emoji.
func (Slack) ReactionPicture(_ context.Context, _ *bridgev2.UserLogin, _, key string) (name, uri string) {
	emoji := slackCustomEmoji(key)
	if emoji == nil {
		return "", ""
	}
	return emoji.EmojiID, key
}

// slackCustomEmoji reads a workspace's custom emoji out of its key, the
// picture's content URI, or gives nil when the key is no custom emoji.
func slackCustomEmoji(key string) *slackid.DirectMediaEmoji {
	rest, ok := strings.CutPrefix(key, "mxc://"+serverName+"/")
	if !ok || rest == "" {
		return nil
	}
	raw, err := hex.DecodeString(rest)
	if err != nil {
		return nil
	}
	parsed, err := slackid.ParseMediaID(networkid.MediaID(raw))
	if err != nil {
		return nil
	}
	emoji, ok := parsed.(*slackid.DirectMediaEmoji)
	if !ok || emoji.EmojiID == "" || emoji.TeamID == "" || emoji.FileName == "" {
		return nil
	}
	return emoji
}

// slackEmojiKnown asks the connector's own record of the workspace's
// custom emoji, its emoji table in bridge.db, whether it holds a picture
// under key for team. The connector's reaction handler maps a key it holds
// back to the emoji's shortcode (PreHandleMatrixReaction, by image_mxc)
// and refuses any other. The team is the sign-in's own, since the
// connector's lookup reads every team's emoji.
const slackEmojiKnown = `SELECT COUNT(*) FROM emoji WHERE team_id=$1 AND image_mxc=$2`

// KnowsCustomEmoji implements CustomEmojiReactor: key is one of this
// workspace's custom emoji, by what the key holds and by the connector's
// record of the workspace's emoji. A key of another workspace, or of an
// emoji the connector never saw or has since dropped, is not. A lookup
// that fails gives its error. The key holds its workspace, so every Chat
// of the sign-in answers alike.
func (s Slack) KnowsCustomEmoji(ctx context.Context, login *bridgev2.UserLogin, _, key string) (bool, error) {
	if !s.OwnsCustomEmoji(login, key) {
		return false, nil
	}
	if login.Bridge == nil || login.Bridge.DB == nil {
		return false, errors.New("no bridge database")
	}
	emoji := slackCustomEmoji(key)
	var n int
	if err := login.Bridge.DB.QueryRow(ctx, slackEmojiKnown, emoji.TeamID, key).Scan(&n); err != nil {
		return false, err
	}
	return n > 0, nil
}

// FetchesLink implements LinkFetcher: only a workspace's custom emoji, from
// Slack's emoji host. A file's link stays refused even on that host.
func (Slack) FetchesLink(media networkid.MediaID, u *url.URL) bool {
	parsed, err := slackid.ParseMediaID(media)
	if err != nil {
		return false
	}
	if _, ok := parsed.(*slackid.DirectMediaEmoji); !ok {
		return false
	}
	return u.Scheme == "https" && u.Host == slackEmojiHost
}
