package bridge

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"go.mau.fi/mautrix-whatsapp/pkg/connector"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/wadb"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// WhatsApp's connector handles mutes, so chats.mute reaches WhatsApp (Session.Mute).
var _ bridgev2.MuteHandlingNetworkAPI = (*connector.WhatsAppClient)(nil)

// WhatsApp's connector handles room tags, so chats.tag's pin reaches WhatsApp as its pin (Session.Tag).
var _ bridgev2.TagHandlingNetworkAPI = (*connector.WhatsAppClient)(nil)

// DeviceName is what the phone shows under Linked devices: "Companion (the
// Mac's name)", or plain "Companion" when the Mac has no name or a name
// over 40 characters.
func DeviceName(macName string) string {
	macName = strings.TrimSpace(macName)
	if macName == "" || utf8.RuneCountInString(macName) > 40 {
		return "Companion"
	}
	return "Companion (" + macName + ")"
}

// MacName reads the name the Owner gave this Mac in System Settings.
func MacName() string {
	if out, err := exec.Command("/usr/sbin/scutil", "--get", "ComputerName").Output(); err == nil {
		if name := strings.TrimSpace(string(out)); name != "" {
			return name
		}
	}
	host, _ := os.Hostname()
	return strings.TrimSuffix(host, ".local")
}

// WhatsApp is the Adapter for mautrix-whatsapp.
type WhatsApp struct {
	// Device is the linked device's name on the phone.
	Device string
}

func (WhatsApp) Name() string { return "whatsapp" }

func (WhatsApp) Flows() []core.Flow {
	var out []core.Flow
	for _, f := range (&connector.WhatsAppConnector{}).GetLoginFlows() {
		out = append(out, core.Flow{ID: f.ID, Name: f.Name.String(), Description: f.Description.String()})
	}
	return out
}

func (w WhatsApp) Connector() (bridgev2.NetworkConnector, error) {
	conn := &connector.WhatsAppConnector{}
	// The example config sets the connector's defaults, including a name
	// template it cannot run without.
	if err := yaml.Unmarshal([]byte(whatsAppConfig()), &conn.Config); err != nil {
		return nil, err
	}
	device := w.Device
	if device == "" {
		device = DeviceName("")
	}
	conn.Config.OSName = device
	// Ask the phone for all of its history at sign-in. All three limits
	// must be above zero or the connector sends none of them.
	conn.Config.HistorySync.RequestFullSync = true
	conn.Config.HistorySync.FullSyncConfig.DaysLimit = 3650
	conn.Config.HistorySync.FullSyncConfig.SizeLimit = 10240
	conn.Config.HistorySync.FullSyncConfig.StorageQuota = 10240
	conn.Config.HistorySync.MaxInitialConversations = -1
	// When the stored history of a Chat runs out, ask the phone for more.
	conn.Config.HistorySync.BackwardsOnDemand = true
	return conn, nil
}

// LoginAuthorized implements loginAuthorizer: the phone has linked the device.
// The connector then connects again for up to 15 seconds before its wait gives
// the account, and a wait cancelled in that time forgets the device.
func (WhatsApp) LoginAuthorized(proc bridgev2.LoginProcess) bool {
	wl, ok := proc.(*connector.WALogin)
	return ok && wl.LoginComplete.IsSet() && wl.LoginSuccess != nil
}

// WritesAnyChat is the Owner's decision of 2026-11-22: on WhatsApp the
// program may send, reply, react and mark read in any Chat the account is
// in, and start new ones (chats.create). Every other Network keeps the own
// Chat only.
func (WhatsApp) WritesAnyChat() bool { return true }

// CheckPhones implements PhoneChecker through whatsmeow's IsOnWhatsApp, one
// query for every number, which opens no Chat.
func (WhatsApp) CheckPhones(ctx context.Context, login *bridgev2.UserLogin, phones []string) ([]core.Contact, error) {
	client := waClient(login)
	if client == nil || client.Client == nil || !client.Client.IsLoggedIn() {
		return nil, errors.New("not signed in")
	}
	resp, err := client.Client.IsOnWhatsApp(ctx, phones)
	if err != nil {
		return nil, err
	}
	return contactsFrom(phones, resp), nil
}

// contactsFrom pairs each number asked with whatsmeow's answer by the query
// it echoes. A number with no answer, or one the answer says is not
// registered, is not on WhatsApp. The user ID is the connector's for the
// answer's ID, which may be a hidden one ("lid-...").
func contactsFrom(phones []string, resp []types.IsOnWhatsAppResponse) []core.Contact {
	byQuery := map[string]types.IsOnWhatsAppResponse{}
	for _, r := range resp {
		byQuery[strings.TrimPrefix(r.Query, "+")] = r
	}
	out := make([]core.Contact, 0, len(phones))
	for _, p := range phones {
		c := core.Contact{Phone: p}
		if r, ok := byQuery[strings.TrimPrefix(p, "+")]; ok && r.IsIn && !r.JID.IsEmpty() {
			c.OnNetwork, c.User = true, string(waid.MakeUserID(r.JID.ToNonAD()))
		}
		out = append(out, c)
	}
	return out
}

// WhatsApp shows a first code for 60 seconds and five more for 20 each.
func (WhatsApp) CodeLifetime(n int) time.Duration {
	if n == 0 {
		return 60 * time.Second
	}
	return 20 * time.Second
}

func waClient(login *bridgev2.UserLogin) *connector.WhatsAppClient {
	if login == nil {
		return nil
	}
	client, _ := login.Client.(*connector.WhatsAppClient)
	return client
}

func (WhatsApp) OwnChats(login *bridgev2.UserLogin) []networkid.PortalID {
	client := waClient(login)
	if client == nil {
		return nil
	}
	var out []networkid.PortalID
	// WhatsApp is moving one-to-one Chats from phone numbers to hidden
	// IDs, so the own Chat can be keyed either way.
	if lid := client.GetLID().ToNonAD(); !lid.IsEmpty() {
		out = append(out, waid.MakePortalID(lid))
	}
	if pn := client.JID.ToNonAD(); !pn.IsEmpty() {
		out = append(out, waid.MakePortalID(pn))
	}
	return out
}

func (WhatsApp) IsOwnChat(login *bridgev2.UserLogin, portal networkid.PortalID) bool {
	client := waClient(login)
	if client == nil {
		return false
	}
	jid, err := waid.ParsePortalID(portal)
	if err != nil {
		return false
	}
	return isOwnJID(jid, client.JID, client.GetLID())
}

// isOwnJID reports whether chat is the one-to-one Chat of the account with
// itself: the account's own phone-number ID or its own hidden ID, and
// nothing else. Groups, broadcasts, other people and IDs the account used
// in the past all fail.
func isOwnJID(chat, ownPN, ownLID types.JID) bool {
	if chat.User == "" || chat.Device != 0 || chat.RawAgent != 0 {
		return false
	}
	switch chat.Server {
	case types.DefaultUserServer:
		return ownPN.Server == types.DefaultUserServer && ownPN.User != "" && chat.User == ownPN.User
	case types.HiddenUserServer:
		return ownLID.Server == types.HiddenUserServer && ownLID.User != "" && chat.User == ownLID.User
	}
	return false
}

// Self is the account's phone-number ID, the one its own messages carry.
func (WhatsApp) Self(login *bridgev2.UserLogin) networkid.UserID {
	client := waClient(login)
	if client == nil {
		return ""
	}
	return waid.MakeUserID(client.JID.ToNonAD())
}

// Handle follows the connector's own rule for user IDs (waid.MakeUserID and
// waid.ParseUserID): a person on the phone-number server has the bare
// number as their ID, a hidden ID (LID) has the prefix "lid-" and a bot has
// "bot-". Only the first is a phone number. A hidden ID is digits too, so
// the prefix is the only thing that tells them apart, and an ID that is not
// plainly a number is given as the Network's ID.
func (WhatsApp) Handle(user networkid.UserID) core.Handle {
	jid := waid.ParseUserID(user)
	if jid.Server == types.DefaultUserServer && isPhoneNumber(jid.User) {
		return core.Handle{Kind: core.HandlePhone, Value: "+" + jid.User}
	}
	return core.NetworkIDHandle(string(user))
}

// isPhoneNumber reports whether s is a full international number without
// its plus sign: 7 to 15 digits that do not start with 0.
func isPhoneNumber(s string) bool {
	if len(s) < 7 || len(s) > 15 || s[0] == '0' {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// HistoryComplete reads what the phone said about the Chat in the history it
// sent at sign-in, which the connector keeps. The connector's answer to a
// request for older messages cannot be used for this: it says "no more" for
// a Chat the history never included, and when the phone still holds more
// that it will not or cannot send.
func (WhatsApp) HistoryComplete(ctx context.Context, login *bridgev2.UserLogin, portal networkid.PortalID) bool {
	client := waClient(login)
	if client == nil || client.Main == nil || client.Main.DB == nil {
		return false
	}
	jid, err := waid.ParsePortalID(portal)
	if err != nil {
		return false
	}
	conv, err := client.Main.DB.Conversation.Get(ctx, login.ID, jid)
	return err == nil && historyComplete(conv)
}

// historyComplete reports whether the phone said it holds nothing older for
// a conversation. No row means the history never included the Chat, and no
// type means the phone did not say. Type 0 means more is on the phone, and
// types 2 and 3 mean more is on the phone after an on-demand request.
func historyComplete(conv *wadb.Conversation) bool {
	return conv != nil && conv.EndOfHistoryTransferType != nil &&
		*conv.EndOfHistoryTransferType == waHistorySync.Conversation_COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY
}

func (WhatsApp) Watch(login *bridgev2.UserLogin, percent func(int)) {
	client := waClient(login)
	if client == nil || client.Client == nil {
		return
	}
	// Each connect renames the people the phone saved a name for, in the
	// background, so ones named before whatsAppTemplate take the saved name.
	var renaming atomic.Bool
	client.Client.AddEventHandler(func(evt any) {
		if _, ok := evt.(*events.Connected); ok && renaming.CompareAndSwap(false, true) {
			go func() {
				defer renaming.Store(false)
				renameSaved(login.Bridge.BackgroundCtx, login, client)
			}()
		}
	})
	// The phone sends history in pieces, and each piece's notice says how
	// far along it is.
	client.Client.AddEventHandler(func(evt any) {
		msg, ok := evt.(*events.Message)
		if !ok || msg.Message == nil {
			return
		}
		if notice := msg.Message.GetProtocolMessage().GetHistorySyncNotification(); notice != nil && notice.Progress != nil {
			percent(int(notice.GetProgress()))
		}
	})
}

// whatsAppTemplate names a person, and so a one-to-one Chat, by the name the
// account's own phone saved for them first, as Beeper's WhatsApp does. The
// example config's template leaves that name out, since a bridge shared by
// many accounts would show one account's address book to the others, and it
// ends every name with " (WA)". This program serves one account, so a
// contact who set "D" as their WhatsApp name shows as the name the User
// saved, and the WhatsApp name only for someone not in their phone.
const whatsAppTemplate = `'{{or .FullName .BusinessName .PushName .Phone .RedactedPhone "Unknown user"}}'`

// exampleWhatsAppTemplate is the example config's template line, which
// whatsAppConfig replaces.
const exampleWhatsAppTemplate = `'{{or .BusinessName .PushName .Phone .RedactedPhone "Unknown user"}} (WA)'`

// whatsAppConfig is the connector's example config with whatsAppTemplate in
// place of its own, or the example unchanged when its template is another,
// which TestWhatsAppNamesByContact catches on a connector update.
func whatsAppConfig() string {
	return strings.Replace(connector.ExampleConfig, exampleWhatsAppTemplate, whatsAppTemplate, 1)
}

// renameSaved gives each person the phone saved a name for that name, on
// their number's ghost and on their hidden ID's (LID), whose one-to-one Chat
// then takes it too. The connector sets a ghost's name once and asks again
// only every 7 days, so a person named "D" before whatsAppTemplate would
// keep it until then.
func renameSaved(ctx context.Context, login *bridgev2.UserLogin, client *connector.WhatsAppClient) {
	conn, ok := login.Bridge.Network.(*connector.WhatsAppConnector)
	if !ok || client.Client == nil {
		return
	}
	st := client.Client.Store
	contacts, err := st.Contacts.GetAllContacts(ctx)
	if err != nil {
		login.Log.Warn().Err(err).Msg("Couldn't read saved contacts to rename")
		return
	}
	lidOf := func(pn types.JID) types.JID {
		lid, err := st.LIDs.GetLIDForPN(ctx, pn)
		if err != nil {
			return types.EmptyJID
		}
		return lid
	}
	for jid, name := range savedNames(contacts, lidOf, conn.Config.FormatDisplayname) {
		ghost, err := login.Bridge.GetExistingGhostByID(ctx, waid.MakeUserID(jid))
		if err != nil || ghost == nil || ghost.Name == name {
			continue
		}
		ghost.UpdateInfo(ctx, &bridgev2.UserInfo{Name: &name})
	}
}

// savedNames is the name each number with a saved name goes by, and its
// hidden ID (LID) when lidOf knows one. A contact with no saved name is left
// out, since the connector already names them as whatsAppTemplate does.
func savedNames(contacts map[types.JID]types.ContactInfo, lidOf func(types.JID) types.JID, format func(types.JID, string, types.ContactInfo) string) map[types.JID]string {
	out := map[types.JID]string{}
	for jid, contact := range contacts {
		if contact.FullName == "" || jid.Server != types.DefaultUserServer {
			continue
		}
		name := format(jid, "+"+jid.User, contact)
		if name == "" {
			continue
		}
		out[jid] = name
		if lid := lidOf(jid); !lid.IsEmpty() {
			out[lid] = name
		}
	}
	return out
}

// Leavable implements ChatLeaver: a group, or a Channel the account follows.
func (WhatsApp) Leavable(portal *bridgev2.Portal) bool {
	jid, err := waid.ParsePortalID(portal.ID)
	return err == nil && (jid.Server == types.GroupServer || jid.Server == types.NewsletterServer)
}

// Leave implements ChatLeaver through whatsmeow: LeaveGroup for a group,
// which leaves it as the phone's Exit group does, and the connector's own
// unfollow for a Channel. The connector's membership handling would remove
// the account from a group as an admin removes a member, which is not the
// phone's leave, and its chat delete reads the stand-in's member info.
func (WhatsApp) Leave(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) error {
	client := waClient(login)
	if client == nil {
		return core.NotSent(errors.New("not signed in"))
	}
	if err := whatsAppReady(client.Client); err != nil {
		return err
	}
	jid, err := waid.ParsePortalID(portal.ID)
	if err != nil {
		return core.NotSent(err)
	}
	switch jid.Server {
	case types.GroupServer:
		return whatsAppLeaveError(client.Client.LeaveGroup(ctx, jid))
	case types.NewsletterServer:
		return whatsAppLeaveError(client.Client.UnfollowNewsletter(ctx, jid))
	}
	return core.NotSent(errors.New("not a group or a Channel"))
}

// whatsAppReady is the leave's own check that nothing can go out: no
// client, no connection or no sign-in. whatsmeow's ErrNotConnected is no
// such proof once the leave is asked, since it also comes after the query
// went out and the connection dropped, so a leave checks before it asks.
func whatsAppReady(client *whatsmeow.Client) error {
	switch {
	case client == nil:
		return core.NotSent(errors.New("not signed in"))
	case !client.IsConnected():
		return core.NotSent(whatsmeow.ErrNotConnected)
	case !client.IsLoggedIn():
		return core.NotSent(errors.New("not signed in to WhatsApp"))
	}
	return nil
}

// whatsAppLeaveError sorts whatsmeow's answer to a leave. Only a client
// that isn't there is sure: whatsmeow returns it before building the query.
// Everything else may follow a query WhatsApp took: ErrNotConnected after
// the connection dropped mid-query, an IQError for a malformed answer or
// for WhatsApp refusing a resend of a leave it already took, a timeout,
// and anything later. Those stay unsure, and the leave mark keeps the
// Chat's history.
func whatsAppLeaveError(err error) error {
	if errors.Is(err, whatsmeow.ErrClientIsNil) {
		return core.NotSent(err)
	}
	return err
}
