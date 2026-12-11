// Package connector is a bridgev2 NetworkConnector for Roam's chat, on
// Roam's private client protocol (package roam). Roam has no mautrix
// connector, so this one is the program's own.
//
// It signs in through Roam's desktop flow: an anonymous socket asks for a
// login page, the account signs in there in a window, and the server hands
// the socket the account's JWT. It then lists every DM, group DM, channel
// and meeting Chat, brings in their history at a pace Roam's servers take,
// hears new messages, edits, removals and read marks through the account's
// push mailbox, and reactions and typing through live streams on the Chats
// active in the last day.
package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"go.mau.fi/util/configupgrade"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// Config is the connector's settings. The zero value is Roam's own servers
// at the default pace.
type Config struct {
	// SocketURL, WebURL and UploadURL replace Roam's own hosts, for tests.
	SocketURL string
	WebURL    string
	UploadURL string
	// HTTPClient makes every HTTP request and socket upgrade.
	HTTPClient *http.Client
	// HistoryGap is the least time between the starts of two list or
	// history calls of one account: Roam's own limits are not published,
	// so the bridge keeps to about one a second, sustained.
	HistoryGap time.Duration
	// Subscriptions is how many Chats keep a live stream open, for the
	// reactions and typing that only such a stream carries.
	Subscriptions int
	// SubscribeWindow: only a Chat with a message this recent gets a stream.
	SubscribeWindow time.Duration
	// LoginLifetime is how long a sign-in waits for the account to sign in
	// on Roam's page before it gives up.
	LoginLifetime time.Duration
	// SubmitWait is how long the cookies step's submit waits for the
	// server's tokens once the window has closed.
	SubmitWait time.Duration
	// PingInterval is the socket's ping, roam.DefaultPingInterval when zero.
	PingInterval time.Duration
	// EchoWait is how long a send waits for its echo, which carries the
	// time Roam gave the message.
	EchoWait time.Duration
	// Edits turns on editing and deleting the account's own messages. It is
	// off: no bridged Network edits or deletes through Companion yet.
	Edits bool
}

const (
	defaultHistoryGap      = time.Second
	defaultSubscriptions   = 20
	defaultSubscribeWindow = 24 * time.Hour
	defaultLoginLifetime   = 15 * time.Minute
	defaultSubmitWait      = 25 * time.Second
	defaultEchoWait        = 5 * time.Second
)

func (c *Config) setDefaults() {
	if c.SocketURL == "" {
		c.SocketURL = roam.DefaultURL
	}
	if c.WebURL == "" {
		c.WebURL = roam.DefaultWebURL
	}
	if c.UploadURL == "" {
		c.UploadURL = roam.DefaultUploadURL
	}
	if c.HTTPClient == nil {
		c.HTTPClient = &http.Client{Timeout: 5 * time.Minute}
	}
	if c.HistoryGap == 0 {
		c.HistoryGap = defaultHistoryGap
	}
	if c.Subscriptions == 0 {
		c.Subscriptions = defaultSubscriptions
	}
	if c.SubscribeWindow == 0 {
		c.SubscribeWindow = defaultSubscribeWindow
	}
	if c.LoginLifetime == 0 {
		c.LoginLifetime = defaultLoginLifetime
	}
	if c.SubmitWait == 0 {
		c.SubmitWait = defaultSubmitWait
	}
	if c.EchoWait == 0 {
		c.EchoWait = defaultEchoWait
	}
}

// RoamConnector is the NetworkConnector.
type RoamConnector struct {
	Config Config
	br     *bridgev2.Bridge
}

var (
	_ bridgev2.NetworkConnector      = (*RoamConnector)(nil)
	_ bridgev2.DirectMediableNetwork = (*RoamConnector)(nil)
)

func (rc *RoamConnector) Init(br *bridgev2.Bridge) {
	rc.Config.setDefaults()
	rc.br = br
}

func (rc *RoamConnector) Start(context.Context) error { return nil }

func (rc *RoamConnector) GetName() bridgev2.BridgeName {
	return bridgev2.BridgeName{
		DisplayName:      "Roam",
		NetworkURL:       "https://ro.am",
		NetworkID:        "roam",
		BeeperBridgeType: "roam",
		DefaultPort:      29340,
	}
}

func (rc *RoamConnector) GetDBMetaTypes() database.MetaTypes { return metaTypes() }

func (rc *RoamConnector) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{}
}

func (rc *RoamConnector) GetConfig() (string, any, configupgrade.Upgrader) {
	return "", &rc.Config, configupgrade.NoopUpgrader
}

func (rc *RoamConnector) GetBridgeInfoVersion() (int, int) { return 1, 1 }

func (rc *RoamConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	meta, ok := login.Metadata.(*UserLoginMetadata)
	if !ok {
		login.Client = &brokenClient{}
		return nil
	}
	// A login whose token Roam took back still gets its client: its
	// Connect says the Network signed it out, and opens nothing.
	c := newClient(rc, login, meta)
	if rc.Config.Edits {
		login.Client = &editingClient{c}
	} else {
		login.Client = c
	}
	return nil
}

// SetUseDirectMedia: files and pictures stay at Roam until file.get asks.
func (rc *RoamConnector) SetUseDirectMedia() {}

// Download fetches a file or picture a media ID names.
func (rc *RoamConnector) Download(ctx context.Context, mediaID networkid.MediaID, _ map[string]string) (mediaproxy.GetMediaResponse, error) {
	ref, ok := parseMediaID(mediaID)
	if !ok {
		return nil, mautrix.MNotFound.WithMessage("Unknown media")
	}
	login := rc.br.GetCachedUserLoginByID(ref.Login)
	if login == nil {
		return nil, mautrix.MNotFound.WithMessage("The sign-in is gone")
	}
	c, ok := clientOf(login)
	if !ok {
		return nil, mautrix.MNotFound.WithMessage("The sign-in is not connected")
	}
	// After Roam signs the account out nothing reaches it, a file's fetch
	// included: only what was fetched before is served.
	if !c.IsLoggedIn() {
		return nil, bridgev2.ErrNotLoggedIn
	}
	// Roam's sign-out clears the token under the client's lock.
	var target, token string
	switch ref.Kind {
	case mediaItem:
		items, err := c.api().RequestItems(ctx, []string{ref.ID})
		if err != nil {
			return nil, err
		}
		if len(items) == 0 || items[0].Data.AssetID == "" {
			return nil, mautrix.MNotFound.WithMessage("Roam has no such file")
		}
		target, token = c.fileLink(ctx, items[0].Data.AssetID, items[0].Name)
	case mediaAsset:
		target, token = c.fileLink(ctx, ref.ID, ref.Name)
	case mediaAvatar:
		target = ref.URL
		if rc.sameHost(target) {
			token = c.token()
		}
	default:
		return nil, mautrix.MNotFound.WithMessage("Unknown media")
	}
	if u, err := url.Parse(target); err != nil || (u.Scheme != "https" && !rc.sameHost(target)) {
		return nil, errors.New("roam: a file link that is not https")
	}
	resp, err := roam.Download(ctx, rc.Config.HTTPClient, target, token)
	if err != nil {
		return nil, err
	}
	if ref.Kind == mediaAsset && ref.Name == roam.CustomEmojiFile {
		return emojiResponse(resp)
	}
	return &mediaproxy.GetMediaResponseData{
		Reader: resp.Body, ContentType: resp.Header.Get("Content-Type"), ContentLength: max(resp.ContentLength, 0),
	}, nil
}

// fileLink is where an asset's file downloads from, and the token that goes
// with it. Roam's app asks for a signed link first (crpc_asset_GetFileUrl),
// which carries its own permission, so the account's token never goes with
// it; the asset's path on Roam's web host refuses a chat file's download.
// When the signed link can't be had, that path with the token is tried.
func (c *RoamClient) fileLink(ctx context.Context, assetID, name string) (string, string) {
	if signed, err := c.api().GetFileURL(ctx, assetID); err == nil {
		return signed, ""
	}
	return roam.AssetURL(c.Main.Config.WebURL, assetID, name), c.token()
}

// sameHost reports whether a link is on Roam's own web host, the only one
// the account's token goes to.
func (rc *RoamConnector) sameHost(raw string) bool {
	u, err := url.Parse(raw)
	w, werr := url.Parse(rc.Config.WebURL)
	return err == nil && werr == nil && u.Host == w.Host && u.Scheme == w.Scheme
}

// brokenClient stands in for a login whose metadata is not Roam's, which
// cannot connect.
type brokenClient struct{}

func (*brokenClient) Connect(ctx context.Context)  {}
func (*brokenClient) Disconnect()                  {}
func (*brokenClient) IsLoggedIn() bool             { return false }
func (*brokenClient) LogoutRemote(context.Context) {}
func (*brokenClient) IsThisUser(context.Context, networkid.UserID) bool {
	return false
}
func (*brokenClient) GetChatInfo(context.Context, *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	return nil, bridgev2.ErrNotLoggedIn
}
func (*brokenClient) GetUserInfo(context.Context, *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	return nil, bridgev2.ErrNotLoggedIn
}
func (*brokenClient) GetCapabilities(context.Context, *bridgev2.Portal) *event.RoomFeatures {
	return nil
}
func (*brokenClient) HandleMatrixMessage(context.Context, *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	return nil, bridgev2.ErrNotLoggedIn
}

func errorf(format string, a ...any) error { return fmt.Errorf("roam: "+format, a...) }
