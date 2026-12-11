package connector

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// Bridge state error codes. The program reads them whole and passes none
// on: protocol updated and blocked stop the account (stopped_by_network),
// throttled reads as a temporary ban, and refused as signed out.
const (
	ErrCodeProtocolUpdated status.BridgeStateErrorCode = "roam-protocol-updated"
	ErrCodeBlocked         status.BridgeStateErrorCode = "roam-blocked"
	ErrCodeThrottled       status.BridgeStateErrorCode = "roam-throttled"
	ErrCodeRefused         status.BridgeStateErrorCode = "roam-refused"
	ErrCodeDisconnected    status.BridgeStateErrorCode = "roam-disconnected"
)

// RoamClient is one signed-in account's NetworkAPI.
type RoamClient struct {
	Main  *RoamConnector
	login *bridgev2.UserLogin
	meta  *UserLoginMetadata

	rc     *roam.Client
	cancel context.CancelFunc
	done   chan struct{}
	queue  *workQueue
	pace   *pacer

	mu        sync.Mutex
	self      map[string]bool
	senders   []roam.Address
	chats     map[string]roam.Chat
	addresses map[string]roam.Address
	statuses  map[string]roam.ChatStatus
	threads   map[string]bool // chatID|ts with a thread under it
	byTS      map[string]networkid.MessageID
	tsOf      map[networkid.MessageID]int64
	echoes    map[string]chan int64
	items     map[string]roam.Item
	subs      map[string]*subscription
	connCtx   context.Context
	connStop  context.CancelFunc
	synced    bool
	// refused is set while Roam took the last socket but not the token
	// (Connected): the token is kept, and nothing is fetched with it.
	refused bool
	// emojiAsked is when Roam's list of custom emoji was last asked for.
	emojiAsked time.Time
	// mailbox is the pushes received, which a read asks after; handled
	// is those whose work has run, which is saved.
	mailbox *mailbox
	handled *mailbox

	// replay holds back the mailbox's live pushes until this socket's
	// mailbox read is done (caughtUp), so they apply after the older
	// pushes the read brings and in sequence with them.
	replay   sync.Mutex
	caughtUp bool
	held     []heldPush
}

// heldPush is a live mailbox push that came before the socket's mailbox
// read was done.
type heldPush struct {
	mailboxID string
	seq       int64
	payload   json.RawMessage
}

var (
	_ bridgev2.NetworkAPI                    = (*RoamClient)(nil)
	_ bridgev2.BackfillingNetworkAPI         = (*RoamClient)(nil)
	_ bridgev2.ReactionHandlingNetworkAPI    = (*RoamClient)(nil)
	_ bridgev2.ReadReceiptHandlingNetworkAPI = (*RoamClient)(nil)
	_ bridgev2.TypingHandlingNetworkAPI      = (*RoamClient)(nil)
	_ roam.Handler                           = (*RoamClient)(nil)
)

func newClient(rc *RoamConnector, login *bridgev2.UserLogin, meta *UserLoginMetadata) *RoamClient {
	c := &RoamClient{
		Main: rc, login: login, meta: meta,
		pace:  newPacer(rc.Config.HistoryGap),
		queue: newWorkQueue(),
		self:  map[string]bool{}, chats: map[string]roam.Chat{}, addresses: map[string]roam.Address{},
		statuses: map[string]roam.ChatStatus{}, threads: map[string]bool{},
		byTS: map[string]networkid.MessageID{}, tsOf: map[networkid.MessageID]int64{},
		echoes: map[string]chan int64{}, items: map[string]roam.Item{}, subs: map[string]*subscription{},
	}
	if meta.AddressID != "" {
		c.self[meta.AddressID] = true
	}
	c.mailbox = &mailbox{id: meta.MailboxID, highest: meta.Sequence}
	c.handled = &mailbox{id: meta.MailboxID, highest: meta.Sequence}
	return c
}

// clientOf is a login's RoamClient, through the editing wrapper too.
func clientOf(login *bridgev2.UserLogin) (*RoamClient, bool) {
	switch c := login.Client.(type) {
	case *RoamClient:
		return c, true
	case *editingClient:
		return c.RoamClient, true
	}
	return nil, false
}

// api is the open client's calls, or calls that fail when there is none.
// Disconnect clears the client, so it is read under the lock.
func (c *RoamClient) api() roam.API {
	c.mu.Lock()
	rc := c.rc
	c.mu.Unlock()
	if rc == nil {
		return roam.API{RPC: noRPC{}}
	}
	return rc.API
}

type noRPC struct{}

func (noRPC) Call(context.Context, roam.Request, any) error { return roam.ErrNotConnected }
func (noRPC) Notify(context.Context, roam.Request) error    { return roam.ErrNotConnected }
func (noRPC) Stream(context.Context, roam.Request) (*roam.Stream, error) {
	return nil, roam.ErrNotConnected
}

func (c *RoamClient) Connect(ctx context.Context) {
	c.mu.Lock()
	if c.rc != nil {
		c.mu.Unlock()
		return
	}
	if c.meta.Token == "" {
		// Roam signed the account out: a socket now would be anonymous.
		c.mu.Unlock()
		c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateBadCredentials, Error: ErrCodeRefused})
		return
	}
	cfg := c.Main.Config
	opts := roam.Options{
		URL: cfg.SocketURL, Token: c.meta.Token, ClientGUID: c.meta.ClientGUID,
		ClientDataJWT: c.meta.ClientDataJWT, SessionJWT: c.meta.SessionJWT, StartTime: time.Now(),
		HTTPClient: cfg.HTTPClient, PingInterval: cfg.PingInterval, Log: c.login.Log,
	}
	if opts.ClientGUID == "" {
		opts.ClientGUID = newUUID()
		c.meta.ClientGUID = opts.ClientGUID
	}
	rc := roam.NewClient(opts, c)
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	c.rc, c.cancel, c.done = rc, cancel, done
	c.mu.Unlock()
	go c.queue.run(runCtx)
	c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnecting})
	// The goroutine keeps its own client and channel: a Disconnect can
	// clear the fields before it runs.
	go func() {
		defer close(done)
		if err := rc.Run(runCtx); err != nil {
			c.fatal(err)
		}
	}()
}

// fatal reports a refusal after which the socket stays closed.
func (c *RoamClient) fatal(err error) {
	switch {
	case errors.Is(err, roam.ErrProtocolUpdated):
		c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateUnknownError, Error: ErrCodeProtocolUpdated, BlockAutoReconnect: true})
	case errors.Is(err, roam.ErrBlocked):
		c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateUnknownError, Error: ErrCodeBlocked, BlockAutoReconnect: true})
	case errors.Is(err, roam.ErrThrottledClosed):
		c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateBadCredentials, Error: ErrCodeThrottled})
	default:
		c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateBadCredentials, Error: ErrCodeRefused})
	}
}

func (c *RoamClient) Disconnect() {
	c.mu.Lock()
	cancel, done := c.cancel, c.done
	c.rc, c.cancel = nil, nil
	c.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
}

// Connected runs once per socket: it learns the account's addresses,
// reads the push mailbox, and lists the Chats in the background.
func (c *RoamClient) Connected(ctx context.Context, data *roam.ConnectData) {
	if len(data.AddressIDs) == 0 {
		// The server took the socket but not the token: Roam signed the
		// client out. A guess from the protocol's shape; see the README.
		c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateBadCredentials, Error: ErrCodeRefused})
		c.mu.Lock()
		c.refused = true
		cancel := c.cancel
		c.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return
	}
	connCtx, stop := context.WithCancel(ctx)
	c.mu.Lock()
	for _, a := range data.AddressIDs {
		c.self[a] = true
	}
	if c.connStop != nil {
		c.connStop()
	}
	c.connCtx, c.connStop = connCtx, stop
	c.refused = false
	// The last socket's streams ended with it.
	c.subs = map[string]*subscription{}
	first := !c.synced
	c.mu.Unlock()
	c.saveJWTs()
	api := c.api()
	if senders, err := api.GetChatSenderAddresses(connCtx); err == nil {
		c.mu.Lock()
		c.senders = senders
		for _, a := range senders {
			c.self[a.AddressID] = true
			c.addresses[a.AddressID] = a
		}
		c.mu.Unlock()
		c.updateProfile(connCtx)
	}
	fresh := c.readMailbox(connCtx)
	// Roam may have signed the account out while this read: that state
	// stays.
	c.mu.Lock()
	out := c.meta.Token == "" || connCtx.Err() != nil
	if !out {
		c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
	}
	c.mu.Unlock()
	if out {
		return
	}
	go c.loadEmoji(connCtx)
	go func() {
		c.syncChats(connCtx, first || fresh)
		c.resubscribe(connCtx)
	}()
}

func (c *RoamClient) Disconnected(err error) {
	c.mu.Lock()
	if c.connStop != nil {
		c.connStop()
		c.connStop = nil
	}
	c.mu.Unlock()
	// The next socket reads the mailbox again, which brings back what was
	// held: none of it was counted as received.
	c.replay.Lock()
	c.caughtUp, c.held = false, nil
	c.replay.Unlock()
	if roam.Fatal(err) {
		return
	}
	c.login.BridgeState.Send(status.BridgeState{StateEvent: status.StateTransientDisconnect, Error: ErrCodeDisconnected})
}

func (c *RoamClient) saveJWTs() {
	c.mu.Lock()
	rc := c.rc
	c.mu.Unlock()
	if rc == nil {
		return
	}
	opts := rc.Options()
	if opts.ClientDataJWT == c.meta.ClientDataJWT && opts.SessionJWT == c.meta.SessionJWT {
		return
	}
	c.meta.ClientDataJWT, c.meta.SessionJWT = opts.ClientDataJWT, opts.SessionJWT
	c.login.Save(context.Background())
}

// updateProfile puts the account's own name and picture on the login.
func (c *RoamClient) updateProfile(ctx context.Context) {
	own, ok := c.ownAddress("")
	if !ok {
		return
	}
	p := profileOf(c.meta.Email)
	p.Name = own.DisplayName
	if own.DisplayImageURL != "" {
		p.Avatar, _ = c.Main.br.Matrix.GenerateContentURI(ctx, c.avatarMedia(own.DisplayImageURL))
	}
	if p != c.login.RemoteProfile {
		c.login.RemoteProfile = p
		c.login.Save(ctx)
	}
}

func profileOf(email string) status.RemoteProfile {
	return status.RemoteProfile{Email: email}
}

func (c *RoamClient) avatarMedia(u string) networkid.MediaID {
	return mediaRef{Kind: mediaAvatar, Login: c.login.ID, URL: u}.MediaID()
}

// ownAddress is the account's own address in a Chat: the first sender
// address the Chat names as the client's, as Roam's app picks it, or the
// account's first sender address.
func (c *RoamClient) ownAddress(chatID string) (roam.Address, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if chat, ok := c.chats[chatID]; ok {
		for _, s := range c.senders {
			for _, id := range chat.ClientAddressIDs {
				if id == s.AddressID {
					return s, true
				}
			}
		}
	}
	for _, s := range c.senders {
		if s.TargetType == "" || s.TargetType == "email" {
			return s, true
		}
	}
	if c.meta.AddressID != "" {
		return roam.Address{AddressID: c.meta.AddressID, TargetType: "email", Email: c.meta.Email}, true
	}
	return roam.Address{}, false
}

func (c *RoamClient) IsLoggedIn() bool { return c.token() != "" }

// signedOut holds while the login's state is signed out by Roam: its
// token is gone, or Roam took the last socket without it.
func (c *RoamClient) signedOut() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.meta.Token == "" || c.refused
}

// token is the account's token, read under the lock Roam's sign-out
// clears it under.
func (c *RoamClient) token() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.meta.Token
}

// LogoutRemote closes the socket. Roam has no call that ends one client's
// token; the account removes this sign-in from Roam's own session list.
func (c *RoamClient) LogoutRemote(ctx context.Context) { c.Disconnect() }

func (c *RoamClient) IsThisUser(_ context.Context, user networkid.UserID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.self[string(user)]
}

func (c *RoamClient) isSelf(addressID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.self[addressID]
}

func (c *RoamClient) sender(addressID string) bridgev2.EventSender {
	if c.isSelf(addressID) {
		return bridgev2.EventSender{IsFromMe: true, SenderLogin: c.login.ID, Sender: MakeUserID(addressID)}
	}
	return bridgev2.EventSender{Sender: MakeUserID(addressID)}
}

func (c *RoamClient) GetCapabilities(context.Context, *bridgev2.Portal) *event.RoomFeatures {
	full := event.CapLevelFullySupported
	f := &event.RoomFeatures{
		ID:    "com.roam.capabilities.v1",
		Reply: full, Thread: full, Reaction: full,
		ReadReceipts: true, TypingNotifications: true,
		File: event.FileFeatureMap{
			event.MsgImage: {MimeTypes: map[string]event.CapabilitySupportLevel{"*/*": full}, Caption: full},
			event.MsgVideo: {MimeTypes: map[string]event.CapabilitySupportLevel{"*/*": full}, Caption: full},
			event.MsgAudio: {MimeTypes: map[string]event.CapabilitySupportLevel{"*/*": full}, Caption: full},
			event.MsgFile:  {MimeTypes: map[string]event.CapabilitySupportLevel{"*/*": full}, Caption: full},
		},
		Edit: event.CapLevelRejected, Delete: event.CapLevelRejected,
	}
	if c.Main.Config.Edits {
		f.Edit, f.Delete = full, full
	}
	return f
}

func (c *RoamClient) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	chat, err := c.chat(ctx, string(portal.ID))
	if err != nil {
		return nil, err
	}
	if !listable(chat) {
		return nil, errorf("a Chat the bridge leaves out")
	}
	return c.chatInfo(chat), nil
}

// chat is a Chat from the cache, or Roam's answer for it.
func (c *RoamClient) chat(ctx context.Context, chatID string) (roam.Chat, error) {
	c.mu.Lock()
	chat, ok := c.chats[chatID]
	c.mu.Unlock()
	if ok {
		return chat, nil
	}
	resp, err := c.api().GetChatsByID(ctx, chatID)
	if err != nil {
		return roam.Chat{}, err
	}
	c.absorb(resp.Chats, resp.ChatStatuses, resp.Addresses)
	for _, ch := range resp.Chats {
		if ch.ID == chatID {
			return ch, nil
		}
	}
	return roam.Chat{}, errorf("Roam has no such Chat")
}

func (c *RoamClient) GetUserInfo(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	id := string(ghost.ID)
	c.mu.Lock()
	addr, ok := c.addresses[id]
	c.mu.Unlock()
	if !ok {
		got, err := c.api().GetAddresses(ctx, []string{id})
		if err != nil {
			return nil, err
		}
		c.absorb(nil, nil, got)
		for _, a := range got {
			if a.AddressID == id {
				addr, ok = a, true
			}
		}
	}
	if !ok {
		return nil, nil
	}
	return c.userInfo(ctx, addr), nil
}

func (c *RoamClient) userInfo(ctx context.Context, a roam.Address) *bridgev2.UserInfo {
	info := &bridgev2.UserInfo{}
	name := a.DisplayName
	if name == "" {
		name = a.Email
	}
	if name != "" {
		info.Name = &name
	}
	if a.Email != "" {
		info.Identifiers = []string{"mailto:" + a.Email}
	}
	isBot := a.TargetType == "bot" || a.TargetType == "agent" || a.TargetType == "assistant" || a.TargetType == "coworker"
	info.IsBot = &isBot
	if a.DisplayImageURL != "" {
		if uri, err := c.Main.br.Matrix.GenerateContentURI(ctx, c.avatarMedia(a.DisplayImageURL)); err == nil {
			info.Avatar = &bridgev2.Avatar{ID: networkid.AvatarID(a.DisplayImageURL), MXC: uri}
		}
	}
	return info
}

// absorb keeps what an answer said about Chats, statuses and addresses.
func (c *RoamClient) absorb(chats []roam.Chat, statuses []roam.ChatStatus, addresses []roam.Address) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, ch := range chats {
		c.chats[ch.ID] = ch
	}
	for _, st := range statuses {
		if st.ThreadTimestamp != 0 {
			continue
		}
		c.statuses[st.ChatID] = st
	}
	for _, a := range addresses {
		if a.AddressID == "" {
			continue
		}
		c.addresses[a.AddressID] = a
		// The account's own addresses are kept twice; both change.
		for i, s := range c.senders {
			if s.AddressID == a.AddressID {
				c.senders[i] = a
			}
		}
	}
}

// remember keeps where a message is, both ways: Roam addresses it by
// timestamp, bridgev2 by ID.
func (c *RoamClient) remember(chatID string, ts int64, id networkid.MessageID) {
	if ts == 0 || id == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.byTS) > 100_000 {
		c.byTS, c.tsOf = map[string]networkid.MessageID{}, map[networkid.MessageID]int64{}
	}
	c.byTS[tsKey(chatID, ts)] = id
	c.tsOf[id] = ts
}

func tsKey(chatID string, ts int64) string {
	b, _ := json.Marshal([]any{chatID, ts})
	return string(b)
}

// messageAt is the ID of the message at ts in a Chat: from memory, or
// from bridgev2's record, whose timestamps are Roam's to the microsecond.
func (c *RoamClient) messageAt(ctx context.Context, chatID string, ts int64) networkid.MessageID {
	c.mu.Lock()
	id, ok := c.byTS[tsKey(chatID, ts)]
	c.mu.Unlock()
	if ok {
		return id
	}
	row, err := c.Main.br.DB.Message.GetLastPartAtOrBeforeTime(ctx, MakePortalKey(chatID, c.login.ID), UnixMicro(ts))
	if err != nil || row == nil {
		return ""
	}
	if got, _ := messageTS(row); got == ts {
		c.remember(chatID, ts, row.ID)
		return row.ID
	}
	return ""
}

// timestampOf is a stored message's Roam timestamp, from its record or
// from memory when its echo came after it was saved.
func (c *RoamClient) timestampOf(m *database.Message) (ts, thread int64) {
	ts, thread = messageTS(m)
	if ts == 0 && m != nil {
		c.mu.Lock()
		ts = c.tsOf[m.ID]
		c.mu.Unlock()
	}
	return ts, thread
}
