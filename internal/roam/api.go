package roam

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// Request is one of Roam's requests or client messages, named by its kind.
type Request interface {
	Kind() string
}

// encode marshals r with its kind as the first field.
func encode(r Request) (json.RawMessage, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	b = bytes.TrimSpace(b)
	if len(b) < 2 || b[0] != '{' {
		return nil, fmt.Errorf("roam: %s is not an object", r.Kind())
	}
	kind, _ := json.Marshal(r.Kind())
	out := append([]byte(`{"kind":`), kind...)
	if len(b) > 2 {
		out = append(out, ',')
	}
	return append(out, b[1:]...), nil
}

// RPC is what a typed call goes through: one Conn, or a Client's current one.
type RPC interface {
	Call(ctx context.Context, req Request, resp any) error
	Notify(ctx context.Context, msg Request) error
	Stream(ctx context.Context, req Request) (*Stream, error)
}

// API makes Roam's calls, typed, over an RPC.
type API struct{ RPC }

// ---------- sign-in ----------

type ConnectAnyWorldRequest struct{}

func (ConnectAnyWorldRequest) Kind() string { return "crpc_mid_ConnectAnyWorld" }

type StartElectronLoginRequest struct{}

func (StartElectronLoginRequest) Kind() string { return "crpc_auth_StartElectronLogin" }

type StartElectronLoginResponse struct {
	LoginURL string `json:"loginUrl"`
	ELA      string `json:"ela,omitempty"`
}

type RedeemAuthTokenCouponsRequest struct {
	CouponIDs []string `json:"couponIds"`
}

func (RedeemAuthTokenCouponsRequest) Kind() string { return "crpc_auth_RedeemAuthTokenCoupons" }

// TokensResponse maps each signed-in email to its JWT.
type TokensResponse struct {
	AddressEmailTokens map[string]string `json:"addressEmailTokens"`
}

func (a API) ConnectAnyWorld(ctx context.Context) error {
	return a.Call(ctx, ConnectAnyWorldRequest{}, nil)
}

func (a API) StartElectronLogin(ctx context.Context) (*StartElectronLoginResponse, error) {
	var out StartElectronLoginResponse
	return &out, a.Call(ctx, StartElectronLoginRequest{}, &out)
}

func (a API) RedeemAuthTokenCoupons(ctx context.Context, ids ...string) (map[string]string, error) {
	var out TokensResponse
	err := a.Call(ctx, RedeemAuthTokenCouponsRequest{CouponIDs: ids}, &out)
	return out.AddressEmailTokens, err
}

// ---------- addresses ----------

type GetChatSenderAddressesRequest struct{}

func (GetChatSenderAddressesRequest) Kind() string { return "crpc_add_GetChatSenderAddresses" }

type GetChatSenderAddressesResponse struct {
	SenderAddresses []Address `json:"senderAddresses"`
}

func (a API) GetChatSenderAddresses(ctx context.Context) ([]Address, error) {
	var out GetChatSenderAddressesResponse
	err := a.Call(ctx, GetChatSenderAddressesRequest{}, &out)
	return out.SenderAddresses, err
}

type GetAddressesRequest struct {
	AddressIDs []string `json:"addressIds"`
}

func (GetAddressesRequest) Kind() string { return "crpc_add_GetAddresses" }

// MaxAddresses is the most GetAddresses takes in one call.
const MaxAddresses = 1000

func (a API) GetAddresses(ctx context.Context, ids []string) ([]Address, error) {
	var out struct {
		Addresses []Address `json:"addresses"`
	}
	err := a.Call(ctx, GetAddressesRequest{AddressIDs: ids}, &out)
	return out.Addresses, err
}

// ---------- Chats ----------

type InboxRequest struct {
	ListMode        string `json:"listMode"`
	Limit           int    `json:"limit"`
	Unread          bool   `json:"unread,omitempty"`
	BeforeTimestamp int64  `json:"beforeTimestamp,omitempty"`
}

type ListInboxEntriesRequest struct {
	Requests []InboxRequest `json:"requests"`
}

func (ListInboxEntriesRequest) Kind() string { return "crpc_chat_ListInboxEntries" }

type NextBefore struct {
	ListMode            string `json:"listMode"`
	Unread              bool   `json:"unread"`
	NextBeforeTimestamp int64  `json:"nextBeforeTimestamp,omitempty"`
}

type ListInboxEntriesResponse struct {
	NextBeforeTimestamps []NextBefore    `json:"nextBeforeTimestamps"`
	Statuses             []ChatStatus    `json:"statuses"`
	Chats                []Chat          `json:"chats"`
	ThreadSummaries      []ThreadSummary `json:"threadSummaries"`
	Addresses            []Address       `json:"addresses"`
}

func (a API) ListInboxEntries(ctx context.Context, reqs ...InboxRequest) (*ListInboxEntriesResponse, error) {
	var out ListInboxEntriesResponse
	return &out, a.Call(ctx, ListInboxEntriesRequest{Requests: reqs}, &out)
}

type GetChatsByIDRequest struct {
	ChatIDs []string `json:"chatIds"`
}

func (GetChatsByIDRequest) Kind() string { return "crpc_chat_GetChatsById" }

type GetChatsByIDResponse struct {
	Chats          []Chat       `json:"chats"`
	ChatStatuses   []ChatStatus `json:"chatStatuses"`
	Addresses      []Address    `json:"addresses"`
	MissingChatIDs []string     `json:"missingChatIds"`
}

func (a API) GetChatsByID(ctx context.Context, ids ...string) (*GetChatsByIDResponse, error) {
	var out GetChatsByIDResponse
	return &out, a.Call(ctx, GetChatsByIDRequest{ChatIDs: ids}, &out)
}

// ---------- channels ----------

// LeaveGroupRequest takes the account out of a channel's group, and no one
// else: Roam's app calls it for Leave Channel, with the group's address ID,
// the one address of a channel Chat. Roam has no such call for a group DM.
type LeaveGroupRequest struct {
	GroupID string `json:"groupId"`
}

func (LeaveGroupRequest) Kind() string { return "crpc_grp_LeaveGroup" }

// LeaveGroupResponse says where the account stands after the call.
type LeaveGroupResponse struct {
	// MemberOfGroupIDs is every group the account is still in, when Roam
	// sends it.
	MemberOfGroupIDs []string `json:"memberOfGroupIds,omitempty"`
	// Permissions is the account's standing in the group, when Roam sends
	// it.
	Permissions *struct {
		IsExistingMember *bool `json:"isExistingMember,omitempty"`
	} `json:"permissions,omitempty"`
}

// Left reports what the answer says of the account's membership of
// groupID: out when a field says it is out and none says it is in. With
// neither field, or the two at odds, the answer says nothing sure. A list
// that names groupID says in; one that doesn't says out only when it has
// no empty or null entry.
func (r *LeaveGroupResponse) Left(groupID string) (left, known bool) {
	in, out := false, false
	switch {
	case slices.Contains(r.MemberOfGroupIDs, groupID):
		in = true
	case r.MemberOfGroupIDs != nil && !slices.Contains(r.MemberOfGroupIDs, ""):
		out = true
	}
	if r.Permissions != nil && r.Permissions.IsExistingMember != nil {
		if *r.Permissions.IsExistingMember {
			in = true
		} else {
			out = true
		}
	}
	if in == out {
		return false, false
	}
	return out, true
}

func (a API) LeaveGroup(ctx context.Context, groupID string) (*LeaveGroupResponse, error) {
	var out LeaveGroupResponse
	return &out, a.Call(ctx, LeaveGroupRequest{GroupID: groupID}, &out)
}

// ---------- history ----------

// Directions of GetChatMessages.
const (
	DirectionBefore    = "before"
	DirectionAround    = "around"
	DirectionOnOrAfter = "onOrAfter"
)

type GetChatMessagesRequest struct {
	ChatID          string `json:"chatId"`
	ThreadTimestamp int64  `json:"threadTimestamp,omitempty"`
	Direction       string `json:"direction,omitempty"`
	Timestamp       int64  `json:"timestamp,omitempty"`
}

func (GetChatMessagesRequest) Kind() string { return "crpc_msg_GetChatMessages" }

type GetChatMessagesResponse struct {
	ChatID          string                        `json:"chatId"`
	ThreadTimestamp int64                         `json:"threadTimestamp,omitempty"`
	Messages        []Message                     `json:"messages"`
	TimestampRange  struct{ Start, End RangeEnd } `json:"timestampRange"`
	Reactions       []MessageReactions            `json:"reactions"`
	ThreadSummaries []ThreadSummary               `json:"threadSummaries"`
	ExtraAddresses  []Address                     `json:"extraAddresses"`
}

// ReachedFirst reports whether the page holds the Chat's first message.
func (r *GetChatMessagesResponse) ReachedFirst() bool { return r.TimestampRange.Start.Edge == "first" }

func (a API) GetChatMessages(ctx context.Context, req GetChatMessagesRequest) (*GetChatMessagesResponse, error) {
	var out GetChatMessagesResponse
	return &out, a.Call(ctx, req, &out)
}

// SubscribeRequest opens a Chat live: its first page, then each message,
// reaction and typing change.
type SubscribeRequest struct {
	Streaming                 bool   `json:"streaming"`
	ChatID                    string `json:"chatId"`
	ThreadTimestamp           int64  `json:"threadTimestamp,omitempty"`
	Direction                 string `json:"direction,omitempty"`
	SubscribeMessages         bool   `json:"subscribeMessages,omitempty"`
	SubscribeReactions        bool   `json:"subscribeReactions,omitempty"`
	SubscribeTypingIndicators bool   `json:"subscribeTypingIndicators,omitempty"`
}

func (SubscribeRequest) Kind() string { return "crpc_msg_GetChatMessagesAndSubscribe" }

// SubscribeUpdate is one message of a subscription. Kind says which
// fields are set: FirstPage, MessageUpdate, ReactionUpdate,
// TypingIndicatorUpdate, or one this client ignores.
type SubscribeUpdate struct {
	Kind             string             `json:"kind"`
	Messages         []Message          `json:"messages,omitempty"`
	Message          *Message           `json:"message,omitempty"`
	SenderAddress    *Address           `json:"senderAddress,omitempty"`
	Reactions        []MessageReactions `json:"reactions,omitempty"`
	TypingIndicators []TypingIndicator  `json:"typingIndicators,omitempty"`
}

// Subscribe opens a Chat's live stream. Decode each message with
// DecodeSubscribeUpdate.
func (a API) Subscribe(ctx context.Context, chatID string) (*Stream, error) {
	return a.Stream(ctx, SubscribeRequest{
		Streaming: true, ChatID: chatID, Direction: DirectionBefore,
		SubscribeMessages: true, SubscribeReactions: true, SubscribeTypingIndicators: true,
	})
}

// DecodeSubscribeUpdate reads one subscription message.
func DecodeSubscribeUpdate(raw json.RawMessage) (*SubscribeUpdate, error) {
	var out struct {
		Update SubscribeUpdate `json:"update"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out.Update, nil
}

// ---------- live events ----------

type CheckMailboxRequest struct {
	ResetMailbox  bool    `json:"resetMailbox,omitempty"`
	AfterSequence *int64  `json:"afterSequence,omitempty"`
	NackSequences []int64 `json:"nackSequences,omitempty"`
}

func (CheckMailboxRequest) Kind() string { return "crpc_push_CheckMailbox" }

type MailboxEntry struct {
	PushID   string          `json:"pushId"`
	Sequence int64           `json:"sequence"`
	Payload  json.RawMessage `json:"payload,omitempty"`
}

type CheckMailboxResponse struct {
	MailboxID        string         `json:"mailboxId"`
	Entries          []MailboxEntry `json:"entries"`
	AddressIDs       []string       `json:"addressIds"`
	HighestDelivered int64          `json:"highestDelivered"`
	RemainingEntries string         `json:"remainingEntries"`
}

func (a API) CheckMailbox(ctx context.Context, req CheckMailboxRequest) (*CheckMailboxResponse, error) {
	var out CheckMailboxResponse
	return &out, a.Call(ctx, req, &out)
}

// ReportActivityRequest tells Roam how long ago the user was last active
// for each push. Roam's app uses it to decide whether to alert the phone,
// not to acknowledge delivery, so a bridge has no reason to send it.
type ReportActivityRequest struct {
	PushIDs []string `json:"pushIds"`
	Offsets []int64  `json:"offsets"`
}

func (ReportActivityRequest) Kind() string { return "crpc_push_ReportActivity" }

func (a API) ReportActivity(ctx context.Context, req ReportActivityRequest) error {
	if len(req.PushIDs) == 0 {
		return nil
	}
	return a.Call(ctx, req, nil)
}

// PushMessage is srv_not_PushMessage, the wrapper of every account-wide
// live event.
type PushMessage struct {
	PushID   string          `json:"pushId"`
	Payload  json.RawMessage `json:"payload"`
	Sequence *struct {
		MailboxID string `json:"mailboxId"`
		Sequence  int64  `json:"sequence"`
	} `json:"sequence,omitempty"`
}

// ChatMessagePush is srv_not_ChatMessage: a new, edited or deleted message.
type ChatMessagePush struct {
	Message                    Message   `json:"message"`
	SenderAddress              Address   `json:"senderAddress"`
	ListModes                  []string  `json:"listModes"`
	ReadThrough                int64     `json:"readThrough,omitempty"`
	ReadThroughLastMessageTime int64     `json:"readThroughLastMessageTime,omitempty"`
	ExtraAddresses             []Address `json:"extraAddresses,omitempty"`
	PreviousTimestamp          int64     `json:"previousTimestamp,omitempty"`
}

// ControlMessage is the message inside srv_not_ChatControlMessage. Only
// the fields of the types this client reads are named.
type ControlMessage struct {
	MessageType     string `json:"messageType"`
	AddressID       string `json:"addressId,omitempty"`
	ChatID          string `json:"chatId,omitempty"`
	ThreadTimestamp int64  `json:"threadTimestamp,omitempty"`
	// readThroughUpdated
	ReadThroughTime  int64 `json:"readThroughTime,omitempty"`
	AllowEarlierTime bool  `json:"allowEarlierTime,omitempty"`
	// chatStatusAdded
	Added []struct {
		Status    ChatStatus `json:"status"`
		ListModes []string   `json:"listModes"`
		Message   *Message   `json:"message,omitempty"`
	} `json:"added,omitempty"`
	Addresses []Address `json:"addresses,omitempty"`
	// chatStatusRemoved
	Removed []struct {
		ChatID          string `json:"chatId"`
		ThreadTimestamp int64  `json:"threadTimestamp,omitempty"`
		AllForChat      bool   `json:"allForChat,omitempty"`
	} `json:"removed,omitempty"`
	// addressUpdated
	Address *Address `json:"address,omitempty"`
}

// AddTokensPush is srv_auth_AddTokens, which ends a browser sign-in.
type AddTokensPush struct {
	AddressEmailTokens map[string]string `json:"addressEmailTokens"`
}

// ---------- writes ----------

type SendMessageRequest struct {
	Message Message `json:"message"`
}

func (SendMessageRequest) Kind() string { return "crpc_msg_SendMessage" }

func (a API) SendMessage(ctx context.Context, msg Message) error {
	return a.Call(ctx, SendMessageRequest{Message: msg}, nil)
}

type ReactionRequest struct {
	ChatID           string `json:"chatId"`
	ThreadTimestamp  int64  `json:"threadTimestamp,omitempty"`
	MessageTimestamp int64  `json:"messageTimestamp"`
	EmojiText        string `json:"emojiText"`
	Code             string `json:"code,omitempty"`
	remove           bool
}

func (r ReactionRequest) Kind() string {
	if r.remove {
		return "crpc_react_RemoveReaction"
	}
	return "crpc_react_AddReaction"
}

func (a API) AddReaction(ctx context.Context, r ReactionRequest) error {
	r.remove = false
	return a.Call(ctx, r, nil)
}

func (a API) RemoveReaction(ctx context.Context, r ReactionRequest) error {
	r.remove = true
	return a.Call(ctx, r, nil)
}

type EditMessageRequest struct {
	ChatID           string  `json:"chatId"`
	ThreadTimestamp  int64   `json:"threadTimestamp,omitempty"`
	MessageTimestamp int64   `json:"messageTimestamp"`
	AddressID        string  `json:"addressId"`
	UpdatedContent   Content `json:"updatedContent"`
	CurrentVersion   int     `json:"currentVersion,omitempty"`
}

func (EditMessageRequest) Kind() string { return "crpc_msg_EditMessage" }

func (a API) EditMessage(ctx context.Context, r EditMessageRequest) error {
	return a.Call(ctx, r, nil)
}

type DeleteMessageRequest struct {
	ChatID           string `json:"chatId"`
	ThreadTimestamp  int64  `json:"threadTimestamp,omitempty"`
	MessageTimestamp int64  `json:"messageTimestamp"`
}

func (DeleteMessageRequest) Kind() string { return "crpc_msg_DeleteMessage" }

func (a API) DeleteMessage(ctx context.Context, r DeleteMessageRequest) error {
	return a.Call(ctx, r, nil)
}

// UpdateReadThrough marks a Chat read through a time. It goes as a client
// message, which the server does not answer.
type UpdateReadThrough struct {
	ChatID            string   `json:"chatId"`
	ThreadTimestamp   int64    `json:"threadTimestamp,omitempty"`
	ClientReadThrough int64    `json:"clientReadThrough"`
	AddressIDs        []string `json:"addressIds"`
	MarkingUnread     bool     `json:"markingUnread,omitempty"`
}

func (UpdateReadThrough) Kind() string { return "cli_chat_UpdateReadThrough" }

func (a API) UpdateReadThrough(ctx context.Context, r UpdateReadThrough) error {
	return a.Notify(ctx, r)
}

type SendTypingIndicator struct {
	ChatID          string `json:"chatId"`
	ThreadTimestamp int64  `json:"threadTimestamp,omitempty"`
	AddressID       string `json:"addressId"`
}

func (SendTypingIndicator) Kind() string { return "cli_chat_SendTypingIndicator" }

func (a API) SendTypingIndicator(ctx context.Context, r SendTypingIndicator) error {
	return a.Notify(ctx, r)
}

// ---------- files ----------

type CreateAssetRequest struct {
	Name           string `json:"name"`
	OwnerAddressID string `json:"ownerAddressId"`
	Purpose        string `json:"purpose"`
}

func (CreateAssetRequest) Kind() string { return "crpc_asset_CreateAsset" }

type CreateAssetResponse struct {
	AssetID     string `json:"assetId"`
	UploadToken string `json:"uploadToken"`
}

func (a API) CreateAsset(ctx context.Context, r CreateAssetRequest) (*CreateAssetResponse, error) {
	var out CreateAssetResponse
	return &out, a.Call(ctx, r, &out)
}

// NewItem is the item crpc_item_CreateItem makes for an uploaded asset.
type NewItem struct {
	ID       string `json:"id"`
	ItemType string `json:"itemType"`
	Name     string `json:"name"`
	Data     struct {
		AssetID    string      `json:"assetId"`
		Dimensions *Dimensions `json:"dimensions,omitempty"`
	} `json:"data"`
}

type CreateItemRequest struct {
	Item          NewItem `json:"item"`
	AddressID     string  `json:"addressId"`
	InitialStatus string  `json:"initialStatus,omitempty"`
}

func (CreateItemRequest) Kind() string { return "crpc_item_CreateItem" }

func (a API) CreateItem(ctx context.Context, r CreateItemRequest) (*Item, error) {
	var out struct {
		Item Item `json:"item"`
	}
	return &out.Item, a.Call(ctx, r, &out)
}

// GetFileURLRequest asks for a link to one file of an asset, as Roam's app
// does before it shows or saves a chat file: the asset's "content" file
// for a message's file. The link is signed and carries its own permission.
type GetFileURLRequest struct {
	AssetID  string `json:"assetId"`
	FileName string `json:"fileName"`
}

func (GetFileURLRequest) Kind() string { return "crpc_asset_GetFileUrl" }

// ContentFileName is the asset file that holds what was sent.
const ContentFileName = "content"

// GetFileURL is the signed link to an asset's content file.
func (a API) GetFileURL(ctx context.Context, assetID string) (string, error) {
	var out struct {
		URL string `json:"url"`
	}
	if err := a.Call(ctx, GetFileURLRequest{AssetID: assetID, FileName: ContentFileName}, &out); err != nil {
		return "", err
	}
	if out.URL == "" {
		return "", errors.New("roam: no link to the file")
	}
	return out.URL, nil
}

type RequestItemsRequest struct {
	ItemIDs []string `json:"itemIds"`
}

func (RequestItemsRequest) Kind() string { return "crpc_item_RequestItems" }

func (a API) RequestItems(ctx context.Context, ids []string) ([]Item, error) {
	var out struct {
		Items []Item `json:"items"`
	}
	err := a.Call(ctx, RequestItemsRequest{ItemIDs: ids}, &out)
	return out.Items, err
}

// ---------- custom emoji ----------

type ListCustomEmojiRequest struct{}

func (ListCustomEmojiRequest) Kind() string { return "crpc_customEmoji_ListCustomEmoji" }

// CustomEmoji is one of the account's custom emoji: its code, such as
// ":invented:", and the asset that holds its picture.
type CustomEmoji struct {
	Code   string `json:"code"`
	FileID string `json:"fileId"`
}

// ListCustomEmoji lists the custom emoji of every workspace the account is
// in, as Roam's app reads them for its picker.
func (a API) ListCustomEmoji(ctx context.Context) ([]CustomEmoji, error) {
	var out struct {
		Emoji []CustomEmoji `json:"emoji"`
	}
	err := a.Call(ctx, ListCustomEmojiRequest{}, &out)
	return out.Emoji, err
}

// CustomEmojiFile is the name of a custom emoji's picture in its asset, as
// Roam's app asks for it.
const CustomEmojiFile = "emoji.webp"
