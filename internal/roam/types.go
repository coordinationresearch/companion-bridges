package roam

import (
	"encoding/json"
	"strconv"
)

// Every time Roam gives is an integer count of microseconds since the
// epoch, kept here as int64. IDs (Chat, address, item, asset) are
// lowercase UUIDs; a message ID is a UUIDv7 the sender makes.

// Chat types, as Roam's Chat model names them.
const (
	ChatTypeAddress        = "address"
	ChatTypeChannel        = "channel"
	ChatTypeMeetingChannel = "meetingChannel"
	ChatTypeMagicast       = "magicastChannel"
	ChatTypeAssistant      = "assistant"
	ChatTypeTeamRoam       = "teamRoam"
	ChatTypeConfidential   = "confidential"
)

// IsChannelType reports whether a Chat type is a group-style Chat, whose
// one address is the group's (Roam's isChannelStyleAddressChat).
func IsChannelType(chatType string) bool {
	return chatType == ChatTypeChannel || chatType == ChatTypeMeetingChannel || chatType == ChatTypeMagicast
}

// List modes of ListInboxEntries.
const (
	ListModeChats    = "chats"
	ListModeGroups   = "groups"
	ListModeMeetings = "meetings"
	ListModeThreads  = "threads"
)

// Content types this client reads.
const (
	ContentText    = "text"
	ContentItem    = "item"
	ContentEmoji   = "emoji"
	ContentDeleted = "deleted"
	ContentVoice   = "voice"
)

// Chat is one of Roam's Chats.
type Chat struct {
	ID               string   `json:"id"`
	ChatType         string   `json:"chatType"`
	SortedAddressIDs []string `json:"sortedAddressIds"`
	StartedTimestamp int64    `json:"startedTimestamp,omitempty"`
	// ClientAddressIDs are the account's own addresses in the Chat, which
	// the server fills in for this client.
	ClientAddressIDs []string `json:"clientAddressIds,omitempty"`
}

// ChatStatus is a Chat's (or a thread's) read state.
type ChatStatus struct {
	ChatID                     string `json:"chatId"`
	ThreadTimestamp            int64  `json:"threadTimestamp,omitempty"`
	LastMessageTime            int64  `json:"lastMessageTime"`
	ClientReadThrough          int64  `json:"clientReadThrough,omitempty"`
	ReadThroughLastMessageTime int64  `json:"readThroughLastMessageTime,omitempty"`
	UnreadCount                *int   `json:"unreadCount,omitempty"`
	MentionCount               *int   `json:"mentionCount,omitempty"`
}

// Unread is Roam's own rule: read through before the last message.
func (s ChatStatus) Unread() bool {
	last := s.LastMessageTime
	if s.ReadThroughLastMessageTime != 0 {
		last = s.ReadThroughLastMessageTime
	}
	return s.ClientReadThrough < last
}

// Address is a ChatAddress: a person by email, a group, a bot, and so on.
type Address struct {
	AddressID       string `json:"addressId"`
	TargetType      string `json:"targetType"`
	Email           string `json:"email,omitempty"`
	DisplayName     string `json:"displayName,omitempty"`
	DisplayDetail   string `json:"displayDetail,omitempty"`
	DisplayImageURL string `json:"displayImageUrl,omitempty"`
	Expired         bool   `json:"expired,omitempty"`
}

// ItemRef is an item attached to a text message, or an item message's
// content.
type ItemRef struct {
	ContentType string      `json:"contentType"`
	ItemID      string      `json:"itemId"`
	ItemType    string      `json:"itemType,omitempty"`
	Dimensions  *Dimensions `json:"dimensions,omitempty"`
}

// MarshalJSON writes a text content's text even when it is empty, as a file
// with no caption has: Roam's text content requires the field.
func (c Content) MarshalJSON() ([]byte, error) {
	type plain Content
	if c.ContentType != ContentText {
		return json.Marshal(plain(c))
	}
	return json.Marshal(struct {
		plain
		Text string `json:"text"`
	}{plain(c), c.Text})
}

type Dimensions struct {
	Width  float64 `json:"width"`
	Height float64 `json:"height"`
}

// Content is a message's content. Only the fields of the content types
// this client reads are named; Raw keeps the rest.
type Content struct {
	ContentType  string    `json:"contentType"`
	Text         string    `json:"text,omitempty"`
	MarkdownText string    `json:"markdownText,omitempty"`
	Items        []ItemRef `json:"items,omitempty"`
	// An item message's own fields.
	ItemID     string      `json:"itemId,omitempty"`
	ItemType   string      `json:"itemType,omitempty"`
	Dimensions *Dimensions `json:"dimensions,omitempty"`
	// A voice message's.
	AssetID  string `json:"assetId,omitempty"`
	Duration int64  `json:"duration,omitempty"`
}

// Message is a ChatMessage, sent or to send. A sent one is addressed by
// its Chat, its thread and its Timestamp, not by MessageID.
type Message struct {
	ChatID              string   `json:"chatId,omitempty"`
	ThreadTimestamp     int64    `json:"threadTimestamp,omitempty"`
	MessageID           string   `json:"messageId"`
	Timestamp           int64    `json:"timestamp,omitempty"`
	ClientTimestamp     int64    `json:"clientTimestamp,omitempty"`
	Version             int      `json:"version,omitempty"`
	AddressID           string   `json:"addressId"`
	SendStatus          string   `json:"sendStatus,omitempty"`
	Content             Content  `json:"content"`
	MentionedAddressIDs []string `json:"mentionedAddressIds,omitempty"`
	MentionedGroupIDs   []string `json:"mentionedGroupIds,omitempty"`
	AllMention          bool     `json:"allMention,omitempty"`
}

// ThreadSummary says a message has a thread under it.
type ThreadSummary struct {
	ChatID               string `json:"chatId"`
	ThreadTimestamp      int64  `json:"threadTimestamp"`
	MessageCount         int    `json:"messageCount"`
	LastMessageTimestamp int64  `json:"lastMessageTimestamp"`
}

// Reaction is one emoji on one message and who put it there.
type Reaction struct {
	ReactionData struct {
		Type      string `json:"type"`
		Code      string `json:"code"`
		EmojiText string `json:"emojiText"`
	} `json:"reactionData"`
	Reactors []struct {
		AddressID   string `json:"addressId"`
		DisplayName string `json:"displayName,omitempty"`
	} `json:"reactors"`
}

// MessageReactions is every reaction on one message.
type MessageReactions struct {
	ChatID           string     `json:"chatId"`
	ThreadTimestamp  int64      `json:"threadTimestamp,omitempty"`
	MessageTimestamp int64      `json:"messageTimestamp"`
	Reactions        []Reaction `json:"reactions"`
}

// TypingIndicator says someone is typing. Its Timestamp is milliseconds.
type TypingIndicator struct {
	AddressID string `json:"addressId"`
	Timestamp int64  `json:"timestamp"`
}

// RangeEnd is one end of a page's timestampRange: "first" (the Chat's
// first message is in the page), "last" (its newest is), or a time.
type RangeEnd struct {
	Edge string // "first", "last" or ""
	At   int64
}

func (r *RangeEnd) UnmarshalJSON(b []byte) error {
	var s string
	if json.Unmarshal(b, &s) == nil {
		r.Edge = s
		return nil
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		var f float64
		if err := json.Unmarshal(b, &f); err != nil {
			return err
		}
		n = int64(f)
	}
	r.At = n
	return nil
}

func (r RangeEnd) MarshalJSON() ([]byte, error) {
	if r.Edge != "" {
		return json.Marshal(r.Edge)
	}
	return json.Marshal(r.At)
}

// Item is an item: for a file, an asset with its name.
type Item struct {
	ID       string `json:"id"`
	ItemType string `json:"itemType"`
	Name     string `json:"name,omitempty"`
	Status   string `json:"status,omitempty"`
	Data     struct {
		AssetID        string      `json:"assetId,omitempty"`
		Dimensions     *Dimensions `json:"dimensions,omitempty"`
		LegacyItemType string      `json:"legacyItemType,omitempty"`
	} `json:"data"`
}
