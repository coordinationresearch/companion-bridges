package connector

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"time"

	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

// IDs:
//
//   - login: the account's email, in lower case, as Roam signed it in.
//   - portal: the Chat's ID, a UUID, keyed with the login as receiver.
//   - user: an address ID, a UUID. The account's own messages carry one of
//     its own addresses.
//   - message: the message ID the sender made (a UUIDv7). Roam addresses a
//     message by its Chat, thread and timestamp, which MessageMetadata keeps.

func MakeUserLoginID(email string) networkid.UserLoginID {
	return networkid.UserLoginID(strings.ToLower(strings.TrimSpace(email)))
}

func MakePortalKey(chatID string, login networkid.UserLoginID) networkid.PortalKey {
	return networkid.PortalKey{ID: networkid.PortalID(chatID), Receiver: login}
}

func MakeUserID(addressID string) networkid.UserID { return networkid.UserID(addressID) }

func MakeMessageID(messageID string) networkid.MessageID { return networkid.MessageID(messageID) }

// UnixMicro is Roam's time as a time.Time.
func UnixMicro(us int64) time.Time {
	if us == 0 {
		return time.Time{}
	}
	return time.UnixMicro(us)
}

// UserLoginMetadata is what a sign-in keeps in bridge.db. Token is a
// credential: it never reaches a log.
type UserLoginMetadata struct {
	Email         string `json:"email"`
	AddressID     string `json:"address_id"`
	Token         string `json:"token"`
	ClientGUID    string `json:"client_guid"`
	ClientDataJWT string `json:"client_data_jwt,omitempty"`
	SessionJWT    string `json:"session_jwt,omitempty"`
	// The push mailbox this client reads, and how far it has read.
	MailboxID string `json:"mailbox_id,omitempty"`
	Sequence  int64  `json:"sequence,omitempty"`
	// CustomEmoji is each custom emoji's asset by its key, ":invented:",
	// which draws its picture (emoji.go). It locks itself, Save's
	// serialization included.
	CustomEmoji emojiBook `json:"custom_emoji"`
}

// MessageMetadata keeps how Roam addresses a message: its timestamp and
// its thread's, in microseconds, and its version.
type MessageMetadata struct {
	Timestamp       int64 `json:"ts"`
	ThreadTimestamp int64 `json:"thread_ts,omitempty"`
	Version         int   `json:"version,omitempty"`
}

func metaTypes() database.MetaTypes {
	return database.MetaTypes{
		UserLogin: func() any { return &UserLoginMetadata{} },
		Message:   func() any { return &MessageMetadata{} },
	}
}

// messageTS is a stored message's Roam timestamp.
func messageTS(m *database.Message) (ts, thread int64) {
	if m == nil {
		return 0, 0
	}
	if meta, ok := m.Metadata.(*MessageMetadata); ok && meta != nil && meta.Timestamp != 0 {
		return meta.Timestamp, meta.ThreadTimestamp
	}
	return 0, 0
}

// jwtAddressID reads the addressId claim from a JWT's payload. The JWT is
// not checked here; Roam's server checks it on every socket.
func jwtAddressID(jwt string) string {
	parts := strings.Split(jwt, ".")
	if len(parts) < 2 {
		return ""
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return ""
	}
	var claims struct {
		AddressID string `json:"addressId"`
	}
	if json.Unmarshal(raw, &claims) != nil {
		return ""
	}
	return claims.AddressID
}

// Media IDs name what Download fetches: an item (a file a message
// carries), an asset by ID and name (a voice message), or an avatar URL.
const (
	mediaItem   = "i"
	mediaAsset  = "a"
	mediaAvatar = "u"
)

type mediaRef struct {
	Kind  string                `json:"k"`
	Login networkid.UserLoginID `json:"l"`
	ID    string                `json:"i,omitempty"`
	Name  string                `json:"n,omitempty"`
	URL   string                `json:"u,omitempty"`
}

func (r mediaRef) MediaID() networkid.MediaID {
	b, _ := json.Marshal(r)
	return networkid.MediaID(b)
}

func parseMediaID(id networkid.MediaID) (mediaRef, bool) {
	var r mediaRef
	if json.Unmarshal(id, &r) != nil || r.Kind == "" {
		return r, false
	}
	return r, true
}
