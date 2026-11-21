// Package bridge runs a mautrix bridgev2 connector with no homeserver.
//
// bridgev2 expects a Matrix side: it "creates rooms" and "sends events" to
// it. The types in this file stand in for that side. Every call that would
// reach Matrix is turned into a row in the program's own store and an event
// for Companion instead.
package bridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

const serverName = "companion.local"

var (
	ownerMXID = id.NewUserID("owner", serverName)
	botMXID   = id.NewUserID("bot", serverName)
)

// roomIDFor packs a portal key into a room ID, so every later call that
// names the room can be traced back to its Chat.
func roomIDFor(key networkid.PortalKey) id.RoomID {
	return id.RoomID("!" + hex.EncodeToString([]byte(key.ID)) + "." + hex.EncodeToString([]byte(key.Receiver)) + ":" + serverName)
}

func portalKeyFor(room id.RoomID) (networkid.PortalKey, bool) {
	s := string(room)
	if !strings.HasPrefix(s, "!") || !strings.HasSuffix(s, ":"+serverName) {
		return networkid.PortalKey{}, false
	}
	s = strings.TrimSuffix(s[1:], ":"+serverName)
	portal, receiver, ok := strings.Cut(s, ".")
	if !ok {
		return networkid.PortalKey{}, false
	}
	p, err1 := hex.DecodeString(portal)
	r, err2 := hex.DecodeString(receiver)
	if err1 != nil || err2 != nil || len(p) == 0 {
		return networkid.PortalKey{}, false
	}
	return networkid.PortalKey{ID: networkid.PortalID(p), Receiver: networkid.UserLoginID(r)}, true
}

func hashID(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:16])
}

type matrix struct {
	br   *bridgev2.Bridge
	st   *store.Store
	sink core.Sink
	dir  string

	counter  atomic.Uint64
	outgoing sync.Map // file ID to local path, for files the Owner sends
	isOwn    func(networkid.UserID) bool
	percent  atomic.Int64
	calls    tally
}

var _ bridgev2.MatrixConnector = (*matrix)(nil)

func (m *matrix) Init(br *bridgev2.Bridge)        { m.br = br }
func (m *matrix) Start(ctx context.Context) error { return nil }
func (m *matrix) PreStop()                        {}
func (m *matrix) Stop()                           {}
func (m *matrix) ServerName() string              { return serverName }

func (m *matrix) GetCapabilities() *bridgev2.MatrixCapabilities {
	return &bridgev2.MatrixCapabilities{AutoJoinInvites: true, BatchSending: true}
}

func (m *matrix) ParseGhostMXID(userID id.UserID) (networkid.UserID, bool) {
	local, server, err := userID.Parse()
	if err != nil || server != serverName || !strings.HasPrefix(local, "g_") {
		return "", false
	}
	raw, err := hex.DecodeString(strings.TrimPrefix(local, "g_"))
	if err != nil {
		return "", false
	}
	return networkid.UserID(raw), true
}

func (m *matrix) FormatGhostMXID(userID networkid.UserID) id.UserID {
	return id.NewUserID("g_"+hex.EncodeToString([]byte(userID)), serverName)
}

func (m *matrix) GhostIntent(userID networkid.UserID) bridgev2.MatrixAPI {
	return &api{m: m, mxid: m.FormatGhostMXID(userID), user: userID}
}

// NewUserIntent lets bridgev2 act as the Owner, which is how it reports
// what the Owner did on another device: messages sent from the phone and
// Chats read there.
func (m *matrix) NewUserIntent(ctx context.Context, userID id.UserID, accessToken string) (bridgev2.MatrixAPI, string, error) {
	return &api{m: m, mxid: userID, owner: true}, accessToken, nil
}

func (m *matrix) BotIntent() bridgev2.MatrixAPI { return &api{m: m, mxid: botMXID} }

func (m *matrix) SendBridgeStatus(ctx context.Context, state *status.BridgeState) error {
	m.calls.hit("SendBridgeStatus " + string(state.StateEvent))
	var mapped string
	switch state.StateEvent {
	case status.StateConnecting:
		mapped = core.StateConnecting
	case status.StateConnected, status.StateBackfilling:
		mapped = core.StateConnected
	case status.StateTransientDisconnect:
		mapped = core.StateReconnecting
	case status.StateBadCredentials:
		mapped = core.StateSignedOutByNetwork
	case status.StateUnknownError:
		mapped = core.StateError
	case status.StateLoggedOut:
		mapped = core.StateSignedOut
	default:
		// Starting, running and unconfigured describe the bridge, not an account.
		return nil
	}
	m.sink.State(mapped, string(state.Error))
	return nil
}

// SendMessageStatus is not needed: sends are handled in line, so the
// caller already holds the result.
func (m *matrix) SendMessageStatus(ctx context.Context, st *bridgev2.MessageStatus, evt *bridgev2.MessageStatusEventInfo) {
	m.calls.hit("SendMessageStatus (not used)")
}

// A content URI's file ID is hex for media the Network still holds, "u"
// plus a hash for bytes stored in files/, and "o" plus an ID for a file the
// Owner is sending.
func (m *matrix) GenerateContentURI(ctx context.Context, mediaID networkid.MediaID) (id.ContentURIString, error) {
	return id.ContentURIString("mxc://" + serverName + "/" + hex.EncodeToString(mediaID)), nil
}

func (m *matrix) ParseContentURI(ctx context.Context, contentURI id.ContentURIString) (networkid.MediaID, error) {
	parsed, err := contentURI.Parse()
	if err != nil {
		return nil, err
	}
	return hex.DecodeString(parsed.FileID)
}

func (m *matrix) GetPowerLevels(ctx context.Context, roomID id.RoomID) (*event.PowerLevelsEventContent, error) {
	m.calls.hit("GetPowerLevels (empty)")
	return &event.PowerLevelsEventContent{}, nil
}

func (m *matrix) GetMembers(ctx context.Context, roomID id.RoomID) (map[id.UserID]*event.MemberEventContent, error) {
	m.calls.hit("GetMembers (empty)")
	return map[id.UserID]*event.MemberEventContent{}, nil
}

func (m *matrix) GetMemberInfo(ctx context.Context, roomID id.RoomID, userID id.UserID) (*event.MemberEventContent, error) {
	m.calls.hit("GetMemberInfo (empty)")
	return nil, nil
}

func (m *matrix) GenerateDeterministicRoomID(portalKey networkid.PortalKey) id.RoomID {
	return roomIDFor(portalKey)
}

func (m *matrix) GenerateDeterministicEventID(roomID id.RoomID, portalKey networkid.PortalKey, messageID networkid.MessageID, partID networkid.PartID) id.EventID {
	return id.EventID("$m" + hashID(string(roomID), string(messageID), string(partID)))
}

func (m *matrix) GenerateReactionEventID(roomID id.RoomID, targetMessage *database.Message, sender networkid.UserID, emojiID networkid.EmojiID) id.EventID {
	return id.EventID("$r" + hashID(string(roomID), string(targetMessage.ID), string(sender), string(emojiID)))
}

func (m *matrix) newEventID() id.EventID {
	return id.EventID(fmt.Sprintf("$e%d-%d", time.Now().UnixNano(), m.counter.Add(1)))
}

// BatchSend receives history: a run of old messages for one Chat.
func (m *matrix) BatchSend(ctx context.Context, roomID id.RoomID, req *mautrix.ReqBeeperBatchSend, extras []*bridgev2.MatrixSendExtra) (*mautrix.RespBeeperBatchSend, error) {
	ids := make([]id.EventID, len(req.Events))
	var batch []store.Message
	key, ok := portalKeyFor(roomID)
	for i, evt := range req.Events {
		ids[i] = evt.ID
		if ids[i] == "" {
			ids[i] = m.newEventID()
		}
	}
	m.calls.hit("BatchSend")
	if req.Forward {
		m.calls.hit("BatchSend forward")
	}
	m.calls.add("BatchSend events", len(req.Events))
	if !ok {
		m.calls.hit("BatchSend for a room with no Chat")
		return &mautrix.RespBeeperBatchSend{EventIDs: ids}, nil
	}
	chat := string(key.ID)
	extraAt := func(i int) *bridgev2.MatrixSendExtra {
		if i < len(extras) {
			return extras[i]
		}
		return nil
	}
	in := ingest{m: m, chat: chat, quiet: true}
	// Messages first, so a reaction in the same run finds its message.
	for i, evt := range req.Events {
		if evt.Type != event.EventReaction {
			in.owner = evt.Sender == ownerMXID
			in.event(evt.Type, &evt.Content, extraAt(i), ids[i], time.UnixMilli(evt.Timestamp), &batch)
		}
	}
	m.st.EnsureChat(chat, string(key.Receiver), "")
	// A forward run that bridgev2 does not mark read holds the Chat's newest
	// messages, some of them unread. They all count here, and the MarkRead
	// that bridgev2 sends next brings the count down to what the phone said.
	// Older history never counts.
	unread := req.Forward && req.MarkReadBy == ""
	added, err := m.st.InsertMessages(batch, unread)
	if err != nil {
		return nil, err
	}
	m.calls.add("BatchSend messages stored", added)
	for i, evt := range req.Events {
		if evt.Type == event.EventReaction {
			in.owner = evt.Sender == ownerMXID
			in.event(evt.Type, &evt.Content, extraAt(i), ids[i], time.UnixMilli(evt.Timestamp), nil)
		}
	}
	m.sink.ChatChanged(chat, "history")
	m.progress()
	return &mautrix.RespBeeperBatchSend{EventIDs: ids}, nil
}

func (m *matrix) progress() {
	chats, messages, err := m.st.Counts()
	if err != nil {
		return
	}
	m.sink.Progress(core.Progress{Chats: chats, Messages: messages, Percent: int(m.percent.Load())})
}

// ingest turns one Matrix-shaped event into store rows and Companion events.
type ingest struct {
	m     *matrix
	chat  string
	owner bool // sent through the Owner's intent
	quiet bool // history: store, but send no event per message
}

func (in *ingest) fromMe(sender networkid.UserID) bool {
	return in.owner || (in.m.isOwn != nil && in.m.isOwn(sender))
}

func (in *ingest) event(evtType event.Type, content *event.Content, extra *bridgev2.MatrixSendExtra, ref id.EventID, ts time.Time, batch *[]store.Message) {
	m := in.m
	if content.Parsed == nil && len(content.VeryRaw) > 0 {
		content.ParseRaw(evtType)
	}
	switch parsed := content.Parsed.(type) {
	case *event.MessageEventContent:
		if replaces := parsed.RelatesTo.GetReplaceID(); replaces != "" {
			edited := parsed
			if parsed.NewContent != nil {
				edited = parsed.NewContent
			}
			_, text, _ := convert(evtType, edited)
			target, _ := m.st.MessageByRef(string(replaces))
			if target == nil {
				m.calls.hit("edit dropped: message not stored")
				return
			}
			m.calls.hit("edit applied")
			m.st.EditMessage(string(replaces), text, ts.UnixMilli())
			if !in.quiet {
				m.sink.MessageChanged(target.Chat, target.ID, target.Part)
			}
			return
		}
		if extra == nil || extra.MessageMeta == nil {
			// A notice from the bridge itself, not a message from the Network.
			m.calls.hit("message dropped: no message ID from the connector")
			return
		}
		meta := extra.MessageMeta
		kind, text, file := convert(evtType, parsed)
		msg := store.Message{
			Chat: in.chat, ID: string(meta.ID), Part: string(meta.PartID), Ref: string(ref),
			Sender: string(meta.SenderID), FromMe: in.fromMe(meta.SenderID),
			TS: meta.Timestamp.UnixMilli(), Kind: kind, Text: text, File: file,
			ReplyTo: string(meta.ReplyTo.MessageID),
		}
		if meta.Timestamp.IsZero() {
			msg.TS = ts.UnixMilli()
		}
		if batch != nil {
			*batch = append(*batch, msg)
			return
		}
		m.st.EnsureChat(in.chat, "", "")
		added, err := m.st.InsertMessages([]store.Message{msg}, true)
		switch {
		case err != nil:
			m.calls.hit("message dropped: store error")
		case added == 0:
			m.calls.hit("message already stored")
		default:
			m.calls.hit("message stored")
			if !in.quiet {
				m.sink.MessageNew(msg)
			}
		}
	case *event.ReactionEventContent:
		target, _ := m.st.MessageByRef(string(parsed.RelatesTo.EventID))
		r := store.Reaction{Emoji: parsed.RelatesTo.Key, Ref: string(ref), TS: ts.UnixMilli(), FromMe: in.owner}
		messageID := ""
		if target != nil {
			messageID = target.ID
		}
		if extra != nil && extra.ReactionMeta != nil {
			meta := extra.ReactionMeta
			messageID = string(meta.MessageID)
			r.Sender = string(meta.SenderID)
			r.FromMe = in.fromMe(meta.SenderID)
			if !meta.Timestamp.IsZero() {
				r.TS = meta.Timestamp.UnixMilli()
			}
		}
		if messageID == "" {
			m.calls.hit("reaction dropped: message not stored")
			return
		}
		m.calls.hit("reaction stored")
		m.st.PutReaction(in.chat, messageID, r, false)
		if !in.quiet {
			part := ""
			if target != nil {
				part = target.Part
			}
			m.sink.MessageChanged(in.chat, messageID, part)
		}
	case *event.RedactionEventContent:
		ref := string(parsed.Redacts)
		if target, _ := m.st.MessageByRef(ref); target != nil {
			m.calls.hit("message removed")
			m.st.MarkGone(ref)
			m.sink.MessageGone(target.Chat, target.ID, target.Part)
			return
		}
		if chat, message, _ := m.st.RemoveReactionByRef(ref); message != "" {
			m.calls.hit("reaction removed")
			m.sink.MessageChanged(chat, message, "")
			return
		}
		m.calls.hit("removal dropped: target not stored")
	default:
		m.calls.hit("event dropped: content of a kind the stand-in does not read")
	}
}

// convert reads what Companion needs out of a Matrix message body.
func convert(evtType event.Type, c *event.MessageEventContent) (kind, text string, file *store.File) {
	switch c.MsgType {
	case event.MsgImage:
		kind = "image"
	case event.MsgVideo:
		kind = "video"
	case event.MsgAudio:
		kind = "audio"
		if c.MSC3245Voice != nil {
			kind = "voice"
		}
	case event.MsgFile:
		kind = "file"
	case event.MsgLocation:
		kind = "location"
	case event.MsgNotice:
		kind = "notice"
	case event.MsgEmote:
		kind = "emote"
	default:
		kind = "text"
	}
	if evtType == event.EventSticker {
		kind = "sticker"
	}
	uri := string(c.URL)
	if c.File != nil && c.File.URL != "" {
		uri = string(c.File.URL)
	}
	if uri == "" {
		text = c.Body
		if kind == "location" && c.GeoURI != "" {
			text = strings.TrimSpace(c.Body + "\n" + c.GeoURI)
		}
		return kind, text, nil
	}
	file = &store.File{URI: uri, Name: c.GetFileName()}
	if c.Info != nil {
		file.Mime, file.Size = c.Info.MimeType, int64(c.Info.Size)
		file.Width, file.Height, file.Duration = c.Info.Width, c.Info.Height, c.Info.Duration
	}
	return kind, c.GetCaption(), file
}

// ---------- the MatrixAPI stand-in ----------

type api struct {
	m     *matrix
	mxid  id.UserID
	user  networkid.UserID // set for a ghost: one person on the Network
	owner bool             // acts as the Owner
}

var _ bridgev2.MatrixAPI = (*api)(nil)

func (a *api) GetMXID() id.UserID   { return a.mxid }
func (a *api) IsDoublePuppet() bool { return a.owner }

func (a *api) SendMessage(ctx context.Context, roomID id.RoomID, eventType event.Type, content *event.Content, extra *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	ref := a.m.newEventID()
	a.m.calls.hit("SendMessage " + eventType.Type)
	if key, ok := portalKeyFor(roomID); ok {
		ts := time.Now()
		if extra != nil && !extra.Timestamp.IsZero() {
			ts = extra.Timestamp
		}
		in := ingest{m: a.m, chat: string(key.ID), owner: a.owner}
		in.event(eventType, content, extra, ref, ts, nil)
	}
	return &mautrix.RespSendEvent{EventID: ref}, nil
}

func (a *api) SendState(ctx context.Context, roomID id.RoomID, eventType event.Type, stateKey string, content *event.Content, ts time.Time) (*mautrix.RespSendEvent, error) {
	// Only a Chat's name is kept. Members, avatars, topics and the rest are counted and dropped.
	a.m.calls.hit("SendState " + eventType.Type)
	if key, ok := portalKeyFor(roomID); ok && eventType == event.StateRoomName {
		if name, ok := content.Parsed.(*event.RoomNameEventContent); ok {
			a.m.st.EnsureChat(string(key.ID), string(key.Receiver), "")
			a.m.st.SetChatName(string(key.ID), name.Name)
			a.m.sink.ChatChanged(string(key.ID), "name")
		}
	}
	return &mautrix.RespSendEvent{EventID: a.m.newEventID()}, nil
}

func (a *api) CreateRoom(ctx context.Context, req *mautrix.ReqCreateRoom) (id.RoomID, error) {
	room := req.BeeperLocalRoomID
	key, ok := portalKeyFor(room)
	if !ok {
		// A room with no Chat behind it, such as the bridge's own space.
		a.m.calls.hit("CreateRoom with no Chat")
		return id.RoomID("!x" + hashID(req.Name, fmt.Sprint(time.Now().UnixNano())) + ":" + serverName), nil
	}
	kind := "group"
	if req.IsDirect {
		kind = "dm"
	}
	a.m.calls.hit("CreateRoom " + kind)
	name := req.Name
	for _, st := range req.InitialState {
		if st == nil || st.Type != event.StateRoomName {
			continue
		}
		if parsed, ok := st.Content.Parsed.(*event.RoomNameEventContent); ok && parsed.Name != "" {
			name = parsed.Name
		}
	}
	chat := string(key.ID)
	if err := a.m.st.EnsureChat(chat, string(key.Receiver), kind); err != nil {
		return "", err
	}
	if name != "" {
		a.m.st.SetChatName(chat, name)
	}
	a.m.sink.ChatChanged(chat, "created")
	a.m.progress()
	return room, nil
}

func (a *api) DeleteRoom(ctx context.Context, roomID id.RoomID, puppetsOnly bool) error {
	a.m.calls.hit("DeleteRoom")
	if key, ok := portalKeyFor(roomID); ok && !puppetsOnly {
		a.m.st.DeleteChat(string(key.ID))
		a.m.sink.ChatGone(string(key.ID))
	}
	return nil
}

// MarkRead records how far the Owner has read. Someone else's read receipt
// is counted and dropped: the program keeps no record of who read what.
func (a *api) MarkRead(ctx context.Context, roomID id.RoomID, eventID id.EventID, ts time.Time) error {
	key, ok := portalKeyFor(roomID)
	if !ok || !a.owner {
		a.m.calls.hit("MarkRead by someone else (dropped)")
		return nil
	}
	a.m.calls.hit("MarkRead by the Owner")
	chat := string(key.ID)
	// Messages from others that came after the one read stay unread.
	unread := 0
	if target, _ := a.m.st.MessageByRef(string(eventID)); target != nil && target.Chat == chat {
		unread, _ = a.m.st.UnreadAfter(chat, target.TS)
	}
	a.m.st.SetChatUnread(chat, unread)
	a.m.sink.ChatChanged(chat, "read")
	return nil
}

func (a *api) MarkUnread(ctx context.Context, roomID id.RoomID, unread bool) error {
	a.m.calls.hit("MarkUnread")
	if key, ok := portalKeyFor(roomID); ok {
		n := 0
		if unread {
			n = 1
		}
		a.m.st.SetChatUnread(string(key.ID), n)
		a.m.sink.ChatChanged(string(key.ID), "read")
	}
	return nil
}

func (a *api) MarkTyping(ctx context.Context, roomID id.RoomID, typingType bridgev2.TypingType, timeout time.Duration) error {
	a.m.calls.hit("MarkTyping (dropped)")
	return nil
}

func (a *api) TagRoom(ctx context.Context, roomID id.RoomID, tag event.RoomTag, isTagged bool) error {
	a.m.calls.hit("TagRoom")
	if key, ok := portalKeyFor(roomID); ok {
		value := ""
		if isTagged {
			value = string(tag)
		}
		a.m.st.SetChatTag(string(key.ID), value)
		a.m.sink.ChatChanged(string(key.ID), "tag")
	}
	return nil
}

func (a *api) MuteRoom(ctx context.Context, roomID id.RoomID, until time.Time) error {
	a.m.calls.hit("MuteRoom")
	if key, ok := portalKeyFor(roomID); ok {
		ms := int64(0)
		if !until.IsZero() {
			ms = until.UnixMilli()
		}
		a.m.st.SetChatMuted(string(key.ID), ms)
		a.m.sink.ChatChanged(string(key.ID), "mute")
	}
	return nil
}

func (a *api) SetDisplayName(ctx context.Context, name string) error {
	a.m.calls.hit("SetDisplayName")
	if a.user != "" {
		return a.m.st.SetContact(string(a.user), name)
	}
	return nil
}

func (a *api) SetAvatarURL(ctx context.Context, avatarURL id.ContentURIString) error {
	a.m.calls.hit("SetAvatarURL (dropped)")
	return nil
}

func (a *api) SetExtraProfileMeta(ctx context.Context, data any) error {
	a.m.calls.hit("SetExtraProfileMeta (dropped)")
	return nil
}

func (a *api) SetProfile(ctx context.Context, data any) error {
	a.m.calls.hit("SetProfile (dropped)")
	return nil
}

func (a *api) EnsureJoined(ctx context.Context, roomID id.RoomID, params ...bridgev2.EnsureJoinedParams) error {
	a.m.calls.hit("EnsureJoined (dropped)")
	return nil
}

func (a *api) EnsureInvited(ctx context.Context, roomID id.RoomID, userID id.UserID) error {
	a.m.calls.hit("EnsureInvited (dropped)")
	return nil
}

// GetEvent has nothing to read: the stand-in keeps no Matrix events. The
// connector asks for one when a reply needs its quoted text and when a
// caption is edited, and carries on without it.
func (a *api) GetEvent(ctx context.Context, roomID id.RoomID, eventID id.EventID) (*event.Event, error) {
	a.m.calls.hit("GetEvent (refused)")
	return nil, errors.New("no event store")
}

// ---------- files ----------

func (m *matrix) filesDir() (string, error) {
	dir := filepath.Join(m.dir, "files")
	return dir, store.EnsureDir(dir)
}

// localPath resolves a content URI to a file on disk, or "" when the bytes
// are still with the Network.
func (m *matrix) localPath(uri id.ContentURIString) string {
	parsed, err := uri.Parse()
	if err != nil || parsed.FileID == "" {
		return ""
	}
	switch parsed.FileID[0] {
	case 'u':
		return filepath.Join(m.dir, "files", filepath.Base(parsed.FileID))
	case 'o':
		if path, ok := m.outgoing.Load(parsed.FileID); ok {
			return path.(string)
		}
	}
	return ""
}

// offer registers a file the Owner is sending and returns the URI the
// connector will ask for.
func (m *matrix) offer(path string) (id.ContentURIString, func()) {
	fileID := fmt.Sprintf("o%d", m.counter.Add(1))
	m.outgoing.Store(fileID, path)
	return id.ContentURIString("mxc://" + serverName + "/" + fileID), func() { m.outgoing.Delete(fileID) }
}

func (a *api) DownloadMedia(ctx context.Context, uri id.ContentURIString, file *event.EncryptedFileInfo) ([]byte, error) {
	a.m.calls.hit("DownloadMedia")
	path := a.m.localPath(uri)
	if path == "" {
		return nil, errors.New("file is not stored here")
	}
	return os.ReadFile(path)
}

func (a *api) DownloadMediaToFile(ctx context.Context, uri id.ContentURIString, file *event.EncryptedFileInfo, writable bool, callback func(*os.File) error) error {
	a.m.calls.hit("DownloadMediaToFile")
	path := a.m.localPath(uri)
	if path == "" {
		return errors.New("file is not stored here")
	}
	src, err := os.Open(path)
	if err != nil {
		return err
	}
	defer src.Close()
	if !writable {
		return callback(src)
	}
	dir, err := a.m.filesDir()
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if _, err := io.Copy(tmp, src); err != nil {
		return err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return callback(tmp)
}

func (a *api) UploadMedia(ctx context.Context, roomID id.RoomID, data []byte, fileName, mimeType string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	a.m.calls.hit("UploadMedia")
	dir, err := a.m.filesDir()
	if err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(data)
	fileID := "u" + hex.EncodeToString(sum[:16])
	if err := os.WriteFile(filepath.Join(dir, fileID), data, 0o600); err != nil {
		return "", nil, err
	}
	return id.ContentURIString("mxc://" + serverName + "/" + fileID), nil, nil
}

func (a *api) UploadMediaStream(ctx context.Context, roomID id.RoomID, size int64, requireFile bool, cb bridgev2.FileStreamCallback) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	a.m.calls.hit("UploadMediaStream")
	dir, err := a.m.filesDir()
	if err != nil {
		return "", nil, err
	}
	tmp, err := os.CreateTemp(dir, "tmp-*")
	if err != nil {
		return "", nil, err
	}
	res, err := cb(tmp)
	tmp.Close()
	if err != nil {
		os.Remove(tmp.Name())
		return "", nil, err
	}
	source := tmp.Name()
	if res != nil && res.ReplacementFile != "" {
		os.Remove(tmp.Name())
		source = res.ReplacementFile
	}
	fileID := fmt.Sprintf("u%s", hashID(source, fmt.Sprint(time.Now().UnixNano())))
	dest := filepath.Join(dir, fileID)
	if err := os.Rename(source, dest); err != nil {
		os.Remove(source)
		return "", nil, err
	}
	os.Chmod(dest, 0o600)
	return id.ContentURIString("mxc://" + serverName + "/" + fileID), nil, nil
}
