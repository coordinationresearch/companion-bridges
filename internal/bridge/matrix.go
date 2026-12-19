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

	"go.mau.fi/mautrix-whatsapp/pkg/connector"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	roamconn "github.com/coordinationresearch/companion-bridges/internal/roam/connector"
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
	// self returns the account's own user ID on the Network, or "" when it
	// is not known. May be nil.
	self    func() networkid.UserID
	percent atomic.Int64
	calls   tally
	notes   memberNotes
	// channels is set on a Network with channels besides groups (Slack): a
	// Chat bridgev2 types as neither one-to-one nor a group DM is marked a
	// channel, and the workspace's own space makes no Chat.
	channels bool
	// mentions is set on a Network whose messages say who they mention
	// (Slack): a message from someone else that mentions the account is
	// marked so.
	mentions bool
	// quotes is set on a Network whose connector sends a reply's quote only
	// when GetEvent gives it the message (LinkedIn).
	quotes bool
	// threads is set on a Network whose Chats keep replies in threads
	// (Slack): a reply that was not also sent to the Chat is kept out of
	// the Chat's unread, as on the Network.
	threads bool
	// emoji is set on a Network whose messages can hold :shortcodes: for
	// emoji (ShortcodeNetwork).
	emoji func(shortcode string) string
	// made holds when CreateRoom made each portal's room, by portal key,
	// until a write check sees bridgev2 record the room's ID (madeRoom).
	made sync.Map
	// requests holds each room's last known message request flag, by portal
	// key, as a bool (requestFlag).
	requests sync.Map
	// unseeded is set when seedRequests couldn't read bridgev2's portals:
	// a flag first seen then is told too, since it may be a change.
	unseeded atomic.Bool
}

// seedRequests keeps the message request flag of every portal bridgev2
// holds with a room, so the first change after the Session opens is told
// (requestFlag). A flag the stand-in already saw since bridgev2 started is
// newer, and stays.
func (m *matrix) seedRequests(ctx context.Context) {
	if m.br == nil {
		return
	}
	portals, err := m.br.DB.Portal.GetAllWithMXID(ctx)
	if err != nil {
		m.calls.hit("request seed failed")
		m.unseeded.Store(true)
		return
	}
	for _, p := range portals {
		m.requests.LoadOrStore(p.PortalKey, p.MessageRequest)
	}
}

// requestFlag records key's message request flag as bridgev2's bridge info
// gives it, and tells Companion when it changed, as when the Owner accepts a
// request on the Network's own site or a LinkedIn send accepted it: the
// Chat's writable, readable and sendable then read anew. A room whose flag
// was not known (no room made since) is recorded and not told, unless the
// seed failed: then it is told, since a reread costs Companion one chats.get
// and a missed change leaves a Chat shut.
func (m *matrix) requestFlag(key networkid.PortalKey, request bool) {
	old, known := m.requests.Swap(key, request)
	if (known && old.(bool) != request) || (!known && m.unseeded.Load()) {
		m.sink.ChatChanged(string(key.ID), "request")
	}
}

// madeRoomWindow is how long after CreateRoom a portal with no room ID yet
// still counts as having its room. bridgev2 records the ID as soon as
// CreateRoom returns; the window only bounds a record nothing cleared.
const madeRoomWindow = 30 * time.Second

// madeRoom reports whether CreateRoom made key's room a moment ago, before
// bridgev2 recorded the room's ID on the portal.
func (m *matrix) madeRoom(key networkid.PortalKey) bool {
	at, ok := m.made.Load(key)
	return ok && time.Since(at.(time.Time)) < madeRoomWindow
}

// roomRecorded forgets madeRoom's record once bridgev2 holds the room's ID.
func (m *matrix) roomRecorded(key networkid.PortalKey) { m.made.Delete(key) }

// memberNoteDelay is how long member changes in one Chat are gathered into
// one chat.changed event. bridgev2 reports a member list one person at a
// time, so a large group would otherwise send an event per member.
var memberNoteDelay = 300 * time.Millisecond

// memberNotes holds the Chats whose member change has not been announced yet.
type memberNotes struct {
	mu      sync.Mutex
	pending map[string]*time.Timer
}

// membersChanged announces a Chat's member change after memberNoteDelay,
// once for every change that arrives before then.
func (m *matrix) membersChanged(chat string) {
	m.notes.mu.Lock()
	defer m.notes.mu.Unlock()
	if m.notes.pending == nil {
		m.notes.pending = map[string]*time.Timer{}
	}
	if m.notes.pending[chat] != nil {
		return
	}
	m.notes.pending[chat] = time.AfterFunc(memberNoteDelay, func() { m.announceMembers(chat) })
}

func (m *matrix) announceMembers(chat string) {
	m.notes.mu.Lock()
	_, waiting := m.notes.pending[chat]
	delete(m.notes.pending, chat)
	m.notes.mu.Unlock()
	if waiting {
		m.sink.ChatChanged(chat, "members")
	}
}

// flushMembers announces every member change still waiting. Close calls it
// so none is lost, and tests call it so they need not wait.
func (m *matrix) flushMembers() {
	m.notes.mu.Lock()
	var chats []string
	for chat, timer := range m.notes.pending {
		timer.Stop()
		chats = append(chats, chat)
	}
	m.notes.mu.Unlock()
	for _, chat := range chats {
		m.announceMembers(chat)
	}
}

// memberFor turns the Matrix user ID bridgev2 uses for a member into a
// member of the Chat. The Owner's own ID and the ghost of the account's own
// user ID are both the account itself, and are stored as one member under
// the account's user ID. The bridge's bot is no member.
func (m *matrix) memberFor(mxid id.UserID) (store.Member, bool) {
	own := ""
	if m.self != nil {
		own = string(m.self())
	}
	if mxid == ownerMXID {
		// Without the account's ID there is nothing to name the member by.
		return store.Member{ID: own, Self: true}, own != ""
	}
	user, ok := m.ParseGhostMXID(mxid)
	if !ok || user == "" {
		return store.Member{}, false
	}
	if m.isOwn != nil && m.isOwn(user) {
		if own == "" {
			own = string(user)
		}
		return store.Member{ID: own, Self: true}, true
	}
	return store.Member{ID: string(user)}, true
}

// setMember records that one member joined or left a Chat. ts is when the
// Network made the change, or zero when it gave no time.
//
// The account joining a Chat with a leave mark is a return only when the
// join is newer than the mark (returnedAt), and then the return puts it
// back among the members; an older join, or one with no time, such as
// bridgev2 ensuring the account is in a room after a restart, changes
// nothing. The account leaving a Chat it was leaving is the Network taking
// a leave whose answer was lost.
func (m *matrix) setMember(chat string, mxid id.UserID, in bool, ts time.Time) {
	who, ok := m.memberFor(mxid)
	if !ok {
		return
	}
	if in && who.Self {
		state, _, err := m.st.LeaveMark(chat)
		if err != nil {
			m.calls.hit("member change not stored: leave mark unread")
			return
		}
		if state != store.LeaveNone {
			if !m.returnedAt(chat, millis(ts)) {
				m.calls.hit("account's join no newer than its leave (no return)")
			}
			return
		}
	}
	var changed bool
	var err error
	if in {
		changed, err = m.st.AddMember(chat, who)
	} else {
		changed, err = m.st.RemoveMember(chat, who)
	}
	if err != nil {
		m.calls.hit("member change not stored")
		return
	}
	if !in && who.Self && m.st.LeaveState(chat) == store.Leaving {
		// The leave's answer was lost, and this is the Network taking it, at
		// the time it gave, so a message sent after it brings the Chat back.
		at := millis(ts)
		if at == 0 {
			at = time.Now().UnixMilli()
		}
		m.confirmLeave(chat, at)
	}
	if changed {
		m.calls.hit("member change stored")
		m.membersChanged(chat)
	}
}

// millis is ts in milliseconds, and 0 for no time.
func millis(ts time.Time) int64 {
	if ts.IsZero() {
		return 0
	}
	return ts.UnixMilli()
}

// confirmLeave marks chat left after the Network reported the account out
// of it, by a member change or a delete, during a leave whose answer was
// lost. The Chat keeps its history but not the account as a member, and is
// announced gone once. at is when the account left, in milliseconds.
func (m *matrix) confirmLeave(chat string, at int64) {
	was, err := m.st.ConfirmLeave(chat, at)
	if err != nil {
		m.calls.hit("leave not stored")
		return
	}
	if was == store.Leaving {
		m.calls.hit("leave confirmed by the Network")
		m.sink.ChatGone(chat)
	}
}

// returnedAt is the one rule for the account coming back to a Chat with a
// leave mark: evidence from the Network at ts, in milliseconds, newer than
// the mark, a join of the account or a message newly stored. The mark goes
// and the account is back among the members, in one step (store.Return),
// and a Chat that was no longer listed is announced as created. A zero ts
// is never a return. It reports whether the Chat came back.
func (m *matrix) returnedAt(chat string, ts int64) bool {
	if ts <= 0 {
		return false
	}
	if state, _, err := m.st.LeaveMark(chat); err != nil || state == store.LeaveNone {
		return false
	}
	self, _ := m.memberFor(ownerMXID)
	was, err := m.st.Return(chat, self, ts)
	if err != nil || was == store.LeaveNone {
		return false
	}
	m.calls.hit("left Chat returned")
	if was == store.Left {
		m.sink.ChatChanged(chat, "created")
	} else {
		m.membersChanged(chat)
	}
	return true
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
	if mapped, code, ok := accountState(state); ok {
		m.sink.State(mapped, code)
	}
	return nil
}

// temporaryBanErrors holds the connectors' own error codes for a temporary
// ban. A connector reports one as bad credentials, the same state as a
// sign-in the Network ended. Each code here is a constant in a connector's
// source, compared whole and never passed on.
var temporaryBanErrors = map[status.BridgeStateErrorCode]bool{
	connector.WATemporaryBan: true,
	// Roam closed the socket as throttled (4003), after which its own app
	// stops reconnecting too.
	roamconn.ErrCodeThrottled: true,
}

// accountState maps a bridge state to an account state and one of core's
// fixed codes. The library's own error code and message are free text that
// can hold a number or an ID, so neither is passed on. ok is false for a
// state that describes the bridge and not an account.
func accountState(state *status.BridgeState) (mapped, code string, ok bool) {
	switch state.StateEvent {
	case status.StateConnecting:
		return core.StateConnecting, core.StateCodeNone, true
	case status.StateConnected, status.StateBackfilling:
		return core.StateConnected, core.StateCodeNone, true
	case status.StateTransientDisconnect:
		return core.StateReconnecting, core.StateCodeNetworkUnreachable, true
	case status.StateBadCredentials:
		if temporaryBanErrors[state.Error] {
			// The sign-in is still good, so this must not read as signed
			// out. bridgev2 retries only an unknown error, and the Network's
			// library does not reconnect after a ban, so nothing retries.
			return core.StateError, core.StateCodeTemporarilyBanned, true
		}
		return core.StateSignedOutByNetwork, core.StateCodeSignedOutByNetwork, true
	case status.StateUnknownError:
		if state.BlockAutoReconnect {
			// The connector says a retry cannot help, and bridgev2 makes none.
			return core.StateError, core.StateCodeStoppedByNetwork, true
		}
		return core.StateError, core.StateCodeInternal, true
	case status.StateLoggedOut:
		return core.StateSignedOut, core.StateCodeNone, true
	}
	// Starting, running and unconfigured describe the bridge, not an account.
	return "", "", false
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

// GetMembers answers with the members the store holds. bridgev2 compares a
// member list from the Network against this answer and reports only the
// difference, and it can only tell that someone left a Chat when the
// answer names them.
func (m *matrix) GetMembers(ctx context.Context, roomID id.RoomID) (map[id.UserID]*event.MemberEventContent, error) {
	m.calls.hit("GetMembers")
	out := map[id.UserID]*event.MemberEventContent{}
	key, ok := portalKeyFor(roomID)
	if !ok {
		return out, nil
	}
	members, err := m.st.Members(string(key.ID))
	if err != nil {
		return nil, err
	}
	for _, member := range members {
		mxid := ownerMXID
		if !member.Self {
			mxid = m.FormatGhostMXID(networkid.UserID(member.ID))
		}
		out[mxid] = &event.MemberEventContent{Membership: event.MembershipJoin}
	}
	return out, nil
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

// GenerateReactionEventID names a reaction. bridgev2's backfill passes a nil
// target when a reaction names a part the run does not hold. With no
// message to hash, the ID is a fresh one, so two such reactions never share
// an ID and the run of history is not lost to a nil dereference.
func (m *matrix) GenerateReactionEventID(roomID id.RoomID, targetMessage *database.Message, sender networkid.UserID, emojiID networkid.EmojiID) id.EventID {
	if targetMessage == nil {
		m.calls.hit("reaction ID with no target message")
		return m.newEventID()
	}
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
	// A forward run that bridgev2 does not mark read holds the Chat's newest
	// messages, some of them unread. They all count here, and the MarkRead
	// that bridgev2 sends next brings the count down to what the phone said.
	// Older history never counts.
	unread := req.Forward && req.MarkReadBy == ""
	in := ingest{m: m, chat: chat, quiet: true, countUnread: unread}
	// Messages first, so an edit or a reaction in the same run finds its
	// message in the store.
	later := make([]bool, len(req.Events))
	for i, evt := range req.Events {
		if later[i] = evt.Type == event.EventReaction || isEdit(evt.Type, &evt.Content); later[i] {
			continue
		}
		in.owner = evt.Sender == ownerMXID
		if err := in.event(evt.Type, &evt.Content, extraAt(i), ids[i], time.UnixMilli(evt.Timestamp), &batch); err != nil {
			return nil, err
		}
	}
	if err := m.st.EnsureChat(chat, string(key.Receiver), ""); err != nil {
		return nil, err
	}
	// Messages the Network sends in a run, as after a reconnect, bring back
	// a Chat with a leave mark when one sent after the mark is stored here
	// (returnedAt). Only messages this run stores count: newest is the latest
	// of those not stored before.
	var newest int64
	if state, _, _ := m.st.LeaveMark(chat); state != store.LeaveNone {
		for _, msg := range batch {
			if old, _ := m.st.GetMessage(chat, msg.ID, msg.Part); old == nil {
				newest = max(newest, msg.TS)
			}
		}
	}
	added, err := m.st.InsertMessages(batch, unread)
	if err != nil {
		return nil, err
	}
	m.calls.add("BatchSend messages stored", added)
	if added > 0 {
		m.returnedAt(chat, newest)
	}
	for i, evt := range req.Events {
		if !later[i] {
			continue
		}
		in.owner = evt.Sender == ownerMXID
		if err := in.event(evt.Type, &evt.Content, extraAt(i), ids[i], time.UnixMilli(evt.Timestamp), nil); err != nil {
			return nil, err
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

// KindUnsupported marks a message whose content the stand-in does not read.
// The row says that something arrived and holds none of it.
const KindUnsupported = "unsupported"

// KindPoll marks the start of a poll. Its text is the connector's own
// rendering of the question and the options. The votes are not kept.
const KindPoll = "poll"

// pollStartKey is the field the connector adds to a poll's start. With its
// extensible-events setting off, which is the default, a poll's start has
// the plain message type and only this field says what it is.
const pollStartKey = "org.matrix.msc3381.poll.start"

// isPollStart reports whether an event starts a poll, by its type or by the
// connector's field.
func isPollStart(evtType event.Type, content *event.Content) bool {
	if evtType == event.EventUnstablePollStart {
		return true
	}
	_, ok := content.Raw[pollStartKey]
	return ok
}

// isPollAnswer reports whether an event is a vote in a poll or a poll's end.
// The connector sends a vote with an empty message body, so the type is the
// only thing that tells it from a text message.
func isPollAnswer(evtType event.Type) bool {
	return evtType == event.EventUnstablePollResponse || evtType == event.EventUnstablePollEnd
}

func parse(evtType event.Type, content *event.Content) {
	if content.Parsed == nil && len(content.VeryRaw) > 0 {
		content.ParseRaw(evtType)
	}
}

// isEdit reports whether an event replaces an earlier message.
func isEdit(evtType event.Type, content *event.Content) bool {
	parse(evtType, content)
	parsed, ok := content.Parsed.(*event.MessageEventContent)
	return ok && parsed.RelatesTo.GetReplaceID() != ""
}

// ingest turns one Matrix-shaped event into store rows and Companion events.
type ingest struct {
	m           *matrix
	chat        string
	owner       bool // sent through the Owner's intent
	quiet       bool // history: store, but send no event per message
	countUnread bool // a new message from someone else adds to the Chat's unread count
}

func (in *ingest) fromMe(sender networkid.UserID) bool {
	return in.owner || (in.m.isOwn != nil && in.m.isOwn(sender))
}

// event stores what one event carries. It returns an error only when the
// store failed, so the caller can refuse the event and bridgev2 does not
// record as delivered a message that was lost. An event that carries nothing
// to store is counted and returns nil.
func (in *ingest) event(evtType event.Type, content *event.Content, extra *bridgev2.MatrixSendExtra, ref id.EventID, ts time.Time, batch *[]store.Message) error {
	m := in.m
	parse(evtType, content)
	var meta *database.Message
	if extra != nil {
		meta = extra.MessageMeta
	}
	if isPollAnswer(evtType) {
		// A vote is not a message: it makes no row, no unread count and no
		// event. The poll's own row stays as it arrived.
		m.calls.hit("poll vote dropped")
		return nil
	}
	poll := isPollStart(evtType, content)
	switch parsed := content.Parsed.(type) {
	case *event.MessageEventContent:
		if replaces := parsed.RelatesTo.GetReplaceID(); replaces != "" {
			edited := parsed
			if parsed.NewContent != nil {
				edited = parsed.NewContent
			}
			kind, text, html, file := convert(evtType, edited)
			text, html = m.withEmoji(text, html)
			if poll {
				kind = KindPoll
			}
			target, err := m.st.MessageByRef(string(replaces))
			if err != nil {
				return err
			}
			if target == nil && meta != nil {
				// The handle is not stored, but the connector names the
				// message, so look for it by its own ID.
				if target, err = m.st.GetMessage(in.chat, string(meta.ID), string(meta.PartID)); err != nil {
					return err
				}
			}
			if target != nil {
				// A removed message stays removed: an edit the Network reports
				// after it changes nothing and says nothing.
				changed, err := m.st.EditLiveMessageByID(target.Chat, target.ID, target.Part, text, html, ts.UnixMilli())
				if err != nil {
					return err
				}
				if !changed {
					m.calls.hit("edit dropped: message removed")
					return nil
				}
				if m.mentions {
					// The edit's new content names everyone the message
					// mentions now, so an edit can add a mention or take it away.
					if err := m.st.SetMentionsMe(target.Chat, target.ID, in.mentionsMe(edited, target.FromMe)); err != nil {
						return err
					}
				}
				m.calls.hit("edit applied")
				if !in.quiet {
					m.sink.MessageChanged(target.Chat, target.ID, target.Part)
				}
				return nil
			}
			if meta == nil {
				m.calls.hit("edit dropped: message not stored and not named")
				return nil
			}
			// The message itself never reached the store. Keep the edited
			// form as the message, so the Chat does not lose it. bridgev2
			// keeps the replaced event's ID as the message's handle and
			// later removes the message by it, so the row is stored under
			// that ID and not under this edit event's own.
			m.calls.hit("edit stored as a message")
			msg := in.message(meta, replaces, ts, kind, text, file)
			msg.HTML = html
			msg.EditedTS = ts.UnixMilli()
			msg.MentionsMe = in.mentionsMe(edited, msg.FromMe)
			msg.ThreadOnly = in.threadOnly(meta, edited)
			return in.insert(msg, ts)
		}
		if meta == nil {
			// A notice from the bridge itself, not a message from the Network.
			m.calls.hit("message dropped: no message ID from the connector")
			return nil
		}
		kind, text, html, file := convert(evtType, parsed)
		text, html = m.withEmoji(text, html)
		if poll {
			// The connector renders a poll's start as text: the question,
			// the options and a line that says to vote on the phone.
			kind = KindPoll
		}
		msg := in.message(meta, ref, ts, kind, text, file)
		msg.HTML = html
		msg.MentionsMe = in.mentionsMe(parsed, msg.FromMe)
		msg.ThreadOnly = in.threadOnly(meta, parsed)
		if batch != nil {
			*batch = append(*batch, msg)
			return nil
		}
		return in.insert(msg, ts)
	case *event.ReactionEventContent:
		target, err := m.st.MessageByRef(string(parsed.RelatesTo.EventID))
		if err != nil {
			return err
		}
		r := store.Reaction{Emoji: parsed.RelatesTo.Key, Ref: string(ref), TS: ts.UnixMilli(), FromMe: in.owner}
		messageID := ""
		if target != nil {
			messageID, r.Part = target.ID, target.Part
		}
		if extra != nil && extra.ReactionMeta != nil {
			// The connector names the message and the part of it the
			// reaction is on. When the Network names no part, bridgev2 fills
			// in the first one.
			meta := extra.ReactionMeta
			messageID, r.Part = string(meta.MessageID), string(meta.MessagePartID)
			r.Sender = string(meta.SenderID)
			r.FromMe = in.fromMe(meta.SenderID)
			if !meta.Timestamp.IsZero() {
				r.TS = meta.Timestamp.UnixMilli()
			}
		}
		if messageID == "" {
			m.calls.hit("reaction dropped: message not stored")
			return nil
		}
		if err := m.st.PutReaction(in.chat, messageID, r, false); err != nil {
			return err
		}
		m.calls.hit("reaction stored")
		if !in.quiet {
			m.sink.MessageChanged(in.chat, messageID, m.st.ReactionPart(in.chat, messageID, r.Part))
		}
		return nil
	case *event.RedactionEventContent:
		ref := string(parsed.Redacts)
		target, err := m.st.MessageByRef(ref)
		if err != nil {
			return err
		}
		if target != nil {
			if err := m.st.MarkGone(ref); err != nil {
				return err
			}
			m.calls.hit("message removed")
			m.sink.MessageGone(target.Chat, target.ID, target.Part)
			return nil
		}
		chat, message, part, err := m.st.RemoveReactionByRef(ref)
		if err != nil {
			return err
		}
		if message != "" {
			m.calls.hit("reaction removed")
			m.sink.MessageChanged(chat, message, m.st.ReactionPart(chat, message, part))
			return nil
		}
		m.calls.hit("removal dropped: target not stored")
		return nil
	default:
		if meta == nil {
			m.calls.hit("event dropped: content of a kind the stand-in does not read, and no message ID")
			return nil
		}
		// A poll, or anything else the Network sent as a message that the
		// stand-in cannot read. The row holds its kind and nothing guessed
		// from its content.
		m.calls.hit("message of an unsupported kind")
		msg := in.message(meta, ref, ts, KindUnsupported, "", nil)
		if batch != nil {
			*batch = append(*batch, msg)
			return nil
		}
		return in.insert(msg, ts)
	}
}

// mentionsMe reports whether a message from someone else mentions the
// account, on a Network whose messages say so: it names the account's own
// user, as the Owner or as the account's own ghost, which a user group the
// account is in also does, or the whole room, which @here, @channel and
// @everyone do. The account's own message never counts.
func (in *ingest) mentionsMe(c *event.MessageEventContent, fromMe bool) bool {
	m := in.m
	if !m.mentions || fromMe || c == nil || c.Mentions == nil {
		return false
	}
	if c.Mentions.Room {
		return true
	}
	for _, user := range c.Mentions.UserIDs {
		if user == ownerMXID {
			return true
		}
		if ghost, ok := m.ParseGhostMXID(user); ok && m.isOwn != nil && m.isOwn(ghost) {
			return true
		}
	}
	return false
}

// threadOnly reports whether a message is a reply kept in its thread, on a
// Network whose Chats have threads: it has a thread root and was not also
// sent to the Chat (Slack's "Also send to channel").
func (in *ingest) threadOnly(meta *database.Message, c *event.MessageEventContent) bool {
	return in.m.threads && meta != nil && meta.ThreadRoot != "" && (c == nil || !c.BeeperBroadcastOutsideThread)
}

// message builds the row for a message the connector named.
func (in *ingest) message(meta *database.Message, ref id.EventID, ts time.Time, kind, text string, file *store.File) store.Message {
	msg := store.Message{
		Chat: in.chat, ID: string(meta.ID), Part: string(meta.PartID), Ref: string(ref),
		Sender: string(meta.SenderID), FromMe: in.fromMe(meta.SenderID),
		TS: meta.Timestamp.UnixMilli(), Kind: kind, Text: text, File: file,
		ReplyTo: string(meta.ReplyTo.MessageID),
	}
	if meta.Timestamp.IsZero() {
		msg.TS = ts.UnixMilli()
	}
	return msg
}

// insert stores one message outside a history run. A part an edit took
// away and a later edit added again comes back, at the time ts.
func (in *ingest) insert(msg store.Message, ts time.Time) error {
	m := in.m
	if err := m.st.EnsureChat(in.chat, "", ""); err != nil {
		m.calls.hit("message refused: store error")
		return err
	}
	added, err := m.st.InsertMessages([]store.Message{msg}, in.countUnread)
	if err == nil && added == 0 {
		var restored bool
		if restored, err = m.st.RestorePart(msg, ts.UnixMilli()); err == nil && restored {
			m.calls.hit("removed part added again")
			if !in.quiet {
				m.sink.MessageChanged(msg.Chat, msg.ID, msg.Part)
			}
			return nil
		}
	}
	switch {
	case err != nil:
		m.calls.hit("message refused: store error")
		return err
	case added == 0:
		m.calls.hit("message already stored")
	default:
		m.calls.hit("message stored")
		m.returnedAt(in.chat, msg.TS)
		if !in.quiet {
			m.sink.MessageNew(msg)
		}
	}
	return nil
}

// convert reads what Companion needs out of a Matrix message body. html is
// the connector's formatted form of text, when it gave one: of the body, or
// of a file's caption. A location's text adds its coordinates, which its
// formatted form lacks, so a location has none.
func convert(evtType event.Type, c *event.MessageEventContent) (kind, text, html string, file *store.File) {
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
	formatted := ""
	if c.Format == event.FormatHTML {
		formatted = c.FormattedBody
	}
	if uri == "" {
		text = c.Body
		if kind == "location" {
			if c.GeoURI != "" {
				text = strings.TrimSpace(c.Body + "\n" + c.GeoURI)
			}
			return kind, text, "", nil
		}
		return kind, text, formatted, nil
	}
	file = &store.File{URI: uri, Name: c.GetFileName()}
	if c.Info != nil {
		file.Mime, file.Size = c.Info.MimeType, int64(c.Info.Size)
		file.Width, file.Height, file.Duration = c.Info.Width, c.Info.Height, c.Info.Duration
	}
	// GetCaption gives the body as the caption only when a file name
	// stands apart from it, and the formatted body then formats it.
	caption := c.GetCaption()
	if caption == "" {
		formatted = ""
	}
	return kind, caption, formatted, file
}

// ---------- the MatrixAPI stand-in ----------

type api struct {
	m     *matrix
	mxid  id.UserID
	user  networkid.UserID // set for a ghost: one person on the Network
	owner bool             // acts as the Owner
}

var _ bridgev2.ThreadReadingMatrixAPI = (*api)(nil)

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
		in := ingest{m: a.m, chat: string(key.ID), owner: a.owner, countUnread: true}
		// A store failure is returned, so bridgev2 does not record the
		// message as delivered and can hand it over again.
		if err := in.event(eventType, content, extra, ref, ts, nil); err != nil {
			return nil, err
		}
	}
	return &mautrix.RespSendEvent{EventID: ref}, nil
}

func (a *api) SendState(ctx context.Context, roomID id.RoomID, eventType event.Type, stateKey string, content *event.Content, ts time.Time) (*mautrix.RespSendEvent, error) {
	// A Chat's name, avatar and members are kept. Topics and the rest are counted and dropped.
	a.m.calls.hit("SendState " + eventType.Type)
	key, ok := portalKeyFor(roomID)
	switch {
	case !ok:
	case eventType == event.StateRoomName:
		// A name names a Chat that is stored and never makes one: bridgev2 can
		// send it for a Chat that was just deleted, as it can a member change.
		parse(eventType, content)
		if name, ok := content.Parsed.(*event.RoomNameEventContent); ok {
			if named, err := a.m.st.RenameChat(string(key.ID), name.Name); err == nil && named {
				a.m.sink.ChatChanged(string(key.ID), "name")
			} else if err == nil {
				a.m.calls.hit("name dropped: Chat not stored")
			}
		}
	case eventType == event.StateRoomAvatar:
		// The avatar is kept as the content URI the connector made, which
		// file.get fetches. Like a name, it never makes a Chat.
		parse(eventType, content)
		if avatar, ok := content.Parsed.(*event.RoomAvatarEventContent); ok {
			if stored, err := a.m.st.SetChatAvatar(string(key.ID), string(avatar.URL)); err == nil && stored {
				a.m.sink.ChatChanged(string(key.ID), "avatar")
			} else if err == nil {
				a.m.calls.hit("avatar dropped: Chat not stored")
			}
		}
	case eventType == event.StateBridge:
		// bridgev2 sends the room's bridge info again when its type or its
		// message request flag changes.
		parse(eventType, content)
		info, ok := content.Parsed.(*event.BridgeEventContent)
		if !ok {
			break
		}
		if a.m.channels {
			if c, err := a.m.st.GetChat(string(key.ID)); err == nil && c != nil && c.Channel != isChannel(info.BeeperRoomTypeV2) {
				a.m.st.MarkChannel(string(key.ID), isChannel(info.BeeperRoomTypeV2))
				a.m.sink.ChatChanged(string(key.ID), "kind")
			}
		}
		a.m.requestFlag(key, info.Channel.MessageRequest)
	case eventType == event.StateMember:
		// bridgev2 reports each member of a Chat it already made this way:
		// the state key is the member, and the membership says whether they
		// are in. It invites a person and then joins as them, so an invite
		// counts as being in.
		parse(eventType, content)
		// A member change never makes a Chat. bridgev2 can report one for a
		// Chat that was just deleted, and making the row here would bring the
		// Chat back with no kind and no name. The store drops such a change.
		if member, ok := content.Parsed.(*event.MemberEventContent); ok && stateKey != "" {
			switch member.Membership {
			case event.MembershipJoin, event.MembershipInvite:
				a.m.setMember(string(key.ID), id.UserID(stateKey), true, ts)
			case event.MembershipLeave, event.MembershipBan:
				a.m.setMember(string(key.ID), id.UserID(stateKey), false, ts)
			}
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
	if a.m.channels && req.CreationContent["type"] == event.RoomTypeSpace {
		// The workspace itself, which holds its Chats as a space, is no Chat.
		a.m.calls.hit("CreateRoom space (no Chat)")
		return room, nil
	}
	kind := "group"
	if req.IsDirect {
		kind = "dm"
	}
	a.m.calls.hit("CreateRoom " + kind)
	name, avatar, roomType := req.Name, "", ""
	request, bridged := false, false
	for _, st := range req.InitialState {
		if st == nil {
			continue
		}
		switch parsed := st.Content.Parsed.(type) {
		case *event.BridgeEventContent:
			if st.Type == event.StateBridge {
				roomType = parsed.BeeperRoomTypeV2
				request, bridged = parsed.Channel.MessageRequest, true
			}
		case *event.RoomNameEventContent:
			if st.Type == event.StateRoomName && parsed.Name != "" {
				name = parsed.Name
			}
		case *event.RoomAvatarEventContent:
			if st.Type == event.StateRoomAvatar {
				avatar = string(parsed.URL)
			}
		}
	}
	chat := string(key.ID)
	if err := a.m.st.EnsureChat(chat, string(key.Receiver), kind); err != nil {
		return "", err
	}
	// A room made again for a Chat with a leave mark is no return by
	// itself: bridgev2 gives no time for it, and makes one for an old event
	// as readily as for a new one. The account stays off the members until
	// evidence newer than the mark comes (returnedAt).
	state, _, err := a.m.st.LeaveMark(chat)
	marked := err != nil || state != store.LeaveNone
	if name != "" {
		a.m.st.SetChatName(chat, name)
	}
	if avatar != "" {
		a.m.st.SetChatAvatar(chat, avatar)
	}
	if a.m.channels {
		a.m.st.MarkChannel(chat, isChannel(roomType))
	}
	// bridgev2 hands over a new Chat's whole member list with the room.
	initial := req.BeeperInitialMembers
	if len(initial) == 0 {
		initial = req.Invite
	}
	var members []store.Member
	for _, mxid := range initial {
		if who, ok := a.m.memberFor(mxid); ok && !(marked && who.Self) {
			members = append(members, who)
		}
	}
	if len(members) > 0 {
		if _, err := a.m.st.SetMembers(chat, members); err != nil {
			return "", err
		}
	}
	// bridgev2 records the room's ID once this returns; until then the
	// write check reads the room from here.
	a.m.made.Store(key, time.Now())
	if bridged {
		// The new room's first bridge info seeds its request flag.
		a.m.requests.Store(key, request)
	}
	a.m.sink.ChatChanged(chat, "created")
	a.m.progress()
	return room, nil
}

// isChannel reports whether bridgev2's room type, as its bridge info gives
// it, is a channel's: neither one-to-one, a group DM nor a space.
func isChannel(roomType string) bool {
	return roomType == string(database.RoomTypeDefault)
}

// DeleteRoom deletes the Chat of a room bridgev2 deleted, and everything in
// it. A Chat the account left through chats.leave, or began to leave, keeps
// its history: the Network deleting it after a leave (X does) is the leave's
// echo, even when the leave's own answer was lost. It is marked left and
// announced gone once.
func (a *api) DeleteRoom(ctx context.Context, roomID id.RoomID, puppetsOnly bool) error {
	a.m.calls.hit("DeleteRoom")
	if key, ok := portalKeyFor(roomID); ok {
		// The room is gone, so is the request flag kept for it.
		a.m.requests.Delete(key)
	}
	if key, ok := portalKeyFor(roomID); ok && !puppetsOnly {
		chat := string(key.ID)
		if c, err := a.m.st.GetChat(chat); a.m.channels && err == nil && c == nil {
			// A room with no Chat, such as the workspace's space, goes unsaid.
			return nil
		}
		mark, _, err := a.m.st.LeaveMark(chat)
		if err != nil {
			// The mark that keeps a left Chat's history can't be read, so
			// the history stays.
			a.m.calls.hit("DeleteRoom with an unread leave mark (history kept)")
			return nil
		}
		if mark != store.LeaveNone {
			a.m.calls.hit("DeleteRoom of a left Chat (history kept)")
			a.m.confirmLeave(chat, time.Now().UnixMilli())
			return nil
		}
		a.m.st.DeleteChat(chat)
		a.m.sink.ChatGone(chat)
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
		// How far the account has read, from this device or another of its own.
		a.m.st.SetChatRead(chat, target.ID, target.TS)
	}
	a.m.st.SetChatUnread(chat, unread)
	a.m.sink.ChatChanged(chat, "read")
	return nil
}

// MarkThreadRead implements bridgev2.ThreadReadingMatrixAPI: a read of one
// thread (Slack's thread_marked) is counted and dropped. Without it bridgev2
// sends the thread's last read reply to MarkRead, which would move the
// Chat's read point to that reply: back, so the channel's newer messages
// read as unread again, or forward past messages still unread. A reply kept
// in its thread counts toward neither the Chat's unread nor its unread
// mentions (threadOnly), as on Slack, so a thread read has nothing of the
// Chat's to clear. A reply also sent to the Chat counts as any message does,
// and only a read of the Chat reads it.
func (a *api) MarkThreadRead(ctx context.Context, roomID id.RoomID, eventID id.EventID, ts time.Time, threadID id.EventID) error {
	a.m.calls.hit("MarkThreadRead (dropped)")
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

// MarkTyping passes on that someone else is typing in a stored Chat, or has
// stopped: bridgev2 calls it on that person's ghost, with timeout 0 for a
// stop and after the person's message arrives. Every kind counts as typing,
// recording a voice message too. The account's own typing, from its other
// devices, is dropped, and so is typing in a room with no stored Chat, such
// as a portal a typing notice made with no room.
func (a *api) MarkTyping(ctx context.Context, roomID id.RoomID, typingType bridgev2.TypingType, timeout time.Duration) error {
	key, ok := portalKeyFor(roomID)
	switch {
	case a.owner || a.user == "" || (a.m.isOwn != nil && a.m.isOwn(a.user)):
		a.m.calls.hit("MarkTyping by the account or the bot (dropped)")
		return nil
	case !ok:
		a.m.calls.hit("MarkTyping with no Chat (dropped)")
		return nil
	}
	chat := string(key.ID)
	if c, err := a.m.st.GetChat(chat); err != nil || c == nil {
		a.m.calls.hit("MarkTyping with no Chat (dropped)")
		return nil
	}
	a.m.calls.hit("MarkTyping")
	a.m.sink.Typing(chat, string(a.user), timeout > 0, timeout)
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
	if a.user == "" {
		return nil
	}
	// A Chat's answer carries its members' names, and a one-to-one Chat the
	// Network did not name takes its other member's, so each Chat the person
	// is in is told, as a member change is, once the changes settle.
	chats, err := a.m.st.RenameContact(string(a.user), name)
	for _, chat := range chats {
		a.m.membersChanged(chat)
	}
	return err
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

// EnsureJoined records the caller as a member of the Chat, which is what
// bridgev2 means by it. For a Chat that is not stored it records nothing.
// It carries no time, so for the account in a Chat with a leave mark it
// records nothing either: bridgev2 ensures the account is in a room before
// the first event it handles there since the program started, a receipt or
// the Network's delete of the Chat among them, which is no return.
func (a *api) EnsureJoined(ctx context.Context, roomID id.RoomID, params ...bridgev2.EnsureJoinedParams) error {
	a.m.calls.hit("EnsureJoined")
	if key, ok := portalKeyFor(roomID); ok {
		// No time: in a Chat with a leave mark it is no return (setMember).
		a.m.setMember(string(key.ID), a.mxid, true, time.Time{})
	}
	return nil
}

func (a *api) EnsureInvited(ctx context.Context, roomID id.RoomID, userID id.UserID) error {
	a.m.calls.hit("EnsureInvited (dropped)")
	return nil
}

// GetEvent has nothing to read: the stand-in keeps no Matrix events. The
// connector asks for one when a reply needs its quoted text and when a
// caption is edited, and carries on without it. LinkedIn's carries on by
// sending the reply as a plain message, so there the stored message answers
// as a text event.
func (a *api) GetEvent(ctx context.Context, roomID id.RoomID, eventID id.EventID) (*event.Event, error) {
	if a.m.quotes {
		key, ok := portalKeyFor(roomID)
		m, err := a.m.st.MessageByRef(string(eventID))
		if ok && err == nil && m != nil && m.Chat == string(key.ID) && !m.Gone {
			a.m.calls.hit("GetEvent")
			return &event.Event{Type: event.EventMessage, ID: eventID, RoomID: roomID, Timestamp: m.TS,
				Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: m.Text}}}, nil
		}
	}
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

// keptFile is the program's copy of a file the Owner sends: its path, the
// URI localPath resolves it by, and whether this send made it, so a send
// that fails takes back only a copy it made.
type keptFile struct {
	path, uri string
	fresh     bool
}

// drop removes a copy this send made, after the send failed.
func (k keptFile) drop() {
	if k.fresh && k.path != "" {
		os.Remove(k.path)
	}
}

// keep copies a file the Owner is sending into files, under the "u" ID of
// its bytes that localPath resolves, as UploadMedia keeps one the Network
// gave, so file.get serves his own photo as it does one he received. It
// streams the copy and its hash, and renames it over that ID, so a partial
// file left there before is replaced.
func (m *matrix) keep(path string) (keptFile, error) {
	dir, err := m.filesDir()
	if err != nil {
		return keptFile{}, err
	}
	src, err := os.Open(path)
	if err != nil {
		return keptFile{}, err
	}
	defer src.Close()
	tmp, err := os.CreateTemp(dir, "tmp-*")
	if err != nil {
		return keptFile{}, err
	}
	sum := sha256.New()
	_, err = io.Copy(io.MultiWriter(tmp, sum), src)
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp.Name())
		return keptFile{}, err
	}
	fileID := "u" + hex.EncodeToString(sum.Sum(nil)[:16])
	dest := filepath.Join(dir, fileID)
	_, before := os.Stat(dest)
	if err := os.Rename(tmp.Name(), dest); err != nil {
		os.Remove(tmp.Name())
		return keptFile{}, err
	}
	return keptFile{path: dest, uri: "mxc://" + serverName + "/" + fileID, fresh: before != nil}, nil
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
