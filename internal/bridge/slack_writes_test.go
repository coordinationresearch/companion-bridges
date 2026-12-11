package bridge

import (
	"context"
	"errors"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// A Chat whose stored key is not the one bridgev2 holds is shut: the store
// says the channel is the account's own (a receiver kept history filled in)
// while Slack sent it with none. bridgev2's lookup falls back from the one key
// to the other, so the check must name the exact key, and the write must go
// to that same portal and never make one under the stored key.
func TestSlackWritesNeedTheExactKey(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	if err := st.EnsureChat(slChannel, slAccount, ""); err != nil {
		t.Fatal(err)
	}
	if sess.CanWrite(slChannel) {
		t.Error("a Chat stored under a key Slack never sent is writable")
	}
	if _, err := sess.Send(ctx, slChannel, core.Outgoing{Text: "invented"}); !core.IsNotSent(err) {
		t.Errorf("send under the wrong key: want a sure refusal, got %v", err)
	}
	if got := conn.seen(); len(got) != 0 {
		t.Errorf("the Network saw %v", got)
	}
	if p, err := sess.br.DB.Portal.GetByKey(ctx, networkid.PortalKey{ID: slChannel, Receiver: slAccount}); err != nil || p != nil {
		t.Errorf("a portal was made under the stored key: %v %v", p, err)
	}
}

// Invented Slack message IDs in the connector's shape, "<TEAM>-<CHANNEL>-<ts>".
const (
	slRoot  = slChannel + "-1700000000.000100"
	slReply = slChannel + "-1700000000.000200"
	slInDM  = slOtherDM + "-1700000000.000300"
)

// slMessages gives bridgev2 a record of a thread in the channel, its first
// message and one reply, and of a message in the DM with someone else, as
// the Network would have sent them, and stores the same in messages.db.
func slMessages(t *testing.T, sess *Session, st *store.Store) map[string]store.Message {
	t.Helper()
	ctx := context.Background()
	channel := networkid.PortalKey{ID: slChannel}
	dm := networkid.PortalKey{ID: slOtherDM, Receiver: slAccount}
	rows := []struct {
		room networkid.PortalKey
		id   networkid.MessageID
		root networkid.MessageID
		ts   int64
	}{
		{channel, slRoot, "", 1000},
		{channel, slReply, slRoot, 2000},
		{dm, slInDM, "", 3000},
	}
	// bridgev2 keeps a sender as a Ghost: the other person's messages, and
	// the reactions the fixture connector gives as liAccount's.
	for _, user := range []networkid.UserID{slOther, liAccount} {
		if _, err := sess.br.GetGhostByID(ctx, user); err != nil {
			t.Fatal(err)
		}
	}
	out := map[string]store.Message{}
	for _, r := range rows {
		ref := id.EventID("$" + string(r.id))
		if err := sess.br.DB.Message.Insert(ctx, &database.Message{ID: r.id, MXID: ref, Room: r.room, SenderID: slOther, Timestamp: time.UnixMilli(r.ts), ThreadRoot: r.root}); err != nil {
			t.Fatal(err)
		}
		m := store.Message{Chat: string(r.room.ID), ID: string(r.id), Ref: string(ref), Sender: slOther, TS: r.ts, Kind: "text", Text: "invented", ReplyTo: string(r.root)}
		if _, err := st.InsertMessages([]store.Message{m}, false); err != nil {
			t.Fatal(err)
		}
		out[string(r.id)] = m
	}
	return out
}

// A reply goes out only when bridgev2 holds its target in the same Chat.
// bridgev2 sends a reply whose target it can't find as a plain message, and
// on Slack that posts to the channel what was meant for a thread. A message
// kept history brought back, which this sign-in's bridge never saw, and a
// message of another Chat are refused before anything reaches the Network.
func TestSlackReplyNeedsItsTarget(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	msgs := slMessages(t, sess, st)
	kept := store.Message{Chat: slChannel, ID: slChannel + "-1600000000.000100", Ref: "$kept-from-an-earlier-sign-in", Sender: slOther, TS: 500, Kind: "text", Text: "invented"}
	if _, err := st.InsertMessages([]store.Message{kept}, false); err != nil {
		t.Fatal(err)
	}
	elsewhere := msgs[slInDM]
	for name, target := range map[string]store.Message{"kept history": kept, "another Chat": elsewhere} {
		if _, err := sess.Send(ctx, slChannel, core.Outgoing{Text: "invented", ReplyTo: &target}); !core.IsNotSent(err) {
			t.Errorf("a reply to a message of %s: want a sure refusal, got %v", name, err)
		}
	}
	if got := conn.seen(); len(got) != 0 {
		t.Fatalf("refused replies reached the Network: %v", got)
	}
}

// A reply to a thread's reply goes under the thread's first message, as
// Slack posts it, and the send says so: the outgoing row's reply_to is the
// root, as a thread reply that came in from Slack would be stored.
func TestSlackReplyNamesTheThreadRoot(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	conn.caps = &event.RoomFeatures{Thread: event.CapLevelFullySupported}
	msgs := slMessages(t, sess, st)
	for _, target := range []string{slRoot, slReply} {
		m := msgs[target]
		sent, err := sess.Send(ctx, slChannel, core.Outgoing{Text: "invented", ReplyTo: &m})
		if err != nil {
			t.Fatalf("reply to %s: %v", target, err)
		}
		if sent.ReplyTo != slRoot {
			t.Errorf("reply to %s: the send says it replied to %q, want the root %q", target, sent.ReplyTo, slRoot)
		}
		conn.mu.Lock()
		got := conn.msgs[len(conn.msgs)-1]
		conn.mu.Unlock()
		if got.ThreadRoot == nil || (got.ThreadRoot.ID != slRoot && got.ThreadRoot.ThreadRoot != slRoot) {
			t.Errorf("reply to %s: the Network got thread root %+v", target, got.ThreadRoot)
		}
	}
}

// A mark read through a cutoff names a message bridgev2 holds in the same
// Chat, and the receipt carries that message and its time. With no record of
// the cutoff, bridgev2 would read the receipt's own time as how far to mark,
// and Slack would mark its newest message before now, past the cutoff, so a
// message kept history brought back, or one of another Chat, is refused.
// Marking the whole Chat (no cutoff) still goes when the newest stored
// message is one this sign-in's bridge never saw.
func TestSlackMarkReadHonoursTheCutoff(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	msgs := slMessages(t, sess, st)
	kept := store.Message{Chat: slChannel, ID: slChannel + "-1600000000.000100", Ref: "$kept-from-an-earlier-sign-in", Sender: slOther, TS: 500, Kind: "text", Text: "invented"}
	if _, err := st.InsertMessages([]store.Message{kept}, false); err != nil {
		t.Fatal(err)
	}
	elsewhere := msgs[slInDM]
	for name, target := range map[string]store.Message{"kept history": kept, "another Chat": elsewhere} {
		if err := sess.MarkRead(ctx, slChannel, &target, true); !core.IsNotSent(err) {
			t.Errorf("a mark through a message of %s: want a sure refusal, got %v", name, err)
		}
	}
	if got := conn.seen(); len(got) != 0 {
		t.Fatalf("refused marks reached the Network: %v", got)
	}
	root := msgs[slRoot]
	if err := sess.MarkRead(ctx, slChannel, &root, true); err != nil {
		t.Fatalf("a mark through a message the bridge holds: %v", err)
	}
	conn.mu.Lock()
	got := conn.reads[len(conn.reads)-1]
	conn.mu.Unlock()
	if got.ExactMessage == nil || got.ExactMessage.ID != slRoot || !got.ReadUpTo.Equal(time.UnixMilli(1000)) {
		t.Errorf("the Network got %+v, up to %v", got.ExactMessage, got.ReadUpTo)
	}
	if err := sess.MarkRead(ctx, slChannel, &kept, false); err != nil {
		t.Errorf("a mark of the whole Chat: %v", err)
	}
}

// Slack's refusal of a mark read comes back from MarkRead, so the program
// leaves the Chat's unread as it is. bridgev2's receipt path logs the
// connector's error and answers success.
func TestSlackMarkReadReportsTheNetworksRefusal(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	msgs := slMessages(t, sess, st)
	conn.readErr = errors.New("invented: not_in_channel")
	root := msgs[slRoot]
	if err := sess.MarkRead(ctx, slChannel, &root, true); err == nil {
		t.Fatal("a mark read Slack refused answered success")
	}
	if got := conn.seen(); len(got) != 1 || got[0] != "read" {
		t.Errorf("the Network saw %v", got)
	}
}

// Slack keeps every reaction the account adds to a message, so the Session
// says so, and each reaction comes back with its own bridge handle: an
// unreact names the one it took back, and the other stays.
func TestSlackKeepsSeveralReactions(t *testing.T) {
	ctx := context.Background()
	sess, _, st := openSlack(t)
	if !sess.KeepsSeveralReactions() {
		t.Error("Slack keeps one reaction per person")
	}
	for _, ad := range []Adapter{WhatsApp{}, NewInstagram(), LinkedIn{}, X{}} {
		if (&Session{ad: ad}).KeepsSeveralReactions() {
			t.Errorf("%s keeps several reactions", ad.Name())
		}
	}
	root := slMessages(t, sess, st)[slRoot]
	var refs []string
	for _, emoji := range []string{"+", "!"} {
		ref, err := sess.React(ctx, slChannel, root, emoji)
		if err != nil || ref == "" {
			t.Fatalf("react %s: %q %v", emoji, ref, err)
		}
		refs = append(refs, ref)
	}
	if refs[0] == refs[1] {
		t.Fatalf("two reactions share a handle: %v", refs)
	}
	took, err := sess.Unreact(ctx, slChannel, root, "")
	if err != nil || (took != refs[0] && took != refs[1]) {
		t.Fatalf("unreact took back %q, %v; the reactions were %v", took, err, refs)
	}
	left, err := sess.br.DB.Reaction.GetAllToMessage(ctx, "", slRoot)
	if err != nil || len(left) != 1 || string(left[0].MXID) == took {
		t.Errorf("bridgev2 keeps %+v after taking back %s", left, took)
	}
}

// History for a Chat kept history brought back, which Slack hasn't sent this
// sign-in yet, still loads: messages.page with older asks Slack for the
// Chat's info as this sign-in sees it, and makes its room from that answer
// under the key Slack gives it. The store row alone opens nothing: Slack
// refuses a channel the account is not in, a stored key Slack would not give
// is refused, and until a read asks, writes stay shut.
func TestSlackHistoryReadsAChatKeptHistoryBroughtBack(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	login := sess.login()
	group := database.RoomTypeGroupDM
	conn.chatType = &group
	if err := st.EnsureChat(slGroupDM, slAccount, "group"); err != nil {
		t.Fatal(err)
	}
	if sess.CanWrite(slGroupDM) {
		t.Fatal("a Chat only kept history holds is writable")
	}
	conn.chatErr = errors.New("invented: user not in channel")
	if _, err := sess.historyPortal(ctx, login, slGroupDM); err == nil {
		t.Error("a Chat Slack refused got a room")
	}
	conn.chatErr = nil
	portal, err := sess.historyPortal(ctx, login, slGroupDM)
	if err != nil || portal == nil || portal.MXID == "" || portal.PortalKey != (networkid.PortalKey{ID: slGroupDM, Receiver: slAccount}) {
		t.Fatalf("history for a group DM Slack confirmed: %v %v", portal, err)
	}
	if !sess.CanWrite(slGroupDM) {
		t.Error("a Chat Slack confirmed to this sign-in is not writable")
	}

	// A channel stored with a receiver: Slack keys channels with none.
	const keptChannel = slTeam + "-C0KEPT"
	if err := st.EnsureChat(keptChannel, slAccount, "group"); err != nil {
		t.Fatal(err)
	}
	channel := database.RoomTypeDefault
	conn.chatType = &channel
	if _, err := sess.historyPortal(ctx, login, keptChannel); err == nil {
		t.Error("a Chat stored under a key Slack would not give got a room")
	}
	for _, receiver := range []networkid.UserLoginID{slAccount, ""} {
		if p, err := sess.br.DB.Portal.GetByKey(ctx, networkid.PortalKey{ID: keptChannel, Receiver: receiver}); err != nil || p != nil {
			t.Errorf("a portal was made for the refused channel: %v %v", p, err)
		}
	}
	if got := conn.seen(); len(got) != 0 {
		t.Errorf("a history read wrote to the Network: %v", got)
	}
}

// A Chat kept history brought back under another workspace's key gets no
// room, though its channel is one Slack would answer for: the connector
// asks Slack about the channel alone and posts to it under any team, so
// the team must be this sign-in's own.
func TestSlackHistoryRefusesAnotherWorkspacesChat(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	channel := database.RoomTypeDefault
	conn.chatType = &channel
	const elsewhere = "T0ELSEWHERE-C0INVENTED"
	if err := st.EnsureChat(elsewhere, "", "group"); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.historyPortal(ctx, sess.login(), elsewhere); err == nil {
		t.Error("a Chat of another workspace got a room")
	}
	if p, err := sess.br.DB.Portal.GetByKey(ctx, networkid.PortalKey{ID: elsewhere}); err != nil || p != nil {
		t.Errorf("a portal was made for another workspace's Chat: %v %v", p, err)
	}
	if sess.CanWrite(elsewhere) {
		t.Error("a Chat of another workspace is writable")
	}
}

// Whether the account is in a channel kept history brought back comes from
// Slack's answer now, not the connector's copy of it, which it keeps for an
// hour and does not drop when the account leaves: a channel the account
// left gets no room, and stays shut to writes.
func TestSlackHistoryAsksSlackAfreshWhetherTheAccountIsIn(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	channel := database.RoomTypeDefault
	conn.chatType = &channel
	conn.left = true
	const kept = slTeam + "-C0KEPT"
	if err := st.EnsureChat(kept, "", "group"); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.historyPortal(ctx, sess.login(), kept); err == nil {
		t.Error("a channel the account left got a room")
	}
	if conn.asked != 1 {
		t.Errorf("Slack was asked %d times", conn.asked)
	}
	if sess.CanWrite(kept) {
		t.Error("a channel the account left is writable")
	}
	conn.left = false
	if p, err := sess.historyPortal(ctx, sess.login(), kept); err != nil || p == nil || p.MXID == "" {
		t.Fatalf("a channel the account is in: %v %v", p, err)
	}
	if !sess.CanWrite(kept) {
		t.Error("a channel Slack confirmed is not writable")
	}
}

// A reaction the store kept before it recorded reactions' bridge handles,
// with none, is still taken back from the store when an unreact takes it
// back on Slack: the Session gives the stored reaction the handle of the
// one it took back, by its emoji, and every other reaction stays.
func TestSlackUnreactFindsAReactionStoredWithoutItsHandle(t *testing.T) {
	ctx := context.Background()
	sess, _, st := openSlack(t)
	root := slMessages(t, sess, st)[slRoot]
	refs := map[string]string{}
	for _, emoji := range []string{"+", "!"} {
		ref, err := sess.React(ctx, slChannel, root, emoji)
		if err != nil {
			t.Fatalf("react %s: %v", emoji, err)
		}
		refs[emoji] = ref
	}
	// "+" went in before handles were kept, "!" after.
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(st.PutReaction(slChannel, slRoot, store.Reaction{Sender: slAccount, Emoji: "+", FromMe: true, TS: 1}, false))
	must(st.PutReaction(slChannel, slRoot, store.Reaction{Sender: slAccount, Emoji: "!", FromMe: true, TS: 2, Ref: refs["!"]}, false))
	for range refs {
		took, err := sess.Unreact(ctx, slChannel, root, "")
		if err != nil {
			t.Fatalf("unreact: %v", err)
		}
		chat, msg, _, err := st.RemoveReactionByRef(took)
		if err != nil || chat != slChannel || msg != slRoot {
			t.Fatalf("the store holds no reaction under %q: %q %q %v", took, chat, msg, err)
		}
	}
	m, err := st.GetMessage(slChannel, slRoot, "")
	if err != nil || m == nil || len(m.Reactions) != 0 {
		t.Errorf("the store keeps %+v", m)
	}
}

// bridgev2 keeps a Slack reaction under Slack's shortcode, so a stored
// emoji names the reaction whose shortcode it has, and no other.
func TestSlackSameReactionReadsTheShortcode(t *testing.T) {
	thumbs := &database.Reaction{EmojiID: "+1"}
	if !(Slack{}).SameReaction("👍", thumbs) {
		t.Error("👍 is not Slack's +1")
	}
	if (Slack{}).SameReaction("🎉", thumbs) || (Slack{}).SameReaction("not an emoji", thumbs) {
		t.Error("another emoji names Slack's +1")
	}
}

// A Chat Slack sends for the first time is writable when Companion hears of
// it: chat.changed with reason created reads CanWrite while bridgev2 is
// still making the Chat's room, before it records the room's ID.
func TestSlackNewChatIsWritableWhenAnnounced(t *testing.T) {
	ctx := context.Background()
	sink := &recSink{}
	sess, _, _ := openSlackWith(t, sink)
	const fresh = slTeam + "-C0FRESH"
	var announced, writable bool
	sink.mu.Lock()
	sink.onChat = func(chat, reason string) {
		if chat == fresh && reason == "created" {
			announced, writable = true, sess.CanWrite(chat)
		}
	}
	sink.mu.Unlock()
	portal, err := sess.br.GetPortalByKey(ctx, networkid.PortalKey{ID: fresh})
	if err != nil {
		t.Fatal(err)
	}
	portal.RoomType, portal.Name = database.RoomTypeDefault, "invented-fresh"
	if err := portal.CreateMatrixRoom(ctx, sess.login(), nil); err != nil {
		t.Fatal(err)
	}
	if !announced || !writable {
		t.Errorf("the new channel was announced %v, writable %v", announced, writable)
	}
	if !sess.CanWrite(fresh) {
		t.Error("the new channel is not writable once made")
	}
	if err := portal.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if sess.CanWrite(fresh) {
		t.Error("a deleted channel is writable")
	}
}
