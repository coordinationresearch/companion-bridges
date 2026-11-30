package bridge

import (
	"context"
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
