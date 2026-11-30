package bridge

import (
	"context"
	"sync"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// whileDelivering runs write as Slack's next message in the channel is
// announced, while bridgev2 is still delivering it: messages.db holds the
// message and Companion has heard of it, but bridgev2 has not yet recorded
// its own row for it. It fails the test when write answers before bridgev2
// finishes, and returns write's answer once it does.
func whileDelivering(t *testing.T, sess *Session, st *store.Store, sink *recSink, write func(m store.Message) error) error {
	t.Helper()
	done := make(chan error, 1)
	early := false
	var once sync.Once
	sink.mu.Lock()
	sink.onNew = func(m store.Message) {
		once.Do(func() {
			go func() { done <- write(m) }()
			select {
			case err := <-done:
				early = true
				done <- err
			case <-time.After(300 * time.Millisecond):
			}
		})
	}
	sink.mu.Unlock()
	slackChannelEvents(t, sess, st).message(slChannel+"-1700000000.000900", 9000, "", false, nil)
	err := <-done
	if early {
		t.Fatalf("the write answered %v while bridgev2 was still delivering the message", err)
	}
	return err
}

// A markRead with up_to sent as Companion hears of a new message waits for
// bridgev2 to finish delivering it, as bridgev2's own receipt queue did,
// and marks through it. Looked up any sooner, bridgev2 holds no record of
// the message yet, and the mark would be refused as one of kept history.
func TestMarkReadWaitsForTheMessageBeingDelivered(t *testing.T) {
	ctx := context.Background()
	sink := &recSink{}
	sess, conn, st := openSlackWith(t, sink)
	err := whileDelivering(t, sess, st, sink, func(m store.Message) error {
		return sess.MarkRead(ctx, slChannel, &m, true)
	})
	if err != nil {
		t.Fatalf("mark read through the new message: %v", err)
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if len(conn.reads) != 1 || conn.reads[0].ExactMessage == nil || conn.reads[0].ExactMessage.ID != slChannel+"-1700000000.000900" {
		t.Errorf("the Network got %+v", conn.reads)
	}
}

// A reply sent as Companion hears of the message it answers waits for
// bridgev2 to finish delivering that message, as a send through bridgev2's
// queue always did, and goes out as a reply. This is the path a WhatsApp or
// Instagram reply takes too.
func TestReplyWaitsForTheMessageBeingDelivered(t *testing.T) {
	ctx := context.Background()
	sink := &recSink{}
	sess, conn, st := openSlackWith(t, sink)
	conn.caps = &event.RoomFeatures{Reply: event.CapLevelFullySupported}
	err := whileDelivering(t, sess, st, sink, func(m store.Message) error {
		_, err := sess.Send(ctx, slChannel, core.Outgoing{Text: "invented", ReplyTo: &m})
		return err
	})
	if err != nil {
		t.Fatalf("reply to the new message: %v", err)
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if len(conn.msgs) != 1 || conn.msgs[0].ReplyTo == nil {
		t.Errorf("the Network got %+v", conn.msgs)
	}
}

// The program's marks read and sends in one Chat reach the Network one at a
// time, in turn with what the Network sends, as bridgev2 handles a portal's
// events. Two marks at once could otherwise finish out of order, and the
// older one would write its last read over the newer one's.
func TestMarksAndSendsInOneChatTakeTurns(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	msgs := slMessages(t, sess, st)
	conn.slow = 40 * time.Millisecond
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			m := msgs[slReply]
			if err := sess.MarkRead(ctx, slChannel, &m, true); err != nil {
				t.Errorf("mark read: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := sess.Send(ctx, slChannel, core.Outgoing{Text: "invented"}); err != nil {
				t.Errorf("send: %v", err)
			}
		}()
	}
	wg.Wait()
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if conn.overlaps != 0 {
		t.Errorf("%d writes reached the Network beside another", conn.overlaps)
	}
}

// A mark read goes only through the sign-in bridgev2 counts in the Chat, as
// its receipt handling does: in a channel this sign-in has no record of
// being in, such as a room an earlier sign-in shared, it is refused before
// the Network sees it, and the program records no such membership.
func TestMarkReadNeedsTheSignInInTheChat(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	msgs := slMessages(t, sess, st)
	login := sess.login()
	portal := sess.exactPortal(ctx, networkid.PortalKey{ID: slChannel})
	up, err := sess.br.DB.UserPortal.Get(ctx, login.UserLogin, portal.PortalKey)
	if err != nil || up == nil {
		t.Fatalf("the sign-in's record of the channel: %v %v", up, err)
	}
	if err := sess.br.DB.UserPortal.Delete(ctx, up); err != nil {
		t.Fatal(err)
	}
	root := msgs[slRoot]
	if err := sess.MarkRead(ctx, slChannel, &root, true); !core.IsNotSent(err) {
		t.Errorf("mark read in a channel the sign-in is not counted in: want a sure refusal, got %v", err)
	}
	if got := conn.seen(); len(got) != 0 {
		t.Errorf("the Network saw %v", got)
	}
	if up, err := sess.br.DB.UserPortal.Get(ctx, login.UserLogin, portal.PortalKey); err != nil || up != nil {
		t.Errorf("the mark made a record of the sign-in in the channel: %+v %v", up, err)
	}
}

// A reply whose target bridgev2 loses between the program's check and the
// send, as when Slack deletes it, goes out as a plain message, since the
// send has started. The send says it went under no thread, so the program
// does not store it as a thread reply.
func TestSlackReplyWhoseTargetWentSaysSo(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	conn.caps = &event.RoomFeatures{Thread: event.CapLevelFullySupported}
	msgs := slMessages(t, sess, st)
	conn.onCaps = func() {
		if err := sess.br.DB.Message.DeleteAllParts(ctx, "", slReply); err != nil {
			t.Error(err)
		}
		if err := sess.br.DB.Message.DeleteAllParts(ctx, "", slRoot); err != nil {
			t.Error(err)
		}
	}
	target := msgs[slReply]
	sent, err := sess.Send(ctx, slChannel, core.Outgoing{Text: "invented", ReplyTo: &target})
	if err != nil {
		t.Fatalf("the send had started: %v", err)
	}
	if !sent.NoReply || sent.ReplyTo != "" {
		t.Errorf("the send says it replied under %q (no reply: %v)", sent.ReplyTo, sent.NoReply)
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if len(conn.msgs) != 1 || conn.msgs[0].ThreadRoot != nil {
		t.Errorf("the Network got %+v", conn.msgs)
	}
}

// On a Network without threads, such as WhatsApp or Instagram, a reply whose
// target bridgev2 loses between the check and the send also goes out plain,
// and the send says so, so the program does not store it as a reply.
func TestReplyWhoseTargetWentSaysSoWithoutThreads(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	sess.mx.threads = false
	conn.caps = &event.RoomFeatures{Reply: event.CapLevelFullySupported}
	msgs := slMessages(t, sess, st)
	conn.onCaps = func() {
		if err := sess.br.DB.Message.DeleteAllParts(ctx, "", slRoot); err != nil {
			t.Error(err)
		}
	}
	target := msgs[slRoot]
	sent, err := sess.Send(ctx, slChannel, core.Outgoing{Text: "invented", ReplyTo: &target})
	if err != nil {
		t.Fatalf("the send had started: %v", err)
	}
	if !sent.NoReply || sent.ReplyTo != "" {
		t.Errorf("the send says it replied to %q (no reply: %v)", sent.ReplyTo, sent.NoReply)
	}
	conn.onCaps = nil
	other := msgs[slReply]
	sent, err = sess.Send(ctx, slChannel, core.Outgoing{Text: "invented", ReplyTo: &other})
	if err != nil || sent.NoReply {
		t.Errorf("a reply whose target stayed: %+v %v", sent, err)
	}
}
