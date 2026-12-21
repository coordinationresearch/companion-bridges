package bridge

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// tagClient is the fake connector's client with the connector's tag
// handling, as WhatsApp, Instagram, LinkedIn, X and Slack have. It keeps
// each tag it is handed and answers each with err.
type tagClient struct {
	*xClient
	mu   sync.Mutex
	tags []*bridgev2.MatrixRoomTag
	err  error
}

func (c *tagClient) HandleRoomTag(ctx context.Context, msg *bridgev2.MatrixRoomTag) error {
	c.conn.wrote("tag " + string(msg.Portal.ID))
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tags = append(c.tags, msg)
	return c.err
}

func (c *tagClient) handed() []*bridgev2.MatrixRoomTag {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*bridgev2.MatrixRoomTag(nil), c.tags...)
}

// waTagging is waSignedInWithChats with a client that handles tags.
func waTagging(t *testing.T) (*xHarness, *tagClient) {
	t.Helper()
	var client *tagClient
	h := startFake(t, "whatsapp", func(conn *xConn) Adapter {
		conn.wrap = func(c *xClient) bridgev2.NetworkAPI { client = &tagClient{xClient: c}; return client }
		return waFake{conn: conn}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	now := time.Now()
	h.message(xDMKey, "x-dm-1", xOther, textMessage("fixture from them"), now.Add(-3*time.Minute))
	h.message(xGroupKey, "x-g-1", xThird, textMessage("fixture in the group"), now.Add(-time.Minute))
	return h, client
}

func (h *xHarness) storedTag(chat string) string {
	h.t.Helper()
	c, err := h.session().st.GetChat(chat)
	if err != nil || c == nil {
		h.t.Fatalf("the stored Chat %s: %v %v", chat, c, err)
	}
	return c.Tag
}

// The store's pin is bridgev2's favourite tag, the one every connector
// reads as its pin (or star).
func TestTagPinnedIsBridgev2sFavourite(t *testing.T) {
	if store.TagPinned != string(event.RoomTagFavourite) {
		t.Errorf("store.TagPinned %q, bridgev2's %q", store.TagPinned, event.RoomTagFavourite)
	}
}

// A pin reaches the connector's tag handling once, as bridgev2 hands it
// the room tags account data, through the Chat's portal: the favourite tag
// to pin, no tags to unpin. The store then holds it.
func TestTagReachesTheConnectorOnce(t *testing.T) {
	h, client := waTagging(t)
	if res := h.ok("chats.tag", map[string]any{"chat": waDMChat, "key": "t1", "tag": store.TagPinned}); res["status"] != core.StatusDone {
		t.Fatalf("pin: %v", res)
	}
	got := client.handed()
	if len(got) != 1 {
		t.Fatalf("the connector was handed %d tags", len(got))
	}
	m := got[0]
	if m.Portal == nil || m.Portal.ID != xDM || m.Content == nil || len(m.Content.Tags) != 1 {
		t.Fatalf("the tag handed over: portal %v, content %+v", m.Portal, m.Content)
	}
	if _, ok := m.Content.Tags[event.RoomTagFavourite]; !ok {
		t.Errorf("the tag handed over is not the favourite: %+v", m.Content.Tags)
	}
	if m.Event == nil || m.Event.Type != event.AccountDataRoomTags || m.Event.RoomID != m.Portal.MXID {
		t.Errorf("the tag's event: %+v", m.Event)
	}
	if tag := h.storedTag(xDM); tag != store.TagPinned {
		t.Errorf("stored tag %q", tag)
	}

	// The same key again reaches nothing.
	if res := h.ok("chats.tag", map[string]any{"chat": waDMChat, "key": "t1", "tag": store.TagPinned}); res["status"] != core.StatusDone {
		t.Errorf("the key again: %v", res)
	}
	if n := len(client.handed()); n != 1 {
		t.Errorf("a key seen before reached the connector: %d tags", n)
	}

	// An unpin, in a group too.
	for _, chat := range []string{waDMChat, waGroupChat} {
		if res := h.ok("chats.tag", map[string]any{"chat": chat, "key": "u-" + chat, "tag": ""}); res["status"] != core.StatusDone {
			t.Fatalf("unpin %s: %v", chat, res)
		}
	}
	got = client.handed()
	if len(got) != 3 || len(got[1].Content.Tags) != 0 || len(got[2].Content.Tags) != 0 || got[2].Portal.ID != xGroup {
		t.Errorf("the unpins handed over: %v", got)
	}
	if tag := h.storedTag(xDM); tag != "" {
		t.Errorf("after the unpin: tag %q", tag)
	}
}

// Where the connector has no tag handling, as on Roam, the pin is
// Companion's own: it is stored and reaches no Network.
func TestTagWithoutAHandlerIsCompanionsOwn(t *testing.T) {
	h := waSignedInWithChats(t)
	before := len(h.conn.written())
	if res := h.ok("chats.tag", map[string]any{"chat": waDMChat, "key": "t1", "tag": store.TagPinned}); res["status"] != core.StatusDone {
		t.Fatalf("pin: %v", res)
	}
	if got := h.conn.written()[before:]; len(got) != 0 {
		t.Errorf("the pin reached the Network: %v", got)
	}
	if tag := h.storedTag(xDM); tag != store.TagPinned {
		t.Errorf("stored tag %q", tag)
	}
	ctx := context.Background()
	if err := h.session().Tag(ctx, xDM, "", func() error { return errors.New("fixture store failure") }); !core.IsNotSent(err) {
		t.Errorf("a pin of Companion's own the store failed: want a sure refusal, got %v", err)
	}
}

// A tag the connector fails stores nothing: unsure when the connector
// can't say, not_done when it says it is certain.
func TestTagTheConnectorFailedStoresNothing(t *testing.T) {
	h, client := waTagging(t)
	for key, c := range map[string]struct {
		err  error
		want string
	}{
		"f1": {errors.New("fixture failure"), core.StatusUnsure},
		"f2": {bridgev2.WrapErrorInStatus(errors.New("fixture refusal")).WithIsCertain(true), core.StatusNotDone},
	} {
		client.mu.Lock()
		client.err = c.err
		client.mu.Unlock()
		if res := h.ok("chats.tag", map[string]any{"chat": waDMChat, "key": key, "tag": store.TagPinned}); res["status"] != c.want {
			t.Errorf("%v answered %v, want %s", c.err, res, c.want)
		}
	}
	if tag := h.storedTag(xDM); tag != "" {
		t.Errorf("a failed pin was stored: %q", tag)
	}
}

// A tag in a Chat the account left reaches nothing and stores nothing.
func TestTagOfALeftChatReachesNothing(t *testing.T) {
	h, client := waTagging(t)
	st := h.session().st
	now := time.Now().UnixMilli()
	if _, err := st.MarkLeaving(xGroup, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ConfirmLeave(xGroup, now); err != nil {
		t.Fatal(err)
	}
	ran := false
	if err := h.session().Tag(context.Background(), xGroup, store.TagPinned, func() error { ran = true; return nil }); !core.IsNotSent(err) || ran {
		t.Errorf("a pin in a left Chat: want a sure refusal that stores nothing, got %v (stored: %v)", err, ran)
	}
	if n := len(client.handed()); n != 0 {
		t.Errorf("the connector was handed %d tags", n)
	}
}

// A leave still unsure lets a tag through the gate. When the Network's
// word that the leave went comes in a turn ahead of the tag's, the tag's
// own turn reads the mark again and reaches nothing.
// Where the pin is Companion's own (Roam), it is stored in the turn too.
func TestTagAfterALeaveConfirmedInAnEarlierTurnReachesNothing(t *testing.T) {
	h, client := waTagging(t)
	pinBehindAConfirmedLeave(t, h)
	if n := len(client.handed()); n != 0 {
		t.Errorf("the connector was handed %d tags", n)
	}
	pinBehindAConfirmedLeave(t, waSignedInWithChats(t))
}

func pinBehindAConfirmedLeave(t *testing.T, h *xHarness) {
	t.Helper()
	sess := h.session()
	st := sess.st
	ctx := context.Background()
	now := time.Now().UnixMilli()
	if _, err := st.MarkLeaving(xGroup, now); err != nil {
		t.Fatal(err)
	}
	held, release := make(chan struct{}), make(chan struct{})
	go sess.inTurn(sess.login(), sess.exactPortal(ctx, xGroupKey), func(context.Context, *bridgev2.Portal) error {
		close(held)
		<-release
		_, err := st.ConfirmLeave(xGroup, now)
		return err
	})
	<-held
	ran := false
	answer := make(chan error, 1)
	go func() { answer <- sess.Tag(ctx, xGroup, store.TagPinned, func() error { ran = true; return nil }) }()
	time.Sleep(100 * time.Millisecond)
	close(release)
	if err := <-answer; !core.IsNotSent(err) || ran {
		t.Errorf("a pin queued behind the leave's confirmation: want a sure refusal that stores nothing, got %v (stored: %v)", err, ran)
	}
}

// The tag is stored in the Chat's turn, right after the connector took it,
// so a change the Network reports in a later turn lands after it. A tag the
// connector took that the store then fails to record is unsure.
func TestTagStoresInTheChatsTurn(t *testing.T) {
	h, _ := waTagging(t)
	sess := h.session()
	ctx := context.Background()
	inTurn := false
	err := sess.Tag(ctx, xDM, store.TagPinned, func() error {
		done := make(chan struct{})
		go func() {
			login := sess.login()
			portal := sess.exactPortal(ctx, xDMKey)
			sess.inTurn(login, portal, func(context.Context, *bridgev2.Portal) error { return nil })
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(200 * time.Millisecond):
			inTurn = true
		}
		return nil
	})
	if err != nil || !inTurn {
		t.Errorf("the pin: %v, stored in the Chat's turn: %v", err, inTurn)
	}
	err = sess.Tag(ctx, xDM, "", func() error { return errors.New("fixture store failure") })
	if err == nil || core.IsNotSent(err) {
		t.Errorf("a pin the connector took and the store failed: want an unsure answer, got %v", err)
	}
}
