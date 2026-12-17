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

// muteClient is the fake connector's client with the connector's mute
// handling, as WhatsApp, Instagram, LinkedIn and X have. It keeps each mute
// it is handed and answers each with err.
type muteClient struct {
	*xClient
	mu    sync.Mutex
	mutes []*bridgev2.MatrixMute
	err   error
}

func (c *muteClient) HandleMute(ctx context.Context, msg *bridgev2.MatrixMute) error {
	c.conn.wrote("mute " + string(msg.Portal.ID))
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mutes = append(c.mutes, msg)
	return c.err
}

func (c *muteClient) handed() []*bridgev2.MatrixMute {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*bridgev2.MatrixMute(nil), c.mutes...)
}

// waMuting is waSignedInWithChats with a client that handles mutes.
func waMuting(t *testing.T) (*xHarness, *muteClient) {
	t.Helper()
	var client *muteClient
	h := startFake(t, "whatsapp", func(conn *xConn) Adapter {
		conn.wrap = func(c *xClient) bridgev2.NetworkAPI { client = &muteClient{xClient: c}; return client }
		return waFake{conn: conn}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	now := time.Now()
	h.message(xDMKey, "x-dm-1", xOther, textMessage("fixture from them"), now.Add(-3*time.Minute))
	h.message(xGroupKey, "x-g-1", xThird, textMessage("fixture in the group"), now.Add(-time.Minute))
	return h, client
}

func (h *xHarness) storedMute(chat string) int64 {
	h.t.Helper()
	c, err := h.session().st.GetChat(chat)
	if err != nil || c == nil {
		h.t.Fatalf("the stored Chat %s: %v %v", chat, c, err)
	}
	return c.MutedUntil
}

// The store keeps a mute with no end as the stand-in does when the Network
// reports one.
func TestMutedForeverIsBridgev2s(t *testing.T) {
	if store.MutedForever != event.MutedForever.UnixMilli() {
		t.Errorf("store.MutedForever %d, bridgev2's %d", store.MutedForever, event.MutedForever.UnixMilli())
	}
}

// A mute reaches the connector's mute handling once, as bridgev2 hands it
// the Beeper mute account data, through the Chat's portal: -1 as no end, 0
// as an unmute. The store then holds it, and bridgev2's own record of the
// account in the Chat says what the Network now holds, so a later change
// the Network reports reaches the store.
func TestMuteReachesTheConnectorOnce(t *testing.T) {
	h, client := waMuting(t)
	ctx := context.Background()
	if res := h.ok("chats.mute", map[string]any{"chat": waDMChat, "key": "m1", "until": -1}); res["status"] != core.StatusDone {
		t.Fatalf("mute: %v", res)
	}
	got := client.handed()
	if len(got) != 1 {
		t.Fatalf("the connector was handed %d mutes", len(got))
	}
	m := got[0]
	if m.Portal == nil || m.Portal.ID != xDM || m.Content == nil || m.Content.MutedUntil != -1 || m.Content.GetMutedUntilTime() != event.MutedForever {
		t.Errorf("the mute handed over: portal %v, content %+v", m.Portal, m.Content)
	}
	if m.Event == nil || m.Event.Type != event.AccountDataBeeperMute || m.Event.RoomID != m.Portal.MXID {
		t.Errorf("the mute's event: %+v", m.Event)
	}
	if mu := h.storedMute(xDM); mu != store.MutedForever {
		t.Errorf("stored muted_until %d", mu)
	}
	sess := h.session()
	login := sess.login()
	up, err := sess.br.DB.UserPortal.Get(ctx, login.UserLogin, m.Portal.PortalKey)
	if err != nil || up == nil || !up.MutedUntil.Equal(time.UnixMilli(event.MutedForever.UnixMilli())) {
		t.Errorf("bridgev2's record after the mute: %+v %v", up, err)
	}

	// The same key again reaches nothing.
	if res := h.ok("chats.mute", map[string]any{"chat": waDMChat, "key": "m1", "until": -1}); res["status"] != core.StatusDone {
		t.Errorf("the key again: %v", res)
	}
	if n := len(client.handed()); n != 1 {
		t.Errorf("a key seen before reached the connector: %d mutes", n)
	}

	// An unmute, in a group too.
	for _, chat := range []string{waDMChat, waGroupChat} {
		if res := h.ok("chats.mute", map[string]any{"chat": chat, "key": "u-" + chat, "until": 0}); res["status"] != core.StatusDone {
			t.Fatalf("unmute %s: %v", chat, res)
		}
	}
	got = client.handed()
	if len(got) != 3 || got[1].Content.IsMuted() || got[2].Content.IsMuted() || got[2].Portal.ID != xGroup {
		t.Errorf("the unmutes handed over: %v", got)
	}
	if mu := h.storedMute(xDM); mu != 0 {
		t.Errorf("after the unmute: muted_until %d", mu)
	}
	up, err = sess.br.DB.UserPortal.Get(ctx, login.UserLogin, m.Portal.PortalKey)
	if err != nil || up == nil || !up.MutedUntil.Equal(bridgev2.Unmuted) {
		t.Errorf("bridgev2's record after the unmute: %+v %v", up, err)
	}
}

// Where the connector has no mute handling, as on Slack and Roam, the mute
// is Companion's own: it is stored and reaches no Network.
func TestMuteWithoutAHandlerIsCompanionsOwn(t *testing.T) {
	h := waSignedInWithChats(t)
	before := len(h.conn.written())
	if res := h.ok("chats.mute", map[string]any{"chat": waDMChat, "key": "m1", "until": -1}); res["status"] != core.StatusDone {
		t.Fatalf("mute: %v", res)
	}
	if got := h.conn.written()[before:]; len(got) != 0 {
		t.Errorf("the mute reached the Network: %v", got)
	}
	if mu := h.storedMute(xDM); mu != store.MutedForever {
		t.Errorf("stored muted_until %d", mu)
	}
}

// A mute the connector fails stores nothing: unsure when the connector
// can't say, not_done when it says it is certain.
func TestMuteTheConnectorFailedStoresNothing(t *testing.T) {
	h, client := waMuting(t)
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
		if res := h.ok("chats.mute", map[string]any{"chat": waDMChat, "key": key, "until": -1}); res["status"] != c.want {
			t.Errorf("%v answered %v, want %s", c.err, res, c.want)
		}
	}
	if mu := h.storedMute(xDM); mu != 0 {
		t.Errorf("a failed mute was stored: %d", mu)
	}
}

// A mute in a Chat the account left reaches nothing and stores nothing.
func TestMuteOfALeftChatReachesNothing(t *testing.T) {
	h, client := waMuting(t)
	st := h.session().st
	now := time.Now().UnixMilli()
	if _, err := st.MarkLeaving(xGroup, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ConfirmLeave(xGroup, now); err != nil {
		t.Fatal(err)
	}
	ran := false
	if err := h.session().Mute(context.Background(), xGroup, -1, func() error { ran = true; return nil }); !core.IsNotSent(err) || ran {
		t.Errorf("a mute in a left Chat: want a sure refusal that stores nothing, got %v (stored: %v)", err, ran)
	}
	if n := len(client.handed()); n != 0 {
		t.Errorf("the connector was handed %d mutes", n)
	}
}

// The mute is stored in the Chat's turn, right after the connector took it,
// so a mute the Network reports in a later turn lands after it. Where the
// connector has none, a store that fails to record it is a sure refusal,
// since nothing else took it.
func TestMuteStoresInTheChatsTurn(t *testing.T) {
	h, client := waMuting(t)
	sess := h.session()
	ctx := context.Background()
	inTurn := false
	client.mu.Lock()
	client.err = nil
	client.mu.Unlock()
	err := sess.Mute(ctx, xDM, -1, func() error {
		// A turn of the same portal queued now would run only after this
		// one: try to take the turn and see that it waits.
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
		t.Errorf("the mute: %v, stored in the Chat's turn: %v", err, inTurn)
	}

	plain := waSignedInWithChats(t)
	if err := plain.session().Mute(ctx, xDM, -1, func() error { return errors.New("fixture store failure") }); !core.IsNotSent(err) {
		t.Errorf("a mute of Companion's own the store failed: want a sure refusal, got %v", err)
	}
}

// A mute the connector took that the store then fails to record is unsure,
// and bridgev2's record of the account in the Chat stays as it was, so the
// Network's next report of the mute differs from it and reaches the store.
func TestMuteTheStoreFailedLeavesBridgev2sRecord(t *testing.T) {
	h, client := waMuting(t)
	sess := h.session()
	ctx := context.Background()
	err := sess.Mute(ctx, xDM, -1, func() error { return errors.New("fixture store failure") })
	if err == nil || core.IsNotSent(err) {
		t.Errorf("want an unsure answer, got %v", err)
	}
	if n := len(client.handed()); n != 1 {
		t.Errorf("the connector was handed %d mutes", n)
	}
	login := sess.login()
	portal := sess.exactPortal(ctx, xDMKey)
	up, err := sess.br.DB.UserPortal.Get(ctx, login.UserLogin, portal.PortalKey)
	if err != nil || (up != nil && !up.MutedUntil.IsZero()) {
		t.Errorf("bridgev2's record took a mute the store didn't: %+v %v", up, err)
	}
}
