package bridge

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

const fixtureSentence = "FIXTURE call me at 555-0100 tomorrow, this is a whole message"

// keyClient records the reaction keys that reach X's connector and every
// message request bridgev2 asks it to accept. Its Chats take message
// requests, as mautrix-twitter's capabilities say.
type keyClient struct {
	*xClient
	mu      sync.Mutex
	keys    []string
	accepts []string
}

func (c *keyClient) PreHandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	c.mu.Lock()
	c.keys = append(c.keys, msg.Content.RelatesTo.Key)
	c.mu.Unlock()
	return c.xClient.PreHandleMatrixReaction(ctx, msg)
}

func (c *keyClient) GetCapabilities(ctx context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	f := c.xClient.GetCapabilities(ctx, portal)
	f.MessageRequest = &event.MessageRequestFeatures{AcceptWithButton: event.CapLevelFullySupported}
	return f
}

func (c *keyClient) HandleMatrixAcceptMessageRequest(ctx context.Context, msg *bridgev2.MatrixAcceptMessageRequest) error {
	c.mu.Lock()
	c.accepts = append(c.accepts, string(msg.Portal.ID))
	c.mu.Unlock()
	return nil
}

func (c *keyClient) seen() (keys, accepts []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.keys...), append([]string(nil), c.accepts...)
}

func recordKeys(h *xHarness) *keyClient {
	h.conn.mu.Lock()
	login := h.conn.login
	h.conn.mu.Unlock()
	kc := &keyClient{xClient: login.Client.(*xClient)}
	login.Client = kc
	return kc
}

func reactionEvent(sess *Session, room id.RoomID, target id.EventID, key string) *event.Event {
	return &event.Event{Type: event.EventReaction, ID: sess.mx.newEventID(), RoomID: room, Sender: ownerMXID, Timestamp: time.Now().UnixMilli(),
		Content: event.Content{Parsed: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: target, Key: key}}}}
}

func markMessageRequest(t *testing.T, br *bridgev2.Bridge, key networkid.PortalKey) {
	t.Helper()
	ctx := context.Background()
	portal, err := br.GetPortalByKey(ctx, key)
	if err != nil || portal == nil {
		t.Fatalf("portal %v: %v", key, err)
	}
	portal.MessageRequest = true
	if err := portal.Save(ctx); err != nil {
		t.Fatal(err)
	}
}

// On X a reaction is one emoji: a sentence in its place is refused as
// bad_request by core, and by deliver on the account's own message, and
// never reaches the connector.
func TestXReactionIsOneEmoji(t *testing.T) {
	h := xSignedInWithChats(t)
	kc := recordKeys(h)
	if _, code := h.call("react", map[string]any{"chat": xDMChat, "key": "x-text", "message": "x-dm-2", "emoji": fixtureSentence}); code != protocol.CodeBadRequest {
		t.Errorf("react with a sentence answered %q, want %s", code, protocol.CodeBadRequest)
	}
	sess := h.session()
	mine, _ := sess.st.FirstPart(xDM, "x-dm-2")
	if mine == nil {
		t.Fatal("the account's message is not stored")
	}
	if err := sess.deliver(context.Background(), sess.login(), reactionEvent(sess, roomIDFor(xDMKey), id.EventID(mine.Ref), fixtureSentence)); !core.IsNotSent(err) {
		t.Errorf("deliver of a sentence as a reaction: want a sure refusal, got %v", err)
	}
	if keys, _ := kc.seen(); len(keys) != 0 {
		t.Errorf("the connector saw reaction keys %q", keys)
	}
	if st := h.ok("react", map[string]any{"chat": xDMChat, "key": "x-emoji", "message": "x-dm-2", "emoji": "👍"}); st["status"] != core.StatusDone {
		t.Errorf("one emoji on the account's own message: %v", st)
	}
}

// A reaction in an X Chat that is a message request would make bridgev2
// accept the request first. It is refused as not_own_chat, by core and by
// deliver, and no request is accepted.
func TestXReactionNeverAcceptsAMessageRequest(t *testing.T) {
	h := xSignedInWithChats(t)
	kc := recordKeys(h)
	sess := h.session()
	markMessageRequest(t, sess.br, xGroupKey)
	for _, m := range []string{"react", "unreact"} {
		if _, code := h.call(m, map[string]any{"chat": xGroupChat, "key": "x-mr-" + m, "message": "x-g-2", "emoji": "👍"}); code != protocol.CodeNotOwnChat {
			t.Errorf("%s in a message request answered %q, want %s", m, code, protocol.CodeNotOwnChat)
		}
	}
	mine, _ := sess.st.FirstPart(xGroup, "x-g-2")
	if mine == nil {
		t.Fatal("the account's group message is not stored")
	}
	if err := sess.deliver(context.Background(), sess.login(), reactionEvent(sess, roomIDFor(xGroupKey), id.EventID(mine.Ref), "👍")); !core.IsNotSent(err) {
		t.Errorf("deliver of a reaction in a message request: want a sure refusal, got %v", err)
	}
	if keys, accepts := kc.seen(); len(keys) != 0 || len(accepts) != 0 {
		t.Errorf("the connector saw keys %q and accepted %q", keys, accepts)
	}
	if w := h.conn.written(); len(w) != 0 {
		t.Errorf("writes reached the Network: %v", w)
	}
}

// A read mark reaches an X Chat that is a message request, and accepts
// nothing: the connector gets the receipt, no accept, and bridgev2 still
// holds the Chat as a request. chats.get says writable false and readable
// true, and every write but a text send, which accepts the request
// (TestXSendAcceptsAMessageRequest), stays refused.
func TestXReadMarkReachesAMessageRequestAndAcceptsNothing(t *testing.T) {
	h := xSignedInWithChats(t)
	kc := recordKeys(h)
	sess := h.session()
	markMessageRequest(t, sess.br, xGroupKey)
	chat := h.ok("chats.get", map[string]any{"chat": xGroupChat})["chat"].(map[string]any)
	if chat["writable"] != false || chat["readable"] != true {
		t.Errorf("a message request reads writable %v, readable %v", chat["writable"], chat["readable"])
	}
	if res := h.ok("markRead", map[string]any{"chat": xGroupChat, "key": "x-mr-read", "up_to": "x-g-2"}); res["status"] != core.StatusDone {
		t.Fatalf("mark read in a message request: %v", res)
	}
	if w := h.conn.written(); len(w) != 1 || w[0] != "read "+xGroup {
		t.Fatalf("the Network got %v, want one read", w)
	}
	if _, accepts := kc.seen(); len(accepts) != 0 {
		t.Errorf("the read mark accepted %q", accepts)
	}
	if !sess.messageRequest(context.Background(), xGroupKey) {
		t.Error("the read mark took the Chat out of the request")
	}
	for _, m := range []string{"react", "edit", "delete"} {
		params := map[string]any{"chat": xGroupChat, "key": "x-mr-w-" + m, "text": "fixture", "message": "x-g-2", "emoji": "👍"}
		if _, code := h.call(m, params); code != protocol.CodeNotOwnChat {
			t.Errorf("%s in a message request answered %q", m, code)
		}
	}
	if w := h.conn.written(); len(w) != 1 {
		t.Errorf("refused writes reached the Network: %v", w)
	}
}

// LinkedIn holds the same two rules in deliver: a reaction is one emoji, and
// none goes to a Chat that is a message request.
func TestLinkedInReactionIsOneEmojiAndNeverInAMessageRequest(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openLinkedIn(t)
	login := sess.login()
	key := networkid.PortalKey{ID: liChat, Receiver: liAccount}
	room := roomIDFor(key)
	if err := sess.deliver(ctx, login, reactionEvent(sess, room, "$fixture-mine", fixtureSentence)); !core.IsNotSent(err) {
		t.Errorf("a sentence as a reaction: want a sure refusal, got %v", err)
	}
	if got := conn.seen(); len(got) != 0 {
		t.Fatalf("the refused reaction reached the Network: %v", got)
	}
	markMessageRequest(t, sess.br, key)
	mine := stored(t, st, liMine)
	if sess.IsOwnMessage(ctx, liChat, mine) {
		t.Error("the account's message counts as its own in a message request")
	}
	if err := sess.deliver(ctx, login, reactionEvent(sess, room, "$fixture-mine", "👍")); !core.IsNotSent(err) {
		t.Errorf("a reaction in a message request: want a sure refusal, got %v", err)
	}
	if got := conn.seen(); len(got) != 0 {
		t.Errorf("a reaction in a message request reached the Network: %v", got)
	}
}

// Instagram's own Chat is never a message request: while it is one, it is
// not own, and no write goes to it.
func TestInstagramOwnChatIsNeverAMessageRequest(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	f := newIGFake()
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	main, _ := openIG(t, ad, filepath.Join(base, igMain), igMain)
	defer main.Close()
	second, _ := openIG(t, ad, filepath.Join(base, igSecond), igSecond)
	defer second.Close()
	addChat(t, main, igSecond)
	if !main.IsOwnChat(igSecond) {
		t.Fatal("the Chat with the second account is not own")
	}
	markMessageRequest(t, main.br, networkid.PortalKey{ID: igSecond, Receiver: igMain})
	if main.IsOwnChat(igSecond) {
		t.Error("the own Chat stays own while it is a message request")
	}
	if _, err := main.Send(ctx, igSecond, core.Outgoing{Text: "fixture text"}); !core.IsNotSent(err) {
		t.Errorf("send in a message request: %v", err)
	}
	target := store.Message{Chat: igSecond, ID: "ig-x", Ref: "$fixture", FromMe: true}
	if _, err := main.React(ctx, igSecond, target, "👍"); !core.IsNotSent(err) {
		t.Errorf("react in a message request: %v", err)
	}
	if got := f.written(); len(got) != 0 {
		t.Errorf("writes in a message request reached the Network: %v", got)
	}
}
