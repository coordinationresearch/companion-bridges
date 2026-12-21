package bridge

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// acceptWithMessage is what mautrix-linkedin's capabilities say of a
// message request: a message accepts it, in the call that sends it.
// acceptWithButton is what mautrix-twitter's say: a separate call accepts
// it. acceptEither says both.
var (
	acceptWithMessage = &event.MessageRequestFeatures{AcceptWithMessage: event.CapLevelFullySupported}
	acceptWithButton  = &event.MessageRequestFeatures{AcceptWithButton: event.CapLevelFullySupported}
	acceptEither      = &event.MessageRequestFeatures{AcceptWithMessage: event.CapLevelFullySupported, AcceptWithButton: event.CapLevelFullySupported}
)

// reqClient is the fake client with a message request rule of the test's
// choosing. It records whether bridgev2 still held the portal as a request
// as each message reached the connector, which is when the real LinkedIn
// connector sends it as the accept, and every separate accept bridgev2 asks
// for.
type reqClient struct {
	*xClient
	mu       sync.Mutex
	caps     *event.MessageRequestFeatures
	requests []bool
	accepts  []string
	// acceptErr, when set, is what each accept answers, as X's does when
	// it fails.
	acceptErr error
}

func (c *reqClient) setCaps(caps *event.MessageRequestFeatures) {
	c.mu.Lock()
	c.caps = caps
	c.mu.Unlock()
}

func (c *reqClient) GetCapabilities(ctx context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	f := c.xClient.GetCapabilities(ctx, portal)
	c.mu.Lock()
	f.MessageRequest = c.caps.Clone()
	c.mu.Unlock()
	return f
}

func (c *reqClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	c.mu.Lock()
	c.requests = append(c.requests, msg.Portal.MessageRequest)
	c.mu.Unlock()
	return c.xClient.HandleMatrixMessage(ctx, msg)
}

func (c *reqClient) HandleMatrixAcceptMessageRequest(ctx context.Context, msg *bridgev2.MatrixAcceptMessageRequest) error {
	c.mu.Lock()
	c.accepts = append(c.accepts, string(msg.Portal.ID))
	err := c.acceptErr
	c.mu.Unlock()
	c.conn.wrote("accept " + string(msg.Portal.ID))
	return err
}

func (c *reqClient) seen() (requests []bool, accepts []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]bool(nil), c.requests...), append([]string(nil), c.accepts...)
}

// wrapReq has the fake connector wrap each login's client in a reqClient
// with caps as the login loads, before any event reaches it, and returns a
// reader of the newest one. The caps change only through setCaps.
func wrapReq(conn *xConn, caps *event.MessageRequestFeatures) func() *reqClient {
	var mu sync.Mutex
	var last *reqClient
	conn.wrap = func(c *xClient) bridgev2.NetworkAPI {
		rc := &reqClient{xClient: c, caps: caps}
		mu.Lock()
		last = rc
		mu.Unlock()
		return rc
	}
	return func() *reqClient {
		mu.Lock()
		defer mu.Unlock()
		return last
	}
}

// liRequest signs in to LinkedIn on the fake connector, brings in a
// one-to-one Chat with a message from the other person and one from the
// account, and makes it a message request.
func liRequest(t *testing.T, caps *event.MessageRequestFeatures) (*xHarness, *reqClient) {
	t.Helper()
	var rcOf func() *reqClient
	h := startFake(t, "linkedin", func(conn *xConn) Adapter {
		rcOf = wrapReq(conn, caps)
		return liFake{conn: conn}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	now := time.Now()
	h.message(xDMKey, "li-dm-1", xOther, textMessage("fixture from them"), now.Add(-2*time.Minute))
	h.message(xDMKey, "li-dm-2", xAccount, textMessage("fixture from me"), now.Add(-time.Minute))
	rc := rcOf()
	markMessageRequest(t, h.session().br, xDMKey)
	return h, rc
}

func (h *xHarness) chatRow(chat string) map[string]any {
	h.t.Helper()
	return h.ok("chats.get", map[string]any{"chat": chat})["chat"].(map[string]any)
}

func ownerMessage(sess *Session, room id.RoomID, content *event.MessageEventContent) *event.Event {
	return &event.Event{Type: event.EventMessage, ID: sess.mx.newEventID(), RoomID: room, Sender: ownerMXID, Timestamp: time.Now().UnixMilli(),
		Content: event.Content{Parsed: content}}
}

func fixtureFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.txt")
	if err := os.WriteFile(path, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// A text send, and a reply, reach a LinkedIn message request, with
// bridgev2 still holding the portal as a request as the connector gets
// them: the real connector then sends each with the conversation accepted.
// bridgev2 asks for no separate accept. Every other write stays shut.
func TestLinkedInSendAcceptsAMessageRequest(t *testing.T) {
	h, rc := liRequest(t, acceptWithMessage)
	row := h.chatRow(liDMChat)
	if row["writable"] != false || row["readable"] != true || row["sendable"] != true {
		t.Fatalf("a LinkedIn message request reads writable %v, readable %v, sendable %v", row["writable"], row["readable"], row["sendable"])
	}
	if res := h.ok("send", map[string]any{"chat": liDMChat, "key": "req-text", "text": "fixture", "pressed": true}); res["status"] != core.StatusDone {
		t.Fatalf("send into the request: %v", res)
	}
	if res := h.ok("send", map[string]any{"chat": liDMChat, "key": "req-reply", "text": "fixture", "reply_to": "li-dm-1", "pressed": true}); res["status"] != core.StatusDone {
		t.Fatalf("reply into the request: %v", res)
	}
	// The same key sends once.
	if res := h.ok("send", map[string]any{"chat": liDMChat, "key": "req-text", "text": "fixture", "pressed": true}); res["status"] != core.StatusDone {
		t.Fatalf("the send's key again: %v", res)
	}
	requests, accepts := rc.seen()
	if len(requests) != 2 || !requests[0] || !requests[1] {
		t.Fatalf("the connector got messages with the request flag %v, want two with it set", requests)
	}
	if len(accepts) != 0 {
		t.Fatalf("bridgev2 asked for a separate accept: %v", accepts)
	}
	// The program clears no flag itself: the connector does on the echo.
	if !h.session().messageRequest(context.Background(), xDMKey) {
		t.Error("the send took the Chat out of the request")
	}
	if row := h.chatRow(liDMChat); row["writable"] != false || row["sendable"] != true {
		t.Errorf("after the send the row reads writable %v, sendable %v", row["writable"], row["sendable"])
	}
	before := h.conn.written()
	for _, c := range []struct {
		method string
		params map[string]any
	}{
		{"react", map[string]any{"message": "li-dm-1", "emoji": "👍"}},
		{"react", map[string]any{"message": "li-dm-2", "emoji": "👍"}},
		{"unreact", map[string]any{"message": "li-dm-2"}},
		{"edit", map[string]any{"message": "li-dm-2", "text": "fixture changed"}},
		{"delete", map[string]any{"message": "li-dm-2"}},
		{"send", map[string]any{"text": "fixture", "file": map[string]any{"path": fixtureFile(t), "mime": "text/plain"}}},
	} {
		c.params["chat"], c.params["key"] = liDMChat, fmt.Sprint("req-shut-", c.method, c.params["message"])
		if _, code := h.call(c.method, c.params); code != protocol.CodeNotOwnChat {
			t.Errorf("%s %v in a message request answered %q", c.method, c.params, code)
		}
	}
	if got := h.conn.written(); len(got) != len(before) {
		t.Errorf("refused writes reached LinkedIn: %v", got[len(before):])
	}
	if n := h.countWritten("send "); n != 2 {
		t.Errorf("LinkedIn got %d sends, want 2: %v", n, h.conn.written())
	}
}

// Only a text the Owner pressed goes into a LinkedIn message request. One
// nobody pressed, with no flag or with pressed false, a reply among them, is
// refused with message_request, uses no key, and nothing reaches LinkedIn,
// while the row still reads sendable for a pressed one. A pressed one sends
// and accepts it. Once LinkedIn's echo says the conversation is accepted, a
// text nobody pressed sends, and once the portal is a request again it is
// refused again: the gate reads the portal's request state each time.
func TestLinkedInRequestTakesOnlyAPressedText(t *testing.T) {
	h, rc := liRequest(t, acceptWithMessage)
	for i, params := range []map[string]any{
		{"text": "fixture"},
		{"text": "fixture", "pressed": false},
		{"text": "fixture", "reply_to": "li-dm-1"},
	} {
		key := fmt.Sprint("unpressed-", i)
		params["chat"], params["key"] = liDMChat, key
		if _, code := h.call("send", params); code != protocol.CodeMessageRequest {
			t.Errorf("send %v into the request answered %q, want %s", params, code, protocol.CodeMessageRequest)
		}
		if st := h.ok("send.status", map[string]any{"account": liAccountID, "key": key}); st["status"] != core.StatusNeverStarted {
			t.Errorf("a refused send's key reads %v", st["status"])
		}
	}
	if requests, accepts := rc.seen(); len(requests) != 0 || len(accepts) != 0 {
		t.Fatalf("the connector got messages %v and accepts %v", requests, accepts)
	}
	if w := h.conn.written(); len(w) != 0 {
		t.Fatalf("an unpressed send reached LinkedIn: %v", w)
	}
	if row := h.chatRow(liDMChat); row["writable"] != false || row["sendable"] != true {
		t.Errorf("the request reads writable %v, sendable %v", row["writable"], row["sendable"])
	}
	if res := h.ok("send", map[string]any{"chat": liDMChat, "key": "pressed", "text": "fixture", "pressed": true}); res["status"] != core.StatusDone {
		t.Fatalf("a pressed send into the request: %v", res)
	}
	if n := h.countWritten("send "); n != 1 {
		t.Fatalf("LinkedIn got %d sends, want 1: %v", n, h.conn.written())
	}
	h.resync(xDMKey, &bridgev2.ChatInfo{MessageRequest: ptr.Ptr(false)})
	if res := h.ok("send", map[string]any{"chat": liDMChat, "key": "accepted", "text": "fixture"}); res["status"] != core.StatusDone {
		t.Fatalf("an unpressed send into the accepted conversation: %v", res)
	}
	if n := h.countWritten("send "); n != 2 {
		t.Fatalf("LinkedIn got %d sends, want 2: %v", n, h.conn.written())
	}
	markMessageRequest(t, h.session().br, xDMKey)
	if _, code := h.call("send", map[string]any{"chat": liDMChat, "key": "request-again", "text": "fixture"}); code != protocol.CodeMessageRequest {
		t.Errorf("an unpressed send once the Chat is a request again answered %q", code)
	}
	if n := h.countWritten("send "); n != 2 {
		t.Errorf("LinkedIn got %d sends, want 2: %v", n, h.conn.written())
	}
}

// Session.Send holds the rule without core's gate: a text nobody pressed
// into a LinkedIn message request is a sure refusal that reaches nothing,
// and a pressed one goes.
func TestLinkedInSessionSendNeedsThePressInARequest(t *testing.T) {
	h, rc := liRequest(t, acceptWithMessage)
	sess := h.session()
	ctx := context.Background()
	if _, err := sess.Send(ctx, xDM, core.Outgoing{Text: "fixture"}); !core.IsNotSent(err) {
		t.Fatalf("an unpressed Send into the request: want a sure refusal, got %v", err)
	}
	if requests, _ := rc.seen(); len(requests) != 0 {
		t.Fatalf("the connector got messages %v", requests)
	}
	if _, err := sess.Send(ctx, xDM, core.Outgoing{Text: "fixture", Pressed: true}); err != nil {
		t.Fatalf("a pressed Send into the request: %v", err)
	}
	if n := h.countWritten("send "); n != 1 {
		t.Errorf("LinkedIn got %d sends, want 1: %v", n, h.conn.written())
	}
}

// A LinkedIn message request takes no send unless the connector says it
// accepts a request with the message: with no word, or with a separate
// accept only, bridgev2 would take another path, and nothing goes.
func TestLinkedInRequestSendNeedsTheConnectorsWord(t *testing.T) {
	for name, caps := range map[string]*event.MessageRequestFeatures{
		"no word":           nil,
		"accept by button":  {AcceptWithButton: event.CapLevelFullySupported},
		"partly supported":  {AcceptWithMessage: event.CapLevelPartialSupport},
		"message and other": {AcceptWithMessage: event.CapLevelUnsupported, AcceptWithButton: event.CapLevelFullySupported},
	} {
		t.Run(name, func(t *testing.T) {
			h, rc := liRequest(t, caps)
			if row := h.chatRow(liDMChat); row["sendable"] != false || row["writable"] != false {
				t.Errorf("the request reads sendable %v, writable %v", row["sendable"], row["writable"])
			}
			if _, code := h.call("send", map[string]any{"chat": liDMChat, "key": "k", "text": "fixture", "pressed": true}); code != protocol.CodeNotOwnChat {
				t.Errorf("send answered %q", code)
			}
			sess := h.session()
			if err := sess.deliver(withPressed(context.Background()), sess.login(), ownerMessage(sess, roomIDFor(xDMKey), &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture"})); !core.IsNotSent(err) {
				t.Errorf("deliver of text: want a sure refusal, got %v", err)
			}
			if requests, accepts := rc.seen(); len(requests) != 0 || len(accepts) != 0 {
				t.Errorf("the connector got messages %v and accepts %v", requests, accepts)
			}
			if w := h.conn.written(); len(w) != 0 {
				t.Errorf("writes reached LinkedIn: %v", w)
			}
		})
	}
}

// deliver holds the rule without core: in a LinkedIn message request only
// a text message passes. An edit, a file, an emote, a reaction and a
// removal are sure refusals.
func TestLinkedInDeliverTakesOnlyTextInAMessageRequest(t *testing.T) {
	h, rc := liRequest(t, acceptWithMessage)
	sess := h.session()
	ctx := context.Background()
	login := sess.login()
	room := roomIDFor(xDMKey)
	mine, _ := sess.st.FirstPart(xDM, "li-dm-2")
	if mine == nil {
		t.Fatal("the account's message is not stored")
	}
	refused := map[string]*event.Event{
		"an edit": ownerMessage(sess, room, &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture",
			NewContent: &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture"}, RelatesTo: (&event.RelatesTo{}).SetReplace(id.EventID(mine.Ref))}),
		"a file":            ownerMessage(sess, room, &event.MessageEventContent{MsgType: event.MsgFile, Body: "fixture.txt", URL: "mxc://companion.invalid/fixture"}),
		"text with a file":  ownerMessage(sess, room, &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture", URL: "mxc://companion.invalid/fixture"}),
		"an emote":          ownerMessage(sess, room, &event.MessageEventContent{MsgType: event.MsgEmote, Body: "fixture"}),
		"a reaction":        reactionEvent(sess, room, id.EventID(mine.Ref), "👍"),
		"a message removal": {Type: event.EventRedaction, ID: sess.mx.newEventID(), RoomID: room, Sender: ownerMXID, Redacts: id.EventID(mine.Ref), Content: event.Content{Parsed: &event.RedactionEventContent{Redacts: id.EventID(mine.Ref)}}},
	}
	for name, evt := range refused {
		if err := sess.deliver(withPressed(ctx), login, evt); !core.IsNotSent(err) {
			t.Errorf("%s: want a sure refusal, got %v", name, err)
		}
	}
	// A text nobody pressed accepts no request either.
	if err := sess.deliver(ctx, login, ownerMessage(sess, room, &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture"})); !core.IsNotSent(err) {
		t.Errorf("an unpressed text: want a sure refusal, got %v", err)
	}
	if requests, accepts := rc.seen(); len(requests) != 0 || len(accepts) != 0 {
		t.Fatalf("refused events reached the connector: messages %v, accepts %v", requests, accepts)
	}
	if err := sess.deliver(withPressed(ctx), login, ownerMessage(sess, room, &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture"})); err != nil {
		t.Fatalf("a text message: %v", err)
	}
	if requests, accepts := rc.seen(); len(requests) != 1 || !requests[0] || len(accepts) != 0 {
		t.Errorf("the connector got messages %v and accepts %v", requests, accepts)
	}
}

// igOnX is the Instagram Adapter on the fake connector: Instagram's rules
// with the fake's sign-in.
type igOnX struct {
	Instagram
	conn *xConn
}

func (a igOnX) Flows() []core.Flow                            { return X{}.Flows() }
func (a igOnX) Connector() (bridgev2.NetworkConnector, error) { return a.conn, nil }
func (igOnX) Self(*bridgev2.UserLogin) networkid.UserID       { return xAccount }

// Instagram's message requests stay shut to a send, whatever the connector
// says accepts one: its Adapter does not opt in.
func TestRequestSendStaysShutOnInstagram(t *testing.T) {
	for name, caps := range map[string]*event.MessageRequestFeatures{"message": acceptWithMessage, "button": acceptWithButton, "both": acceptEither} {
		t.Run(name, func(t *testing.T) {
			const network = "instagram"
			var rcOf func() *reqClient
			h := startFake(t, network, func(conn *xConn) Adapter {
				rcOf = wrapReq(conn, caps)
				return igOnX{Instagram: NewInstagram(), conn: conn}
			})
			t.Cleanup(h.svc.Close)
			h.signIn()
			h.message(xDMKey, "dm-1", xOther, textMessage("fixture from them"), time.Now().Add(-time.Minute))
			rc := rcOf()
			sess := h.session()
			markMessageRequest(t, sess.br, xDMKey)
			chat := network + "##" + xAccount + "##" + xDM
			if row := h.chatRow(chat); row["sendable"] != false || row["writable"] != false || row["readable"] != true {
				t.Errorf("the request reads sendable %v, writable %v, readable %v", row["sendable"], row["writable"], row["readable"])
			}
			if sess.CanSendToRequest(xDM) {
				t.Error("CanSendToRequest is true")
			}
			for _, params := range []map[string]any{{"text": "fixture"}, {"text": "fixture", "reply_to": "dm-1"}} {
				params["chat"], params["key"] = chat, fmt.Sprint("k-", network, params["reply_to"])
				if _, code := h.call("send", params); code != protocol.CodeNotOwnChat {
					t.Errorf("send %v answered %q", params, code)
				}
			}
			if err := sess.deliver(withPressed(context.Background()), sess.login(), ownerMessage(sess, roomIDFor(xDMKey), &event.MessageEventContent{MsgType: event.MsgText, Body: "fixture"})); !core.IsNotSent(err) {
				t.Errorf("deliver of text: want a sure refusal, got %v", err)
			}
			if requests, accepts := rc.seen(); len(requests) != 0 || len(accepts) != 0 {
				t.Errorf("the connector got messages %v and accepts %v", requests, accepts)
			}
			if w := h.conn.written(); len(w) != 0 {
				t.Errorf("writes reached the Network: %v", w)
			}
		})
	}
}

// A request send needs a portal the program read and found flagged: a
// LinkedIn Chat the store holds with no portal, or with a bare portal row
// and no room, stays shut, whatever the connector says.
func TestRequestSendNeedsAPortalItRead(t *testing.T) {
	h, rc := liRequest(t, acceptWithMessage)
	sess := h.session()
	ctx := context.Background()
	const noPortal, bare = "li-fixture-no-portal", "li-fixture-bare-portal"
	for _, chat := range []string{noPortal, bare} {
		if err := sess.st.EnsureChat(chat, xAccount, "dm"); err != nil {
			t.Fatal(err)
		}
	}
	portal, err := sess.br.GetPortalByKey(ctx, networkid.PortalKey{ID: bare, Receiver: xAccount})
	if err != nil || portal == nil || portal.MXID != "" {
		t.Fatalf("fixture: bare portal %v %v", portal, err)
	}
	portal.MessageRequest = true
	if err := portal.Save(ctx); err != nil {
		t.Fatal(err)
	}
	for _, chat := range []string{noPortal, bare} {
		full := "linkedin##" + xAccount + "##" + chat
		if row := h.chatRow(full); row["sendable"] != false || row["writable"] != false {
			t.Errorf("%s reads sendable %v, writable %v", chat, row["sendable"], row["writable"])
		}
		if sess.CanSendToRequest(chat) {
			t.Errorf("%s: CanSendToRequest is true", chat)
		}
		if _, code := h.call("send", map[string]any{"chat": full, "key": "k-" + chat, "text": "fixture", "pressed": true}); code != protocol.CodeNotOwnChat {
			t.Errorf("%s: send answered %q", chat, code)
		}
	}
	if requests, accepts := rc.seen(); len(requests) != 0 || len(accepts) != 0 {
		t.Errorf("the connector got messages %v and accepts %v", requests, accepts)
	}
	if p, _ := sess.br.GetExistingPortalByKey(ctx, networkid.PortalKey{ID: noPortal, Receiver: xAccount}); p != nil {
		t.Error("a refused send made a portal")
	}
}

// requestEvents gathers the rows of chat.changed events with the reason
// request, by Chat ID.
type requestEvents struct {
	mu   sync.Mutex
	rows map[string][]map[string]any
}

func watchRequests(h *xHarness) *requestEvents {
	r := &requestEvents{rows: map[string][]map[string]any{}}
	h.eventHook(func(ev protocol.Event) {
		if ev.Event != "chat.changed" {
			return
		}
		var data struct {
			Chat   map[string]any
			Reason string
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.Reason != "request" {
			return
		}
		id, _ := data.Chat["id"].(string)
		r.mu.Lock()
		r.rows[id] = append(r.rows[id], data.Chat)
		r.mu.Unlock()
	})
	return r
}

func (r *requestEvents) of(chat string) []map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]map[string]any(nil), r.rows[chat]...)
}

// resync has the Network send the Chat's info again, as a sync or a
// realtime update does.
func (h *xHarness) resync(key networkid.PortalKey, info *bridgev2.ChatInfo) {
	h.t.Helper()
	h.remote(&simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventChatResync, PortalKey: key, Timestamp: time.Now()},
		ChatInfo:  info,
	})
}

// restart closes the program and starts it again on the same folder.
func (h *xHarness) restart() {
	h.t.Helper()
	h.svc.Close()
	h.conn.mu.Lock()
	h.conn.login = nil
	h.conn.mu.Unlock()
	h.net = &xNet{Network: &Network{Adapter: h.net.Adapter, DebugLog: h.net.DebugLog, CallLog: h.net.CallLog}}
	svc, err := core.New(h.dir, core.Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(h), &lockedWriter{w: h.logw}, h.net)
	if err != nil {
		h.t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		h.t.Fatal(err)
	}
	h.svc = svc
	h.t.Cleanup(svc.Close)
	deadline := time.Now().Add(5 * time.Second)
	for {
		h.conn.mu.Lock()
		login := h.conn.login
		h.conn.mu.Unlock()
		if login != nil && h.session() != nil {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatal("the account did not open again")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A Chat that becomes a message request, or stops being one, as when the
// Owner accepts it on the Network's site, sends chat.changed with the
// reason request and the row's new answers, on every Network that marks
// requests. A resync that changes nothing else sends none, and the flag
// read from bridgev2's record as the program opens again makes the first
// change after it told too.
func TestChatChangedTellsWhenARequestEnds(t *testing.T) {
	for _, network := range []string{"linkedin", "x", "instagram"} {
		t.Run(network, func(t *testing.T) {
			h := startFake(t, network, func(conn *xConn) Adapter {
				// Every connector here says a message or a separate call
				// accepts a request: LinkedIn's and X's Adapters opt in to
				// sending into one, and Instagram's doesn't.
				wrapReq(conn, acceptEither)
				switch network {
				case "linkedin":
					return liFake{conn: conn}
				case "instagram":
					return igOnX{Instagram: NewInstagram(), conn: conn}
				}
				return xAdapter{conn: conn}
			})
			t.Cleanup(h.svc.Close)
			h.signIn()
			h.message(xDMKey, "dm-1", xOther, textMessage("fixture from them"), time.Now().Add(-time.Minute))
			chat := network + "##" + xAccount + "##" + xDM
			ev := watchRequests(h)

			h.resync(xDMKey, &bridgev2.ChatInfo{MessageRequest: ptr.Ptr(true)})
			rows := ev.of(chat)
			if len(rows) != 1 || rows[0]["writable"] != false || rows[0]["readable"] != true {
				t.Fatalf("the request's start sent %v", rows)
			}
			wantSendable := network != "instagram"
			if rows[0]["sendable"] != wantSendable {
				t.Errorf("the request reads sendable %v, want %v", rows[0]["sendable"], wantSendable)
			}
			h.resync(xDMKey, &bridgev2.ChatInfo{MessageRequest: ptr.Ptr(false)})
			rows = ev.of(chat)
			if len(rows) != 2 || rows[1]["writable"] != true || rows[1]["sendable"] != true {
				t.Fatalf("the request's end sent %v", rows)
			}
			h.resync(xDMKey, &bridgev2.ChatInfo{Name: ptr.Ptr("Fixture renamed")})
			h.resync(xDMKey, &bridgev2.ChatInfo{MessageRequest: ptr.Ptr(false)})
			if rows = ev.of(chat); len(rows) != 2 {
				t.Fatalf("a resync with no change of the flag sent %v", rows[2:])
			}

			h.restart()
			ev = watchRequests(h)
			h.resync(xDMKey, &bridgev2.ChatInfo{MessageRequest: ptr.Ptr(true)})
			if rows = ev.of(chat); len(rows) != 1 || rows[0]["writable"] != false {
				t.Fatalf("the first change after opening again sent %v", rows)
			}
		})
	}
}

// After the accepted send, LinkedIn's echo (here its resync) clears the
// flag, the program says so, and a reaction goes.
func TestLinkedInRequestOpensAfterItsEcho(t *testing.T) {
	var rcOf func() *reqClient
	h := startFake(t, "linkedin", func(conn *xConn) Adapter {
		rcOf = wrapReq(conn, acceptWithMessage)
		return liFake{conn: conn}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	h.message(xDMKey, "li-dm-1", xOther, textMessage("fixture from them"), time.Now().Add(-time.Minute))
	rc := rcOf()
	ev := watchRequests(h)
	h.resync(xDMKey, &bridgev2.ChatInfo{MessageRequest: ptr.Ptr(true)})
	if _, code := h.call("react", map[string]any{"chat": liDMChat, "key": "early", "message": "li-dm-1", "emoji": "👍"}); code != protocol.CodeNotOwnChat {
		t.Fatalf("a reaction in the request answered %q", code)
	}
	if res := h.ok("send", map[string]any{"chat": liDMChat, "key": "accept", "text": "fixture", "pressed": true}); res["status"] != core.StatusDone {
		t.Fatalf("send into the request: %v", res)
	}
	h.resync(xDMKey, &bridgev2.ChatInfo{MessageRequest: ptr.Ptr(false)})
	rows := ev.of(liDMChat)
	if len(rows) != 2 || rows[1]["writable"] != true {
		t.Fatalf("chat.changed with the reason request: %v", rows)
	}
	if res := h.ok("react", map[string]any{"chat": liDMChat, "key": "after", "message": "li-dm-1", "emoji": "👍"}); res["status"] != core.StatusDone {
		t.Fatalf("a reaction after the echo: %v", res)
	}
	if _, accepts := rc.seen(); len(accepts) != 0 {
		t.Errorf("bridgev2 asked for a separate accept: %v", accepts)
	}
}

// A LinkedIn message request the Network sends for the first time is
// sendable when Companion hears of it: the created announcement reads the
// room the stand-in is making, before bridgev2 records the room's ID, as
// writable does (heldPortal). Once its room is deleted, the request flag the
// stand-in kept for it goes too.
func TestNewLinkedInRequestIsSendableWhenAnnounced(t *testing.T) {
	h, _ := liRequest(t, acceptWithMessage)
	sess := h.session()
	ctx := context.Background()
	const fresh = "li-fixture-fresh-request"
	full := "linkedin##" + xAccount + "##" + fresh
	var mu sync.Mutex
	var created []map[string]any
	h.eventHook(func(ev protocol.Event) {
		if ev.Event != "chat.changed" {
			return
		}
		var data struct {
			Chat   map[string]any
			Reason string
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.Reason != "created" || data.Chat["id"] != full {
			return
		}
		mu.Lock()
		created = append(created, data.Chat)
		mu.Unlock()
	})
	if err := sess.st.EnsureChat(fresh, xAccount, "dm"); err != nil {
		t.Fatal(err)
	}
	key := networkid.PortalKey{ID: fresh, Receiver: xAccount}
	portal, err := sess.br.GetPortalByKey(ctx, key)
	if err != nil || portal == nil {
		t.Fatalf("fixture: portal %v %v", portal, err)
	}
	portal.MessageRequest, portal.Name = true, "invented-fresh"
	if err := portal.CreateMatrixRoom(ctx, sess.login(), nil); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(created)
		mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	rows := append([]map[string]any(nil), created...)
	mu.Unlock()
	if len(rows) != 1 || rows[0]["sendable"] != true || rows[0]["writable"] != false {
		t.Fatalf("the new request was announced as %v", rows)
	}
	if _, kept := sess.mx.requests.Load(key); !kept {
		t.Fatal("the new room's request flag wasn't kept")
	}
	if err := sess.mx.BotIntent().DeleteRoom(ctx, portal.MXID, true); err != nil {
		t.Fatal(err)
	}
	if _, kept := sess.mx.requests.Load(key); kept {
		t.Error("a deleted room's request flag stayed")
	}
}

// When the seed couldn't read bridgev2's portals, a flag the stand-in sees
// for the first time is told, since it may be the change a sync brought.
func TestRequestFlagIsToldAfterAFailedSeed(t *testing.T) {
	h, _ := liRequest(t, acceptWithMessage)
	sess := h.session()
	chat := "linkedin##" + xAccount + "##" + xDM
	ev := watchRequests(h)
	sess.mx.requests.Delete(xDMKey)
	sess.mx.unseeded.Store(true)
	h.resync(xDMKey, &bridgev2.ChatInfo{MessageRequest: ptr.Ptr(false)})
	if rows := ev.of(chat); len(rows) != 1 || rows[0]["writable"] != true {
		t.Fatalf("the first flag after a failed seed sent %v", rows)
	}
}
