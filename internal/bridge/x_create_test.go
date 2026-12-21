package bridge

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// X fixtures for chats.create: invented user IDs, each with the answer the
// fake's create gives.
const (
	xNew         = "5550000004"
	xCantMessage = "5550000010"
	xLimited     = "5550000011"
	xUnknownFail = "5550000012"
	xLimitedRaw  = "5550000013"
	xNoInfo      = "5550000014"
)

// xKeyWith is the one-to-one portal key the connector names for the account
// and user: the two IDs in X's order, joined by "-", keyed to the account.
func xKeyWith(user string) networkid.PortalKey {
	return networkid.PortalKey{ID: networkid.PortalID(xAccount + "-" + user), Receiver: xAccount}
}

// xMaker is the fake client with X's start of a one-to-one Chat, as
// mautrix-twitter's createDMWithUser does it: it asks X whether the account
// may message the person and answers the conversation's key, with no Chat
// details and nothing sent. bridgev2 then reads the Chat's details through
// GetChatInfo.
type xMaker struct {
	*xClient
}

func (c *xMaker) ResolveIdentifier(context.Context, string, bool) (*bridgev2.ResolveIdentifierResponse, error) {
	return nil, errors.New("the program resolves no identifier")
}

func (c *xMaker) CreateChatWithGhost(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.CreateChatResponse, error) {
	c.conn.wrote("start " + string(ghost.ID))
	switch ghost.ID {
	case xCantMessage:
		return nil, bridgev2.ErrCannotMessageUser.WithMessage("You can't send direct messages to this X user")
	case xLimited:
		return nil, bridgev2.RespError(mautrix.MLimitExceeded.WithMessage("X is rate limiting requests, try again later").WithStatus(400))
	case xLimitedRaw:
		return nil, fmt.Errorf("fixture: %w", twittermeow.ErrRatelimitExceeded)
	case xUnknownFail:
		return nil, bridgev2.RespError(mautrix.MUnknown.WithMessage("Failed to check if you can message this X user")).WithInternalError(errors.New("fixture"))
	}
	return &bridgev2.CreateChatResponse{PortalKey: xKeyWith(string(ghost.ID))}, nil
}

func (c *xMaker) CreateGroup(ctx context.Context, params *bridgev2.GroupCreateParams) (*bridgev2.CreateChatResponse, error) {
	c.conn.wrote("group " + params.Name.Name)
	return nil, errors.New("the test makes no group")
}

// GetChatInfo gives a one-to-one Chat's details for a conversation the
// create named, and fails for xNoInfo's.
func (c *xMaker) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	switch portal.PortalKey {
	case xKeyWith(xNoInfo):
		return nil, errors.New("fixture: no conversation data")
	case xKeyWith(xNew):
		return &bridgev2.ChatInfo{Type: ptr.Ptr(database.RoomTypeDM), Members: &bridgev2.ChatMemberList{
			IsFull: true, OtherUserID: xNew,
			MemberMap: bridgev2.ChatMemberMap{xAccount: c.member(xAccount), xNew: c.member(xNew)},
		}}, nil
	}
	return c.xClient.GetChatInfo(ctx, portal)
}

func xCreateSignedIn(t *testing.T) *xHarness {
	t.Helper()
	h := startFake(t, "x", func(conn *xConn) Adapter {
		conn.wrap = func(c *xClient) bridgev2.NetworkAPI { return &xMaker{xClient: c} }
		return xAdapter{conn: conn}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	now := time.Now()
	h.message(xDMKey, "x-dm-1", xOther, textMessage("fixture from them"), now.Add(-2*time.Minute))
	h.message(xDMKey, "x-dm-2", xAccount, textMessage("fixture from me"), now.Add(-time.Minute))
	return h
}

// X's chats.create starts the one-to-one Chat with one X user ID, sends
// nothing, and records the Chat as one a create gave: a send, a reaction
// and a read mark go there. Every failure is not_done, since X's create
// sends nothing, and a refusal says why.
func TestXChatsCreate(t *testing.T) {
	h := xCreateSignedIn(t)
	if got := h.ok("hello", nil)["networks"].([]any)[0].(map[string]any)["writes"]; got != core.WritesExistingAndCreatedChats {
		t.Fatalf("hello says X writes %v", got)
	}

	// Numbers, groups, two people, IDs that aren't X's and the account
	// itself are refused before anything reaches X.
	for _, c := range []struct {
		members []string
		name    any
	}{
		{[]string{"+15555550102"}, nil},
		{[]string{xNew}, "Test Group"},
		{[]string{xNew, xOther}, nil},
		{[]string{"55500000a4"}, nil},
		{[]string{"5550000004 "}, nil},
		{[]string{"-5550000004"}, nil},
		{[]string{"55500000045550000004555000"}, nil},
		{[]string{"５５５"}, nil},
		{[]string{xAccount}, nil},
	} {
		params := map[string]any{"account": xAccountID, "key": "refused", "members": c.members}
		if c.name != nil {
			params["name"] = c.name
		}
		want := protocol.CodeBadRequest
		if c.name != nil || len(c.members) > 1 {
			want = protocol.CodeUnsupported
		}
		if _, code := h.call("chats.create", params); code != want {
			t.Errorf("%q %v answered %q", c.members, c.name, code)
		}
	}
	if st := h.ok("send.status", map[string]any{"account": xAccountID, "key": "refused"}); st["status"] != core.StatusNeverStarted {
		t.Errorf("a refused create stored its key: %v", st)
	}
	if w := h.conn.written(); len(w) != 0 {
		t.Fatalf("a refused create reached X: %v", w)
	}

	// A new conversation: its Chat, with no opening, and writes reach it.
	res := h.ok("chats.create", map[string]any{"account": xAccountID, "key": "new", "members": []string{xNew}})
	if res["status"] != core.StatusDone {
		t.Fatalf("create: %v", res)
	}
	result := res["result"].(map[string]any)
	chat := result["chat"].(string)
	if chat != "x##"+xAccount+"##"+string(xKeyWith(xNew).ID) || result["opening"] != nil {
		t.Fatalf("new Chat %v", result)
	}
	if w := h.conn.written(); len(w) != 1 || w[0] != "start "+xNew {
		t.Fatalf("the create wrote %v", w)
	}
	if res := h.ok("send", map[string]any{"chat": chat, "key": "new-send", "text": "fixture"}); res["status"] != core.StatusDone {
		t.Fatalf("send to the new Chat: %v", res)
	}
	if h.countWritten("send "+string(xKeyWith(xNew).ID)) != 1 {
		t.Fatalf("the send didn't reach X: %v", h.conn.written())
	}
	if row := h.chatRow(chat); row["created_chat"] != true || row["writable"] != true {
		t.Fatalf("the new Chat's row: %v", row)
	}

	// The same key answers the same Chat and asks X nothing more.
	again := h.ok("chats.create", map[string]any{"account": xAccountID, "key": "new", "members": []string{xNew}})
	if again["result"].(map[string]any)["chat"] != chat || h.countWritten("start ") != 1 {
		t.Fatalf("the retried key: %v, %v", again, h.conn.written())
	}

	// A conversation that was there: its Chat, recorded as a created one.
	res = h.ok("chats.create", map[string]any{"account": xAccountID, "key": "old", "members": []string{xOther}})
	if res["status"] != core.StatusDone || res["result"].(map[string]any)["chat"] != xDMChat || res["result"].(map[string]any)["opening"] != nil {
		t.Fatalf("the existing Chat: %v", res)
	}
	if !h.session().IsCreatedChat(xDM) {
		t.Fatal("the existing Chat a create gave is not recorded")
	}
	if res := h.ok("react", map[string]any{"chat": xDMChat, "key": "old-react", "message": "x-dm-1", "emoji": "👍"}); res["status"] != core.StatusDone {
		t.Fatalf("react in the Chat a create gave: %v", res)
	}
	if h.countWritten("delete ") != 0 {
		t.Fatalf("a create deleted something: %v", h.conn.written())
	}

	// Every failure is sure: X's create sent nothing.
	for _, c := range []struct {
		member, reason string
	}{
		{xCantMessage, core.RefusalRefused},
		{xLimited, core.RefusalRateLimited},
		{xLimitedRaw, core.RefusalRateLimited},
		{xUnknownFail, ""},
		{xNoInfo, ""},
	} {
		key := "fail-" + c.member
		res := h.ok("chats.create", map[string]any{"account": xAccountID, "key": key, "members": []string{c.member}})
		if res["status"] != core.StatusNotDone {
			t.Errorf("%s: %v", c.member, res)
			continue
		}
		var reason any
		if result, ok := res["result"].(map[string]any); ok {
			refusal := result["refusal"].(map[string]any)
			reason = refusal["reason"]
			if _, has := refusal["status"]; has {
				t.Errorf("%s: a refusal kept bridgev2's status: %v", c.member, refusal)
			}
		}
		if c.reason == "" && reason != nil || c.reason != "" && reason != c.reason {
			t.Errorf("%s: refusal %v, want %q", c.member, reason, c.reason)
		}
		if again := h.ok("send.status", map[string]any{"account": xAccountID, "key": key}); again["status"] != core.StatusNotDone {
			t.Errorf("%s: the key asked again: %v", c.member, again)
		}
	}
	if h.countWritten("group ") != 0 || h.countWritten("send ") != 1 {
		t.Fatalf("what reached X: %v", h.conn.written())
	}
}

// X's create refusals, read from the connector's errors.
func TestXCreateRefused(t *testing.T) {
	for _, c := range []struct {
		name   string
		err    error
		reason string
		sure   bool
	}{
		{"can't message", bridgev2.ErrCannotMessageUser.WithMessage("You can't send direct messages to this X user"), core.RefusalRefused, true},
		{"wrapped can't message", fmt.Errorf("fixture: %w", bridgev2.ErrCannotMessageUser), core.RefusalRefused, true},
		{"rate limited", bridgev2.RespError(mautrix.MLimitExceeded.WithMessage("X is rate limiting requests, try again later").WithStatus(400)), core.RefusalRateLimited, true},
		{"rate limited raw", fmt.Errorf("HTTP 429: %w", twittermeow.ErrRatelimitExceeded), core.RefusalRateLimited, true},
		{"unknown", bridgev2.RespError(mautrix.MUnknown.WithMessage("Failed to check if you can message this X user")), "", false},
		{"plain", errors.New("fixture"), "", false},
	} {
		r, sure := X{}.CreateRefused(c.err)
		if sure != c.sure || r.Reason != c.reason || r.Status != 0 {
			t.Errorf("%s: %+v %v", c.name, r, sure)
		}
	}
}

// X's create member is an X user ID: 1 to 25 ASCII digits.
func TestXValidMember(t *testing.T) {
	for id, want := range map[string]bool{
		"1": true, xNew: true, "1234567890123456789012345": true,
		"": false, "12345678901234567890123456": false, "12a": false, " 1": false, "+1555": false, "g5550000099": false, "١٢٣": false,
	} {
		if got := (X{}).ValidMember(networkid.UserID(id)); got != want {
			t.Errorf("ValidMember(%q) = %v", id, got)
		}
	}
}

// xRequest signs in to X on the fake connector with a message request rule
// of the test's choosing, brings in a one-to-one Chat with a message from
// the other person and one from the account, and makes it a message
// request.
func xRequest(t *testing.T, caps *event.MessageRequestFeatures) (*xHarness, *reqClient) {
	t.Helper()
	var rcOf func() *reqClient
	h := startFake(t, "x", func(conn *xConn) Adapter {
		rcOf = wrapReq(conn, caps)
		return xAdapter{conn: conn}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	now := time.Now()
	h.message(xDMKey, "x-dm-1", xOther, textMessage("fixture from them"), now.Add(-2*time.Minute))
	h.message(xDMKey, "x-dm-2", xAccount, textMessage("fixture from me"), now.Add(-time.Minute))
	rc := rcOf()
	markMessageRequest(t, h.session().br, xDMKey)
	return h, rc
}

// A text send into an X message request accepts it first, through the
// connector's own accept, and then sends: the connector gets the message
// with the request already accepted, and once only. Every other write stays
// shut in a request, and a write after the accept goes as in any Chat.
func TestXSendAcceptsAMessageRequest(t *testing.T) {
	h, rc := xRequest(t, acceptWithButton)
	row := h.chatRow(xDMChat)
	if row["writable"] != false || row["readable"] != true || row["sendable"] != true {
		t.Fatalf("an X message request reads writable %v, readable %v, sendable %v", row["writable"], row["readable"], row["sendable"])
	}
	before := h.conn.written()
	for _, c := range []struct {
		method string
		params map[string]any
	}{
		{"react", map[string]any{"message": "x-dm-1", "emoji": "👍"}},
		{"react", map[string]any{"message": "x-dm-2", "emoji": "👍"}},
		{"edit", map[string]any{"message": "x-dm-2", "text": "fixture changed"}},
		{"delete", map[string]any{"message": "x-dm-2"}},
		{"send", map[string]any{"text": "fixture", "file": map[string]any{"path": fixtureFile(t), "mime": "text/plain"}}},
	} {
		c.params["chat"], c.params["key"] = xDMChat, fmt.Sprint("req-shut-", c.method, c.params["message"])
		if _, code := h.call(c.method, c.params); code != protocol.CodeNotOwnChat {
			t.Errorf("%s %v in a message request answered %q", c.method, c.params, code)
		}
	}
	// A text nobody pressed accepts nothing.
	if _, code := h.call("send", map[string]any{"chat": xDMChat, "key": "unpressed", "text": "fixture"}); code != protocol.CodeMessageRequest {
		t.Errorf("an unpressed send into the request answered %q", code)
	}
	if got := h.conn.written(); len(got) != len(before) {
		t.Fatalf("refused writes reached X: %v", got[len(before):])
	}

	if res := h.ok("send", map[string]any{"chat": xDMChat, "key": "req-reply", "text": "fixture", "reply_to": "x-dm-1", "pressed": true}); res["status"] != core.StatusDone {
		t.Fatalf("reply into the request: %v", res)
	}
	requests, accepts := rc.seen()
	if len(accepts) != 1 || accepts[0] != xDM {
		t.Fatalf("accepts %v, want one for the Chat", accepts)
	}
	if len(requests) != 1 || requests[0] {
		t.Fatalf("the connector got messages with the request flag %v, want one with it cleared", requests)
	}
	if w := h.conn.written(); len(w) != 2 || w[0] != "accept "+xDM || w[1] != "send "+xDM {
		t.Fatalf("what reached X: %v, want the accept and then the send", w)
	}
	if h.session().messageRequest(context.Background(), xDMKey) {
		t.Error("the Chat is still a request after its accept")
	}
	if row := h.chatRow(xDMChat); row["writable"] != true || row["sendable"] != true {
		t.Errorf("after the accept the row reads writable %v, sendable %v", row["writable"], row["sendable"])
	}
	// The same key sends once, and a later send asks for no accept.
	if res := h.ok("send", map[string]any{"chat": xDMChat, "key": "req-reply", "text": "fixture", "reply_to": "x-dm-1", "pressed": true}); res["status"] != core.StatusDone {
		t.Fatalf("the send's key again: %v", res)
	}
	if res := h.ok("send", map[string]any{"chat": xDMChat, "key": "after", "text": "fixture"}); res["status"] != core.StatusDone {
		t.Fatalf("a send after the accept: %v", res)
	}
	if res := h.ok("react", map[string]any{"chat": xDMChat, "key": "after-react", "message": "x-dm-1", "emoji": "👍"}); res["status"] != core.StatusDone {
		t.Fatalf("a reaction after the accept: %v", res)
	}
	if _, accepts := rc.seen(); len(accepts) != 1 {
		t.Errorf("accepts %v, want the first only", accepts)
	}
	if n := h.countWritten("send "); n != 2 {
		t.Errorf("X got %d sends, want 2: %v", n, h.conn.written())
	}
}

// When X's accept fails the text never reaches the connector: the send is
// not_done, and the Chat stays a request. bridgev2's own accept before a
// message would log the failure and send anyway.
func TestXRequestSendStopsWhenTheAcceptFails(t *testing.T) {
	h, rc := xRequest(t, acceptWithButton)
	rc.mu.Lock()
	rc.acceptErr = errors.New("fixture: accept refused")
	rc.mu.Unlock()
	if res := h.ok("send", map[string]any{"chat": xDMChat, "key": "req-fail", "text": "fixture", "pressed": true}); res["status"] != core.StatusNotDone {
		t.Fatalf("a send whose accept failed: %v", res)
	}
	requests, accepts := rc.seen()
	if len(accepts) != 1 || len(requests) != 0 {
		t.Fatalf("the connector got accepts %v and messages %v", accepts, requests)
	}
	if h.countWritten("send ") != 0 {
		t.Fatalf("the text reached X: %v", h.conn.written())
	}
	if !h.session().messageRequest(context.Background(), xDMKey) {
		t.Error("a failed accept took the Chat out of the request")
	}
	if row := h.chatRow(xDMChat); row["writable"] != false || row["sendable"] != true {
		t.Errorf("after the failed accept the row reads writable %v, sendable %v", row["writable"], row["sendable"])
	}
}

// An X message request takes no send unless the connector says it accepts
// a request by a separate call: with no word, or with the message only,
// nothing goes and nothing is accepted.
func TestXRequestSendNeedsTheConnectorsWord(t *testing.T) {
	for name, caps := range map[string]*event.MessageRequestFeatures{
		"no word":          nil,
		"message only":     acceptWithMessage,
		"partly supported": {AcceptWithButton: event.CapLevelPartialSupport},
	} {
		t.Run(name, func(t *testing.T) {
			h, rc := xRequest(t, caps)
			if row := h.chatRow(xDMChat); row["sendable"] != false || row["writable"] != false {
				t.Errorf("the request reads sendable %v, writable %v", row["sendable"], row["writable"])
			}
			if h.session().CanSendToRequest(xDM) {
				t.Error("CanSendToRequest is true")
			}
			if _, code := h.call("send", map[string]any{"chat": xDMChat, "key": "k", "text": "fixture", "pressed": true}); code != protocol.CodeNotOwnChat {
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
				t.Errorf("writes reached X: %v", w)
			}
		})
	}
}

// deliver holds the rule without core: in an X message request only a text
// message passes, and nothing else is accepted on its way. An edit, a file,
// an emote, a reaction and a removal are sure refusals.
func TestXDeliverTakesOnlyTextInAMessageRequest(t *testing.T) {
	h, rc := xRequest(t, acceptWithButton)
	sess := h.session()
	ctx := context.Background()
	login := sess.login()
	room := roomIDFor(xDMKey)
	mine, _ := sess.st.FirstPart(xDM, "x-dm-2")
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
	if requests, accepts := rc.seen(); len(requests) != 1 || requests[0] || len(accepts) != 1 {
		t.Errorf("the connector got messages %v and accepts %v", requests, accepts)
	}
}
