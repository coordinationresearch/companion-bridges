package bridge

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// LinkedIn fixtures: invented profile IDs in the connector's shape.
const (
	liNew       = "ACoAAInventedNew00000000000000000000000"
	liExisting  = "ACoAAInventedOld00000000000000000000000"
	liQuiet     = "ACoAAInventedQuiet000000000000000000000"
	liFailing   = "ACoAAInventedFail0000000000000000000000"
	liDMChat    = "linkedin##" + xAccount + "##" + xDM
	liAccountID = "linkedin:" + xAccount
	liNewGroup  = "urn:li:msg_conversation:invented-group"
)

// liFake is the LinkedIn Adapter on the fake X connector: every rule the
// real Adapter opts in to comes from the embedded LinkedIn, and only what
// needs a real LinkedIn client is replaced.
type liFake struct {
	LinkedIn
	conn *xConn
}

func (a liFake) Flows() []core.Flow                            { return X{}.Flows() }
func (a liFake) Connector() (bridgev2.NetworkConnector, error) { return a.conn, nil }
func (liFake) Self(*bridgev2.UserLogin) networkid.UserID       { return xAccount }

// liMaker is the fake client with LinkedIn's start of a one-to-one Chat. A
// member with no conversation gets a new one, and its "New chat" reaches the
// account a moment after the call answers, as LinkedIn's realtime event
// does. liExisting has the fixture's one-to-one Chat. liQuiet gets a new
// conversation whose opening never arrives, and liFailing an error after
// the connector may have sent.
type liMaker struct {
	*xClient
}

func (c *liMaker) ResolveIdentifier(context.Context, string, bool) (*bridgev2.ResolveIdentifierResponse, error) {
	return nil, errors.New("the program resolves no identifier")
}

func (c *liMaker) CreateChatWithGhost(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.CreateChatResponse, error) {
	c.conn.wrote("start " + string(ghost.ID))
	switch ghost.ID {
	case liExisting:
		return &bridgev2.CreateChatResponse{PortalKey: xDMKey}, nil
	case liFailing:
		return nil, errors.New("fixture timeout")
	}
	if err, ok := liRefusals[string(ghost.ID)]; ok {
		return nil, err
	}
	key := networkid.PortalKey{ID: networkid.PortalID("urn:li:msg_conversation:" + string(ghost.ID)), Receiver: xAccount}
	if ghost.ID == liNew {
		c.conn.mu.Lock()
		login := c.conn.login
		c.conn.mu.Unlock()
		go func() {
			time.Sleep(100 * time.Millisecond)
			login.QueueRemoteEvent(&simplevent.Message[*bridgev2.ConvertedMessage]{
				EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventMessage, PortalKey: key, Sender: c.sender(xAccount), Timestamp: time.Now()},
				ID:        "li-opening-1", Data: textMessage("New chat"),
				ConvertMessageFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data *bridgev2.ConvertedMessage) (*bridgev2.ConvertedMessage, error) {
					return data, nil
				},
			})
		}()
	}
	return &bridgev2.CreateChatResponse{
		PortalKey: key,
		PortalInfo: &bridgev2.ChatInfo{Type: ptr.Ptr(database.RoomTypeDM), Members: &bridgev2.ChatMemberList{
			IsFull: true, OtherUserID: ghost.ID,
			MemberMap: bridgev2.ChatMemberMap{xAccount: c.member(xAccount), ghost.ID: c.member(ghost.ID)},
		}},
	}, nil
}

// liRefused is an invented profile ID whose create the fixture fails with
// err, wrapped as the connector wraps a failed create.
func liRefused(tag string) string {
	return (liPrefix + tag + strings.Repeat("0", len(liFailing)))[:len(liFailing)]
}

const liPrefix = "ACoAAInvented"

func liCreateError(err error) error {
	return fmt.Errorf("%w: %w", bridgev2.RespError(mautrix.MUnknown.WithMessage("LinkedIn rejected the request")), fmt.Errorf("failed to create dm chat: %w", err))
}

// liRefusals are the errors the fixture's create gives, by member.
var liRefusals = map[string]error{
	liRefused("R403"): liCreateError(&linkedingo.ResponseError{StatusCode: 403, Code: "FIXTURE_CANT_MESSAGE"}),
	liRefused("R400"): liCreateError(&linkedingo.ResponseError{StatusCode: 400}),
	liRefused("R429"): liCreateError(&linkedingo.ResponseError{StatusCode: 429}),
	liRefused("R401"): liCreateError(&linkedingo.ResponseError{StatusCode: 401}),
	liRefused("R999"): liCreateError(&linkedingo.ResponseError{StatusCode: 999}),
	liRefused("R500"): liCreateError(&linkedingo.ResponseError{StatusCode: 500}),
	liRefused("R302"): liCreateError(&linkedingo.ResponseError{StatusCode: 302}),
	liRefused("Late"): liCreateError(context.DeadlineExceeded),
	liRefused("Wire"): liCreateError(&url.Error{Op: "Post", URL: "https://fixture.invalid", Err: errors.New("fixture reset")}),
}

// CreateGroup makes a group as LinkedIn's connector does: the info names only
// the members it was given, and its "New chat" arrives a moment later. A
// member liRefusals names fails it.
func (c *liMaker) CreateGroup(ctx context.Context, params *bridgev2.GroupCreateParams) (*bridgev2.CreateChatResponse, error) {
	c.conn.wrote("group " + params.Name.Name)
	members := bridgev2.ChatMemberMap{}
	for _, p := range params.Participants {
		if err, ok := liRefusals[string(p)]; ok {
			return nil, err
		}
		members[p] = c.member(p)
	}
	key := networkid.PortalKey{ID: liNewGroup, Receiver: xAccount}
	c.conn.mu.Lock()
	login := c.conn.login
	c.conn.mu.Unlock()
	go func() {
		time.Sleep(100 * time.Millisecond)
		login.QueueRemoteEvent(&simplevent.Message[*bridgev2.ConvertedMessage]{
			EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventMessage, PortalKey: key, Sender: c.sender(xAccount), Timestamp: time.Now()},
			ID:        "li-opening-g", Data: textMessage("New chat"),
			ConvertMessageFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data *bridgev2.ConvertedMessage) (*bridgev2.ConvertedMessage, error) {
				return data, nil
			},
		})
	}()
	return &bridgev2.CreateChatResponse{PortalKey: key, PortalInfo: &bridgev2.ChatInfo{
		Type: ptr.Ptr(database.RoomTypeDefault), Name: ptr.Ptr(params.Name.Name), Members: &bridgev2.ChatMemberList{MemberMap: members},
	}}, nil
}

func liSignedIn(t *testing.T) *xHarness {
	t.Helper()
	h := startFake(t, "linkedin", func(conn *xConn) Adapter {
		conn.wrap = func(c *xClient) bridgev2.NetworkAPI { return &liMaker{xClient: c} }
		return liFake{conn: conn}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	now := time.Now()
	h.message(xDMKey, "li-dm-1", xOther, textMessage("fixture from them"), now.Add(-2*time.Minute))
	h.message(xDMKey, "li-dm-2", xAccount, textMessage("fixture from me"), now.Add(-time.Minute))
	return h
}

func (h *xHarness) countWritten(prefix string) int {
	n := 0
	for _, w := range h.conn.written() {
		if strings.HasPrefix(w, prefix) {
			n++
		}
	}
	return n
}

// LinkedIn's chats.create starts the one-to-one Chat with one profile ID,
// deletes the connector's "New chat" for everyone, and records that Chat as
// one a create gave: a send, a reaction and a read mark go there.
func TestLinkedInChatsCreate(t *testing.T) {
	h := liSignedIn(t)
	oldWait := openingWait
	openingWait = 2 * time.Second
	t.Cleanup(func() { openingWait = oldWait })

	if got := h.ok("hello", nil)["networks"].([]any)[0].(map[string]any)["writes"]; got != core.WritesExistingAndCreatedChats {
		t.Fatalf("hello says LinkedIn writes %v", got)
	}
	// Before any create, the Chat LinkedIn sent takes no edit or delete.
	if _, code := h.call("delete", map[string]any{"chat": liDMChat, "key": "before", "message": "li-dm-2"}); code != protocol.CodeNotOwnChat {
		t.Fatalf("a delete before any create answered %q", code)
	}

	// Numbers, a group of one, a group with no name, a malformed ID and the account itself are
	// refused before anything reaches LinkedIn.
	for _, c := range []struct {
		members []string
		name    any
	}{
		{[]string{"+15555550102"}, nil},
		{[]string{liNew}, "Test Group"},
		{[]string{liNew, liExisting}, nil},
		{[]string{"ACoAAshort"}, nil},
		{[]string{"ACoAAInvented/0000000000000000000000000"}, nil},
		{[]string{"BCoAAInventedNew00000000000000000000000"}, nil},
		{[]string{xAccount}, nil},
	} {
		params := map[string]any{"account": liAccountID, "key": "refused", "members": c.members}
		if c.name != nil {
			params["name"] = c.name
		}
		if _, code := h.call("chats.create", params); code != protocol.CodeBadRequest {
			t.Errorf("%v %v answered %q", c.members, c.name, code)
		}
	}
	if st := h.ok("send.status", map[string]any{"account": liAccountID, "key": "refused"}); st["status"] != core.StatusNeverStarted {
		t.Errorf("a refused create stored its key: %v", st)
	}
	if w := h.conn.written(); len(w) != 0 {
		t.Fatalf("a refused create reached LinkedIn: %v", w)
	}

	// A new conversation: the Chat, and its opening deleted for everyone.
	res := h.ok("chats.create", map[string]any{"account": liAccountID, "key": "new", "members": []string{liNew}})
	if res["status"] != core.StatusDone {
		t.Fatalf("create: %v", res)
	}
	result := res["result"].(map[string]any)
	chat := result["chat"].(string)
	if chat != "linkedin##"+xAccount+"##urn:li:msg_conversation:"+liNew {
		t.Fatalf("new Chat %q", chat)
	}
	opening, _ := result["opening"].(map[string]any)
	if opening == nil || opening["message"] != "li-opening-1" || opening["deleted"] != true {
		t.Fatalf("opening %v", result["opening"])
	}
	if h.countWritten("delete urn:li:msg_conversation:"+liNew) != 1 {
		t.Fatalf("the opening was deleted %v", h.conn.written())
	}
	if res := h.ok("send", map[string]any{"chat": chat, "key": "new-send", "text": "fixture"}); res["status"] != core.StatusDone {
		t.Fatalf("send to the new Chat: %v", res)
	}
	h.ok("markRead", map[string]any{"chat": chat, "key": "new-read", "up_to": "li-opening-1"})

	// The same key answers the same Chat and starts nothing more.
	again := h.ok("chats.create", map[string]any{"account": liAccountID, "key": "new", "members": []string{liNew}})
	if again["result"].(map[string]any)["chat"] != chat || h.countWritten("start ") != 1 {
		t.Fatalf("the retried key: %v, %v", again, h.conn.written())
	}

	// Only that Chat is a created one: the other still takes no delete.
	if _, code := h.call("delete", map[string]any{"chat": liDMChat, "key": "still-shut", "message": "li-dm-2"}); code != protocol.CodeNotOwnChat {
		t.Fatalf("a Chat no create gave answered %q", code)
	}
	created := map[string]bool{}
	for _, c := range h.ok("chats.list", map[string]any{"account": liAccountID})["chats"].([]any) {
		row := c.(map[string]any)
		created[row["id"].(string)], _ = row["created_chat"].(bool)
	}
	if !created[chat] || created[liDMChat] {
		t.Fatalf("created_chat in chats.list: %v", created)
	}

	// A conversation that was there: its Chat, with no opening to delete, and
	// the gate opens for it too, since a create gave it.
	res = h.ok("chats.create", map[string]any{"account": liAccountID, "key": "old", "members": []string{liExisting}})
	if res["status"] != core.StatusDone || res["result"].(map[string]any)["chat"] != liDMChat || res["result"].(map[string]any)["opening"] != nil {
		t.Fatalf("the existing Chat: %v", res)
	}
	if h.countWritten("delete ") != 1 {
		t.Fatalf("a Chat that was there had something deleted: %v", h.conn.written())
	}
	if res := h.ok("send", map[string]any{"chat": liDMChat, "key": "old-send", "text": "fixture"}); res["status"] != core.StatusDone {
		t.Fatalf("send to the Chat a create gave: %v", res)
	}
	if res := h.ok("react", map[string]any{"chat": liDMChat, "key": "old-react", "message": "li-dm-1", "emoji": "👍"}); res["status"] != core.StatusDone {
		t.Fatalf("react in the Chat a create gave: %v", res)
	}

	// No opening came in time: the Chat is still given, with nothing deleted.
	res = h.ok("chats.create", map[string]any{"account": liAccountID, "key": "quiet", "members": []string{liQuiet}})
	if res["status"] != core.StatusDone || res["result"].(map[string]any)["opening"] != nil || h.countWritten("delete ") != 1 {
		t.Fatalf("a create whose opening never came: %v %v", res, h.conn.written())
	}

	// A failure after the connector may have sent is unsure, never not done.
	if res := h.ok("chats.create", map[string]any{"account": liAccountID, "key": "failing", "members": []string{liFailing}}); res["status"] != core.StatusUnsure {
		t.Fatalf("a failed start: %v", res)
	}
	if h.countWritten("group ") != 0 {
		t.Fatalf("a group was asked for: %v", h.conn.written())
	}
}

// LinkedIn's chats.create makes a group with a name and two people or more,
// deletes the connector's "New chat", and opens the gate for the group. The
// account is in the member list, though the connector's answer leaves it out.
func TestLinkedInMakesAGroup(t *testing.T) {
	h := liSignedIn(t)
	oldWait := openingWait
	openingWait = 2 * time.Second
	t.Cleanup(func() { openingWait = oldWait })

	params := map[string]any{"account": liAccountID, "key": "group", "members": []string{liNew, liExisting}, "name": "Test Group"}
	res := h.ok("chats.create", params)
	if res["status"] != core.StatusDone {
		t.Fatalf("create: %v", res)
	}
	result := res["result"].(map[string]any)
	chat := result["chat"].(string)
	if chat != "linkedin##"+xAccount+"##"+liNewGroup {
		t.Fatalf("new group %q", chat)
	}
	if opening, _ := result["opening"].(map[string]any); opening == nil || opening["deleted"] != true {
		t.Fatalf("opening %v", result["opening"])
	}
	row := h.ok("chats.get", map[string]any{"chat": chat})["chat"].(map[string]any)
	if row["name"] != "Test Group" || row["created_chat"] != true || row["writable"] != true {
		t.Errorf("the group's row: %v", row)
	}
	ids := map[string]bool{}
	for _, m := range row["members"].([]any) {
		ids[m.(map[string]any)["id"].(string)] = true
	}
	if len(ids) != 3 || !ids[xAccount] || !ids[liNew] || !ids[liExisting] {
		t.Errorf("members %v", ids)
	}
	if res := h.ok("send", map[string]any{"chat": chat, "key": "group-send", "text": "fixture"}); res["status"] != core.StatusDone {
		t.Fatalf("send to the new group: %v", res)
	}
	if again := h.ok("chats.create", params); again["result"].(map[string]any)["chat"] != chat || h.countWritten("group ") != 1 {
		t.Fatalf("the retried key: %v, %v", again, h.conn.written())
	}

	// LinkedIn's own refusal is sure. Anything else leaves the group unsure,
	// and the same key never asks for a second one.
	for tag, want := range map[string]string{"R403": core.StatusNotDone, "R429": core.StatusNotDone, "R500": core.StatusUnsure, "Late": core.StatusUnsure} {
		params := map[string]any{"account": liAccountID, "key": "group-" + tag, "members": []string{liNew, liRefused(tag)}, "name": "Test Group"}
		before := h.countWritten("group ")
		for range 2 {
			if res := h.ok("chats.create", params); res["status"] != want {
				t.Errorf("%s answered %v, want %s", tag, res, want)
			}
		}
		if n := h.countWritten("group ") - before; n != 1 {
			t.Errorf("%s asked LinkedIn %d times", tag, n)
		}
	}
}

// The store keeps the record of a Chat a create gave, and the Chat's
// removal takes it away.
func TestLinkedInCreatedChatGoesWithItsHistory(t *testing.T) {
	h := liSignedIn(t)
	oldWait := openingWait
	openingWait = 200 * time.Millisecond
	t.Cleanup(func() { openingWait = oldWait })
	h.ok("chats.create", map[string]any{"account": liAccountID, "key": "old", "members": []string{liExisting}})
	sess := h.session()
	if !sess.IsCreatedChat(xDM) {
		t.Fatal("the Chat a create gave is not recorded")
	}
	if !sess.st.IsCreated(xDM) {
		t.Fatal("the store holds no record")
	}
	if err := sess.st.DeleteChat(xDM); err != nil {
		t.Fatal(err)
	}
	if sess.IsCreatedChat(xDM) || sess.st.IsCreated(xDM) {
		t.Fatal("removing the Chat kept the record")
	}
}

// Any Chat LinkedIn sent takes a mark read, a send, a reply and a reaction,
// and says so (writable), until it is a message request (the Owner's
// decision of 2026-12-06). A request then takes a read mark, and a text send
// only where the connector accepts it with the message.
func TestLinkedInWritesToTheChatsItSent(t *testing.T) {
	h := liSignedIn(t)
	writable := func() any {
		return h.ok("chats.get", map[string]any{"chat": liDMChat})["chat"].(map[string]any)["writable"]
	}
	if writable() != true {
		t.Fatalf("a Chat LinkedIn sent reads writable %v", writable())
	}
	if res := h.ok("markRead", map[string]any{"chat": liDMChat, "key": "read", "up_to": "li-dm-2"}); res["status"] != core.StatusDone {
		t.Fatalf("mark read: %v", res)
	}
	if n := h.ok("chats.get", map[string]any{"chat": liDMChat})["chat"].(map[string]any)["unread"]; n != float64(0) {
		t.Errorf("unread after the mark: %v", n)
	}
	for _, c := range []struct {
		method string
		params map[string]any
	}{
		{"send", map[string]any{"text": "fixture"}},
		{"send", map[string]any{"text": "fixture", "reply_to": "li-dm-1"}},
		{"react", map[string]any{"message": "li-dm-1", "emoji": "👍"}},
		{"unreact", map[string]any{"message": "li-dm-1"}},
	} {
		c.params["chat"], c.params["key"] = liDMChat, fmt.Sprint(c.method, len(c.params), c.params["reply_to"])
		if res := h.ok(c.method, c.params); res["status"] != core.StatusDone {
			t.Errorf("%s: %v", c.method, res)
		}
	}
	before := len(h.conn.written())
	for _, c := range []struct {
		method string
		params map[string]any
	}{
		{"edit", map[string]any{"message": "li-dm-2", "text": "fixture changed"}},
		{"delete", map[string]any{"message": "li-dm-2"}},
	} {
		c.params["chat"], c.params["key"] = liDMChat, "k-"+c.method
		if _, code := h.call(c.method, c.params); code != protocol.CodeNotOwnChat {
			t.Errorf("%s answered %q", c.method, code)
		}
	}
	sess := h.session()
	portal, err := sess.br.GetExistingPortalByKey(context.Background(), xDMKey)
	if err != nil || portal == nil {
		t.Fatalf("portal: %v %v", portal, err)
	}
	portal.MessageRequest = true
	readable := func() any {
		return h.ok("chats.get", map[string]any{"chat": liDMChat})["chat"].(map[string]any)["readable"]
	}
	if writable() != false || readable() != true {
		t.Errorf("a message request reads writable %v, readable %v", writable(), readable())
	}
	// The fake connector does not say a message accepts a request, as
	// mautrix-linkedin does, so a send stays shut here too
	// (TestLinkedInSendAcceptsAMessageRequest has the connector's word).
	if s := h.ok("chats.get", map[string]any{"chat": liDMChat})["chat"].(map[string]any)["sendable"]; s != false {
		t.Errorf("a message request with no word from the connector reads sendable %v", s)
	}
	for method, params := range map[string]map[string]any{"send": {"text": "fixture"}, "react": {"message": "li-dm-1", "emoji": "👍"}, "edit": {"message": "li-dm-2", "text": "fixture changed"}, "delete": {"message": "li-dm-2"}} {
		params["chat"], params["key"] = liDMChat, "request-"+method
		if _, code := h.call(method, params); code != protocol.CodeNotOwnChat {
			t.Errorf("%s in a message request answered %q", method, code)
		}
	}
	if got := h.conn.written(); len(got) != before {
		t.Errorf("refused writes reached LinkedIn: %v", got[before:])
	}
	// A read mark reaches it, the Owner's opening of a request in Companion,
	// and leaves it a request.
	if res := h.ok("markRead", map[string]any{"chat": liDMChat, "key": "request-markRead", "up_to": "li-dm-2"}); res["status"] != core.StatusDone {
		t.Fatalf("mark read in a message request: %v", res)
	}
	if got := h.conn.written(); len(got) != before+1 || got[before] != "read "+string(xDMKey.ID) {
		t.Errorf("LinkedIn got %v after the read mark, want one read", got[before:])
	}
	if !portal.MessageRequest {
		t.Error("the read mark took the Chat out of the request")
	}
}

// liReplier asks for the message a reply answers as the LinkedIn connector
// does, and keeps the words it would quote.
type liReplier struct {
	*xClient
	quoted []string
}

func (c *liReplier) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	if msg.ReplyTo != nil {
		evt, err := c.conn.br.Matrix.GhostIntent(xAccount).GetEvent(ctx, msg.Event.RoomID, msg.ReplyTo.MXID)
		if err != nil {
			return nil, err
		}
		c.quoted = append(c.quoted, evt.Content.AsMessage().Body)
	}
	return c.xClient.HandleMatrixMessage(ctx, msg)
}

// A LinkedIn reply carries the words it answers: the connector drops the
// quote, and sends a plain message, when it can't read them.
func TestLinkedInReplyHasItsQuote(t *testing.T) {
	var client *liReplier
	h := startFake(t, "linkedin", func(conn *xConn) Adapter {
		conn.wrap = func(c *xClient) bridgev2.NetworkAPI { client = &liReplier{xClient: c}; return client }
		return liFake{conn: conn}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	h.message(xDMKey, "li-dm-1", xOther, textMessage("fixture from them"), time.Now().Add(-time.Minute))
	if res := h.ok("send", map[string]any{"chat": liDMChat, "key": "r", "text": "fixture", "reply_to": "li-dm-1"}); res["status"] != core.StatusDone {
		t.Fatalf("reply: %v", res)
	}
	if len(client.quoted) != 1 || client.quoted[0] != "fixture from them" {
		t.Errorf("the connector quoted %q", client.quoted)
	}
}

// A create LinkedIn answered with a refusal sent nothing: its one request
// makes the conversation and its "New chat" together, and LinkedIn refused
// it. It answers not_done with why, and is never asked of LinkedIn again.
// Anything short of LinkedIn's own 4xx or 999 stays unsure.
func TestLinkedInChatsCreateRefused(t *testing.T) {
	h := liSignedIn(t)
	for _, c := range []struct {
		tag, reason string
		status      float64
	}{
		{"R403", core.RefusalRefused, 403},
		{"R400", core.RefusalRefused, 400},
		{"R429", core.RefusalRateLimited, 429},
		{"R401", core.RefusalSignedOut, 401},
		{"R999", core.RefusalBlocked, 999},
	} {
		params := map[string]any{"account": liAccountID, "key": "refused-" + c.tag, "members": []string{liRefused(c.tag)}}
		for try := 0; try < 2; try++ {
			res := h.ok("chats.create", params)
			result, _ := res["result"].(map[string]any)
			refusal, _ := result["refusal"].(map[string]any)
			if res["status"] != core.StatusNotDone || refusal["reason"] != c.reason || refusal["status"] != c.status || len(refusal) != 2 {
				t.Fatalf("%s, try %d: %v", c.tag, try, res)
			}
		}
		if n := h.countWritten("start " + liRefused(c.tag)); n != 1 {
			t.Fatalf("%s reached LinkedIn %d times", c.tag, n)
		}
	}
	for _, tag := range []string{"R500", "R302", "Late", "Wire"} {
		res := h.ok("chats.create", map[string]any{"account": liAccountID, "key": "unsure-" + tag, "members": []string{liRefused(tag)}})
		if res["status"] != core.StatusUnsure {
			t.Fatalf("%s: %v", tag, res)
		}
	}
}
