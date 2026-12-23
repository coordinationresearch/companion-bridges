package bridge

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/util/ptr"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// waFake is the WhatsApp Adapter on the fake X connector: every rule the
// real Adapter opts in to comes from the embedded WhatsApp, and only what
// needs a real WhatsApp client is replaced. It owns no Chat, so every write
// that works here works in a Chat with someone else.
type waFake struct {
	WhatsApp
	conn *xConn
}

func (a waFake) Flows() []core.Flow                                   { return X{}.Flows() }
func (a waFake) Connector() (bridgev2.NetworkConnector, error)        { return a.conn, nil }
func (waFake) OwnChats(*bridgev2.UserLogin) []networkid.PortalID      { return nil }
func (waFake) IsOwnChat(*bridgev2.UserLogin, networkid.PortalID) bool { return false }
func (waFake) Self(*bridgev2.UserLogin) networkid.UserID              { return xAccount }
func (waFake) HistoryComplete(context.Context, *bridgev2.UserLogin, networkid.PortalID) bool {
	return false
}
func (waFake) Watch(*bridgev2.UserLogin, func(int)) {}

const (
	waDMChat    = "whatsapp##" + xAccount + "##" + xDM
	waGroupChat = "whatsapp##" + xAccount + "##" + xGroup
	waAccountID = "whatsapp:" + xAccount
)

// waSignedInWithChats is xSignedInWithChats on the WhatsApp Adapter.
func waSignedInWithChats(t *testing.T) *xHarness {
	t.Helper()
	h := startFake(t, "whatsapp", func(conn *xConn) Adapter { return waFake{conn: conn} })
	t.Cleanup(h.svc.Close)
	h.signIn()
	now := time.Now()
	h.message(xDMKey, "x-dm-1", xOther, textMessage("fixture from them"), now.Add(-3*time.Minute))
	h.message(xDMKey, "x-dm-2", xAccount, textMessage("fixture from me"), now.Add(-2*time.Minute))
	h.message(xGroupKey, "x-g-1", xThird, textMessage("fixture in the group"), now.Add(-time.Minute))
	h.message(xGroupKey, "x-g-2", xAccount, textMessage("fixture of mine in the group"), now.Add(-30*time.Second))
	return h
}

// On WhatsApp a send, a reply, a file, a reaction, taking it back and a
// read mark all work in a one-to-one Chat and a group with someone else,
// and each reaches the Network once.
func TestWhatsAppWritesToAnyChat(t *testing.T) {
	h := waSignedInWithChats(t)
	file := filepath.Join(filepath.Dir(h.dir), "fixture.txt")
	if err := os.WriteFile(file, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ chat, portal, theirs string }{{waDMChat, xDM, "x-dm-1"}, {waGroupChat, xGroup, "x-g-1"}} {
		writes := []struct {
			method string
			params map[string]any
			want   string
		}{
			{"send", map[string]any{"chat": c.chat, "key": "s-" + c.portal, "text": "fixture"}, "send " + c.portal},
			{"send", map[string]any{"chat": c.chat, "key": "r-" + c.portal, "text": "fixture reply", "reply_to": c.theirs}, "send " + c.portal},
			{"send", map[string]any{"chat": c.chat, "key": "f-" + c.portal, "file": map[string]any{"path": file, "name": "fixture.txt", "mime": "text/plain"}}, "send " + c.portal},
			{"react", map[string]any{"chat": c.chat, "key": "re-" + c.portal, "message": c.theirs, "emoji": "👍"}, "react " + c.portal + " " + c.theirs},
			{"unreact", map[string]any{"chat": c.chat, "key": "un-" + c.portal, "message": c.theirs}, "unreact " + c.portal + " " + c.theirs},
			{"markRead", map[string]any{"chat": c.chat, "key": "m-" + c.portal, "up_to": c.theirs}, "read " + c.portal},
		}
		for _, w := range writes {
			before := len(h.conn.written())
			res, code := h.call(w.method, w.params)
			if code != "" || res["status"] != core.StatusDone {
				t.Errorf("%s in %s: %v %q", w.method, c.chat, res, code)
				continue
			}
			got := h.conn.written()[before:]
			if len(got) != 1 || got[0] != w.want {
				t.Errorf("%s in %s reached the Network as %v, want %q", w.method, c.chat, got, w.want)
			}
		}
		// The other rules hold: one emoji only, and no edit or delete of
		// someone else's message.
		if _, code := h.call("react", map[string]any{"chat": c.chat, "key": "two-" + c.portal, "message": c.theirs, "emoji": "👍👍"}); code != protocol.CodeBadRequest {
			t.Errorf("two emoji in %s answered %q", c.chat, code)
		}
		if _, code := h.call("edit", map[string]any{"chat": c.chat, "key": "e-" + c.portal, "message": c.theirs, "text": "fixture edit"}); code != protocol.CodeBadRequest {
			t.Errorf("edit of someone else's message in %s answered %q", c.chat, code)
		}
		if _, code := h.call("delete", map[string]any{"chat": c.chat, "key": "d-" + c.portal, "message": c.theirs}); code != protocol.CodeBadRequest {
			t.Errorf("delete of someone else's message in %s answered %q", c.chat, code)
		}
	}
	// A key is still a key: sent again it answers what it did, and sends nothing.
	before := len(h.conn.written())
	if res := h.ok("send", map[string]any{"chat": waDMChat, "key": "s-" + xDM, "text": "fixture"}); res["status"] != core.StatusDone {
		t.Errorf("a repeated key: %v", res)
	}
	if len(h.conn.written()) != before {
		t.Error("a repeated key sent again")
	}
	if _, code := h.call("send", map[string]any{"chat": waGroupChat, "key": "s-" + xDM, "text": "fixture"}); code != protocol.CodeKeyReused {
		t.Errorf("a key reused in another Chat answered %q", code)
	}
}

// A Chat the Network holds as a message request takes no write but a read
// mark on WhatsApp either, and a Chat the Network never sent is refused
// before it is made.
func TestWhatsAppStillRefusesRequestsAndUnknownChats(t *testing.T) {
	h := waSignedInWithChats(t)
	markMessageRequest(t, h.session().br, xGroupKey)
	for _, m := range []string{"send", "react"} {
		params := map[string]any{"chat": waGroupChat, "key": "mr-" + m, "text": "fixture", "message": "x-g-1", "emoji": "👍"}
		if _, code := h.call(m, params); code != protocol.CodeNotOwnChat {
			t.Errorf("%s in a message request answered %q", m, code)
		}
	}
	unknown := "whatsapp##" + xAccount + "##5550000077"
	if _, code := h.call("send", map[string]any{"chat": unknown, "key": "unknown", "text": "fixture"}); code != protocol.CodeNotOwnChat {
		t.Errorf("send to a Chat the Network never sent answered %q", code)
	}
	if w := h.conn.written(); len(w) != 0 {
		t.Fatalf("refused writes reached the Network: %v", w)
	}
}

// waBook is the fake Network's answer to a number check: three numbers in
// the 555 range have accounts, one of them with no Chat yet.
var waBook = map[string]string{
	"+15555550102": xOther,
	"+15555550103": xThird,
	"+15555550104": "5550000004",
}

// waChecks records every number the fake Network was asked about.
type waChecks struct {
	mu    sync.Mutex
	asked [][]string
}

func (c *waChecks) all() [][]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([][]string(nil), c.asked...)
}

// waCheckingFake is waFake with a number check and a connector client that
// starts Chats.
type waCheckingFake struct {
	waFake
	checks *waChecks
}

func (a waCheckingFake) CheckPhones(_ context.Context, login *bridgev2.UserLogin, phones []string) ([]core.Contact, error) {
	if login == nil {
		return nil, errors.New("not signed in")
	}
	a.checks.mu.Lock()
	a.checks.asked = append(a.checks.asked, append([]string(nil), phones...))
	a.checks.mu.Unlock()
	var out []core.Contact
	for _, p := range phones {
		if user, ok := waBook[p]; ok {
			out = append(out, core.Contact{Phone: p, OnNetwork: true, User: user})
		}
	}
	return out, nil
}

// makerClient is the fake X client with the connector's calls for a new Chat.
type makerClient struct {
	*xClient
	mu     sync.Mutex
	groups int
}

func (c *makerClient) ResolveIdentifier(context.Context, string, bool) (*bridgev2.ResolveIdentifierResponse, error) {
	return nil, errors.New("the program resolves no identifier")
}

func (c *makerClient) CreateChatWithGhost(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.CreateChatResponse, error) {
	c.conn.wrote("start " + string(ghost.ID))
	if ghost.ID == xOther {
		return &bridgev2.CreateChatResponse{PortalKey: xDMKey}, nil
	}
	portal := networkid.PortalID(xAccount + "-" + string(ghost.ID))
	return &bridgev2.CreateChatResponse{
		PortalKey: networkid.PortalKey{ID: portal, Receiver: xAccount},
		PortalInfo: &bridgev2.ChatInfo{Type: ptr.Ptr(database.RoomTypeDM), Members: &bridgev2.ChatMemberList{
			IsFull: true, OtherUserID: ghost.ID,
			MemberMap: bridgev2.ChatMemberMap{xAccount: c.member(xAccount), ghost.ID: c.member(ghost.ID)},
		}},
	}, nil
}

func (c *makerClient) CreateGroup(ctx context.Context, params *bridgev2.GroupCreateParams) (*bridgev2.CreateChatResponse, error) {
	c.mu.Lock()
	c.groups++
	n := c.groups
	c.mu.Unlock()
	var names []string
	members := bridgev2.ChatMemberMap{xAccount: c.member(xAccount)}
	for _, p := range params.Participants {
		names = append(names, string(p))
		members[p] = c.member(p)
	}
	c.conn.wrote("group " + params.Name.Name + " " + strings.Join(names, ","))
	return &bridgev2.CreateChatResponse{
		PortalKey:  networkid.PortalKey{ID: networkid.PortalID("g-new-" + strconv.Itoa(n))},
		PortalInfo: &bridgev2.ChatInfo{Name: ptr.Ptr(params.Name.Name), Members: &bridgev2.ChatMemberList{IsFull: true, MemberMap: members}},
	}, nil
}

func waCheckingSignedIn(t *testing.T) (*xHarness, *waChecks) {
	t.Helper()
	checks := &waChecks{}
	h := startFake(t, "whatsapp", func(conn *xConn) Adapter {
		conn.wrap = func(c *xClient) bridgev2.NetworkAPI { return &makerClient{xClient: c} }
		return waCheckingFake{waFake: waFake{conn: conn}, checks: checks}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	h.message(xDMKey, "x-dm-1", xOther, textMessage("fixture from them"), time.Now().Add(-time.Minute))
	return h, checks
}

func (h *xHarness) chatCount() int {
	h.t.Helper()
	return len(h.ok("chats.list", map[string]any{"account": waAccountID})["chats"].([]any))
}

// contacts.check answers per number, opens no Chat, refuses a malformed or
// over-long request before anything goes out, reuses an answer, and stops an
// account past its limit.
func TestWhatsAppContactsCheck(t *testing.T) {
	h, checks := waCheckingSignedIn(t)
	chats := h.chatCount()
	res := h.ok("contacts.check", map[string]any{"account": waAccountID, "phones": []string{"+15555550102", "+15555550199", "+15555550102"}})
	got := res["contacts"].([]any)
	if len(got) != 2 {
		t.Fatalf("contacts: %v", got)
	}
	first, second := got[0].(map[string]any), got[1].(map[string]any)
	if first["phone"] != "+15555550102" || first["on_network"] != true || first["user"] != xOther {
		t.Errorf("a number on the Network: %v", first)
	}
	if second["phone"] != "+15555550199" || second["on_network"] != false || second["user"] != nil {
		t.Errorf("a number not on the Network: %v", second)
	}
	if a := checks.all(); len(a) != 1 || len(a[0]) != 2 {
		t.Fatalf("the Network was asked %v", a)
	}
	if h.chatCount() != chats || len(h.conn.written()) != 0 {
		t.Fatalf("a check opened a Chat or wrote: %v", h.conn.written())
	}

	bad := [][]string{
		nil,
		{"15555550102"},
		{"+05555550102"},
		{"+1555555O102"},
		{"+155"},
		{"+1555555010212345"},
		{"+15555550102", "not a number"},
	}
	var many []string
	for i := 0; i < core.MaxCheckPhones+1; i++ {
		many = append(many, "+1555555"+strconv.Itoa(1000+i))
	}
	bad = append(bad, many)
	for _, phones := range bad {
		if _, code := h.call("contacts.check", map[string]any{"account": waAccountID, "phones": phones}); code != protocol.CodeBadRequest {
			t.Errorf("%v answered %q", phones, code)
		}
	}
	if a := checks.all(); len(a) != 1 {
		t.Fatalf("a refused check reached the Network: %v", a)
	}

	// Asked again within the window, the answer comes from the first.
	h.ok("contacts.check", map[string]any{"account": waAccountID, "phones": []string{"+15555550199"}})
	if a := checks.all(); len(a) != 1 {
		t.Fatalf("a repeated number was asked again: %v", a)
	}

	// Two numbers are spent. Two batches of 20 bring the account to 42, a
	// third would pass 60, and 18 more reach it exactly.
	batch := func(from int, n int) []string {
		var out []string
		for i := 0; i < n; i++ {
			out = append(out, "+1555556"+strconv.Itoa(1000+from+i))
		}
		return out
	}
	h.ok("contacts.check", map[string]any{"account": waAccountID, "phones": batch(0, 20)})
	h.ok("contacts.check", map[string]any{"account": waAccountID, "phones": batch(20, 20)})
	if _, code := h.call("contacts.check", map[string]any{"account": waAccountID, "phones": batch(40, 20)}); code != protocol.CodeRateLimited {
		t.Fatalf("past the limit answered %q", code)
	}
	h.ok("contacts.check", map[string]any{"account": waAccountID, "phones": batch(40, 18)})
	if _, code := h.call("contacts.check", map[string]any{"account": waAccountID, "phones": batch(58, 1)}); code != protocol.CodeRateLimited {
		t.Fatalf("one past the limit answered %q", code)
	}
	if a := checks.all(); len(a) != 4 {
		t.Fatalf("the Network was asked %d times, want 4", len(a))
	}
	// A number answered before is still answered.
	h.ok("contacts.check", map[string]any{"account": waAccountID, "phones": []string{"+15555550102"}})
}

// chats.create finds or makes the one-to-one Chat, makes a group, answers a
// Chat ID that send takes, refuses members no check answered, and makes one
// group for a key however often it is sent.
func TestWhatsAppChatsCreate(t *testing.T) {
	h, checks := waCheckingSignedIn(t)
	create := func(key string, members []string, name any) (map[string]any, string) {
		params := map[string]any{"account": waAccountID, "key": key, "members": members}
		if name != nil {
			params["name"] = name
		}
		return h.call("chats.create", params)
	}
	chatOf := func(res map[string]any) string {
		t.Helper()
		if res["status"] != core.StatusDone {
			t.Fatalf("not done: %v", res)
		}
		return res["result"].(map[string]any)["chat"].(string)
	}

	// No check has answered these, or the check says no.
	for _, c := range []struct {
		members []string
		name    any
	}{
		{[]string{"5550000004"}, nil},
		{[]string{"+15555550199"}, nil},
		{[]string{"+15555550102", "5550000004"}, "Test Group"},
		{[]string{"+15555550102", "+15555550103"}, nil},
		{[]string{}, nil},
		{[]string{"+15555550102"}, "   "},
		{[]string{"not a number"}, nil},
	} {
		if _, code := create("refused", c.members, c.name); code != protocol.CodeBadRequest {
			t.Errorf("%v %v answered %q", c.members, c.name, code)
		}
	}
	var many []string
	for i := 0; i < core.MaxGroupMembers+1; i++ {
		many = append(many, "+1555557"+strconv.Itoa(1000+i))
	}
	if _, code := create("refused", many, "Test Group"); code != protocol.CodeBadRequest {
		t.Errorf("a group past the cap answered %q", code)
	}
	if st := h.ok("send.status", map[string]any{"account": waAccountID, "key": "refused"}); st["status"] != core.StatusNeverStarted {
		t.Errorf("a refused create stored its key: %v", st)
	}
	if w := h.conn.written(); len(w) != 0 {
		t.Fatalf("a refused create reached the Network: %v", w)
	}
	if a := checks.all(); len(a) != 1 || len(a[0]) != 1 || a[0][0] != "+15555550199" {
		t.Fatalf("the refusals asked the Network %v", a)
	}

	// The one-to-one Chat with someone checked first, and send follows.
	h.ok("contacts.check", map[string]any{"account": waAccountID, "phones": []string{"+15555550104"}})
	before := h.chatCount()
	chat := chatOf(h.ok("chats.create", map[string]any{"account": waAccountID, "key": "dm-new", "members": []string{"5550000004"}}))
	if chat != "whatsapp##"+xAccount+"##"+xAccount+"-5550000004" || h.chatCount() != before+1 {
		t.Fatalf("new one-to-one Chat %q, %d Chats", chat, h.chatCount())
	}
	if res := h.ok("send", map[string]any{"chat": chat, "key": "dm-new-send", "text": "fixture"}); res["status"] != core.StatusDone {
		t.Fatalf("send to the new Chat: %v", res)
	}

	// A number the check answers now finds the Chat that exists.
	if got := chatOf(h.ok("chats.create", map[string]any{"account": waAccountID, "key": "dm-old", "members": []string{"+15555550102"}})); got != waDMChat {
		t.Errorf("the existing Chat came back as %q", got)
	}

	// A group, once for its key.
	group, code := create("g1", []string{"+15555550102", "+15555550103"}, "Test Group Two")
	if code != "" {
		t.Fatalf("group: %s", code)
	}
	gchat := chatOf(group)
	if gchat != "whatsapp##"+xAccount+"##g-new-1" {
		t.Fatalf("group Chat %q", gchat)
	}
	again, code := create("g1", []string{"+15555550102", "+15555550103"}, "Test Group Two")
	if code != "" || chatOf(again) != gchat {
		t.Fatalf("the retried key: %v %q", again, code)
	}
	groups := 0
	for _, w := range h.conn.written() {
		if strings.HasPrefix(w, "group ") {
			groups++
			if w != "group Test Group Two "+xOther+","+xThird {
				t.Errorf("the group was made as %q", w)
			}
		}
	}
	if groups != 1 {
		t.Fatalf("%d groups for one key", groups)
	}
	if res := h.ok("send", map[string]any{"chat": gchat, "key": "g1-send", "text": "fixture"}); res["status"] != core.StatusDone {
		t.Fatalf("send to the new group: %v", res)
	}
	// A key a send used is not a create's.
	if _, code := create("g1-send", []string{"+15555550102"}, "Test Group Three"); code != protocol.CodeKeyReused {
		t.Errorf("a send's key answered %q", code)
	}
	if _, code := create("", []string{"+15555550102"}, nil); code != protocol.CodeKeyRequired {
		t.Errorf("no key answered %q", code)
	}
}

// Instagram, LinkedIn and X check no numbers, so a number to X's
// chats.create is a bad request. LinkedIn's chats.create is
// TestLinkedInChatsCreate's, and X's TestXChatsCreate's.
func TestOnlyWhatsAppChecksAndCreates(t *testing.T) {
	h := xSignedInWithChats(t)
	if _, code := h.call("contacts.check", map[string]any{"account": xAccountID, "phones": []string{"+15555550102"}}); code != protocol.CodeUnsupported {
		t.Errorf("contacts.check on X answered %q", code)
	}
	if _, code := h.call("chats.create", map[string]any{"account": xAccountID, "key": "x-create", "members": []string{"+15555550102"}}); code != protocol.CodeBadRequest {
		t.Errorf("chats.create on X answered %q", code)
	}
	for _, ad := range []Adapter{NewInstagram(), LinkedIn{}, X{}} {
		if _, ok := ad.(PhoneChecker); ok || writesAnyChat(ad) {
			t.Errorf("%s checks numbers or writes to any Chat", ad.Name())
		}
	}
	if w := h.conn.written(); len(w) != 0 {
		t.Fatalf("X was written to: %v", w)
	}
}

// hello says what each Network lets out: WhatsApp any Chat, Instagram and
// Slack any Chat they sent, LinkedIn and X those and the Chats chats.create
// gave.
func TestHelloSaysWhatEachNetworkWrites(t *testing.T) {
	for _, c := range []struct {
		ad   Adapter
		want string
	}{{WhatsApp{}, "any_chat"}, {NewInstagram(), "existing_chats"}, {Slack{}, "existing_chats"}, {LinkedIn{}, "existing_and_created_chats"}, {X{}, "existing_and_created_chats"}} {
		n := &Network{Adapter: c.ad}
		if got := core.WritesOf(n); got != c.want {
			t.Errorf("%s writes %q, want %q", c.ad.Name(), got, c.want)
		}
	}
	// Instagram and Slack start no one-to-one Chat, and make groups.
	for _, ad := range []Adapter{WhatsApp{}, LinkedIn{}, X{}, NewInstagram(), Slack{}} {
		if !(&Session{ad: ad}).CreatesChats() {
			t.Errorf("%s starts no Chats", ad.Name())
		}
	}
	for _, c := range []struct {
		ad   Adapter
		want *core.GroupRule
	}{
		{WhatsApp{}, &core.GroupRule{Name: "required", Least: 1, Most: 20}}, {LinkedIn{}, &core.GroupRule{Name: "required", Least: 2, Most: 20}},
		{NewInstagram(), &core.GroupRule{Name: "optional", Least: 2, Most: 20}}, {Slack{}, &core.GroupRule{Name: "none", Least: 2, Most: 8}},
		{X{}, &core.GroupRule{Name: "optional", Least: 2, Most: 20}},
	} {
		if got := core.GroupsOf(&Network{Adapter: c.ad}); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s groups %v, want %v", c.ad.Name(), got, c.want)
		}
	}
}

// contactsFrom pairs each number with whatsmeow's answer by its query, and
// takes a number with no answer, or one not registered, as not on WhatsApp.
func TestContactsFromWhatsAppAnswers(t *testing.T) {
	resp := []types.IsOnWhatsAppResponse{
		{Query: "+15555550102", IsIn: true, JID: types.NewJID("15555550102", types.DefaultUserServer)},
		{Query: "+15555550103", IsIn: true, JID: types.NewJID("155555501039999", types.HiddenUserServer)},
		{Query: "+15555550104", IsIn: false, JID: types.NewJID("15555550104", types.DefaultUserServer)},
	}
	got := contactsFrom([]string{"+15555550102", "+15555550103", "+15555550104", "+15555550105"}, resp)
	want := []core.Contact{
		{Phone: "+15555550102", OnNetwork: true, User: "15555550102"},
		{Phone: "+15555550103", OnNetwork: true, User: "lid-155555501039999"},
		{Phone: "+15555550104"},
		{Phone: "+15555550105"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}
