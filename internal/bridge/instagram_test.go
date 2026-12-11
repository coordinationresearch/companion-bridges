package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.mau.fi/mautrix-meta/pkg/igconnector"
	"go.mau.fi/util/configupgrade"
	"go.mau.fi/util/jsontime"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Invented Instagram IDs. The two accounts stand for the Owner's two, and
// the others for people who are not signed in here.
const (
	igMain    = "5555550101"
	igSecond  = "5555550102"
	igPerson  = "5555550123"
	igPerson2 = "5555550124"
	igGroup   = "5555550199"
	// A Chat Instagram never sent, which the store does not hold.
	igNeverSent = "5555550177"
)

// igFake is a Network shaped like Instagram's connector: one-to-one Chats
// are keyed by the other person's number, and a Chat the fake was told is
// one-to-one comes back as such from GetChatInfo. It records every write
// bridgev2 hands it, by kind and Chat.
type igFake struct {
	mu    sync.Mutex
	calls []string
	dms   map[networkid.PortalID]bool
	n     int
}

func newIGFake() *igFake {
	return &igFake{dms: map[networkid.PortalID]bool{igMain: true, igSecond: true, igPerson: true, igPerson2: true}}
}

func (f *igFake) note(call string) {
	f.mu.Lock()
	f.calls = append(f.calls, call)
	f.mu.Unlock()
}

func (f *igFake) written() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func (f *igFake) Init(*bridgev2.Bridge)       {}
func (f *igFake) Start(context.Context) error { return nil }
func (f *igFake) GetName() bridgev2.BridgeName {
	return bridgev2.BridgeName{DisplayName: "Fixture", NetworkID: "fixture", BeeperBridgeType: "fixture"}
}
func (f *igFake) GetDBMetaTypes() database.MetaTypes { return database.MetaTypes{} }
func (f *igFake) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{}
}
func (f *igFake) GetConfig() (string, any, configupgrade.Upgrader) { return "", nil, nil }
func (f *igFake) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	login.Client = &igFakeClient{f: f, login: login}
	return nil
}
func (f *igFake) GetLoginFlows() []bridgev2.LoginFlow { return nil }
func (f *igFake) CreateLogin(context.Context, *bridgev2.User, string) (bridgev2.LoginProcess, error) {
	return nil, errors.New("the fixture has no sign-in")
}
func (f *igFake) GetBridgeInfoVersion() (info, capabilities int) { return 1, 1 }

type igFakeClient struct {
	f     *igFake
	login *bridgev2.UserLogin
}

var (
	_ bridgev2.EditHandlingNetworkAPI        = (*igFakeClient)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI   = (*igFakeClient)(nil)
	_ bridgev2.ReactionHandlingNetworkAPI    = (*igFakeClient)(nil)
	_ bridgev2.ReadReceiptHandlingNetworkAPI = (*igFakeClient)(nil)
)

func (c *igFakeClient) Connect(context.Context)      {}
func (c *igFakeClient) Disconnect()                  {}
func (c *igFakeClient) IsLoggedIn() bool             { return true }
func (c *igFakeClient) LogoutRemote(context.Context) {}
func (c *igFakeClient) IsThisUser(_ context.Context, user networkid.UserID) bool {
	return string(user) == string(c.login.ID)
}

func (c *igFakeClient) GetChatInfo(_ context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	self := networkid.UserID(c.login.ID)
	members := &bridgev2.ChatMemberList{IsFull: true, MemberMap: bridgev2.ChatMemberMap{}}
	members.MemberMap.Add(bridgev2.ChatMember{EventSender: bridgev2.EventSender{IsFromMe: true, Sender: self}, Membership: event.MembershipJoin})
	if c.f.dms[portal.ID] {
		other := networkid.UserID(portal.ID)
		members.OtherUserID = other
		members.MemberMap.Add(bridgev2.ChatMember{EventSender: bridgev2.EventSender{Sender: other}, Membership: event.MembershipJoin})
		return &bridgev2.ChatInfo{Type: ptr.Ptr(database.RoomTypeDM), Members: members}, nil
	}
	members.MemberMap.Add(bridgev2.ChatMember{EventSender: bridgev2.EventSender{Sender: igPerson}, Membership: event.MembershipJoin})
	return &bridgev2.ChatInfo{Name: ptr.Ptr("Test Group"), Type: ptr.Ptr(database.RoomTypeDefault), Members: members}, nil
}

func (c *igFakeClient) GetUserInfo(_ context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	return &bridgev2.UserInfo{Name: ptr.Ptr("Test Person")}, nil
}

func (c *igFakeClient) GetCapabilities(context.Context, *bridgev2.Portal) *event.RoomFeatures {
	return &event.RoomFeatures{
		Reply: event.CapLevelFullySupported, Reaction: event.CapLevelFullySupported, ReactionCount: 1,
		Edit: event.CapLevelFullySupported, EditMaxCount: 5, EditMaxAge: ptr.Ptr(jsontime.S(15 * time.Minute)),
		Delete:       event.CapLevelFullySupported,
		ReadReceipts: true,
		File: event.FileFeatureMap{event.MsgImage: {
			MimeTypes: map[string]event.CapabilitySupportLevel{"image/png": event.CapLevelFullySupported},
			Caption:   event.CapLevelDropped, MaxSize: 1 << 20,
		}},
	}
}

func (c *igFakeClient) HandleMatrixMessage(_ context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	c.f.mu.Lock()
	c.f.n++
	n := c.f.n
	c.f.mu.Unlock()
	c.f.note("send " + string(c.login.ID) + " " + string(msg.Portal.ID))
	return &bridgev2.MatrixMessageResponse{DB: &database.Message{
		ID: networkid.MessageID(fmt.Sprintf("ig-m%d", n)), SenderID: networkid.UserID(c.login.ID), Timestamp: time.Now(),
	}}, nil
}

func (c *igFakeClient) HandleMatrixEdit(_ context.Context, edit *bridgev2.MatrixEdit) error {
	c.f.note("edit " + string(c.login.ID) + " " + string(edit.Portal.ID))
	return nil
}

func (c *igFakeClient) HandleMatrixMessageRemove(_ context.Context, msg *bridgev2.MatrixMessageRemove) error {
	c.f.note("delete " + string(c.login.ID) + " " + string(msg.Portal.ID))
	return nil
}

func (c *igFakeClient) PreHandleMatrixReaction(_ context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	return bridgev2.MatrixReactionPreResponse{SenderID: networkid.UserID(c.login.ID), Emoji: msg.Content.RelatesTo.Key, MaxReactions: 1}, nil
}

func (c *igFakeClient) HandleMatrixReaction(_ context.Context, msg *bridgev2.MatrixReaction) (*database.Reaction, error) {
	c.f.note("react " + string(c.login.ID) + " " + string(msg.Portal.ID))
	return nil, nil
}

func (c *igFakeClient) HandleMatrixReactionRemove(_ context.Context, msg *bridgev2.MatrixReactionRemove) error {
	c.f.note("unreact " + string(c.login.ID) + " " + string(msg.Portal.ID))
	return nil
}

func (c *igFakeClient) HandleMatrixReadReceipt(_ context.Context, msg *bridgev2.MatrixReadReceipt) error {
	c.f.note("read " + string(c.login.ID) + " " + string(msg.Portal.ID))
	return nil
}

// igAdapter is the real Instagram Adapter over igFake.
type igAdapter struct {
	Instagram
	f *igFake
}

func (a igAdapter) Connector() (bridgev2.NetworkConnector, error) { return a.f, nil }

// openIG opens an account folder under the Instagram Adapter and signs the
// account in, as a folder with a finished sign-in opens.
func openIG(t *testing.T, ad igAdapter, dir, account string) (*Session, *store.Store) {
	t.Helper()
	ctx := context.Background()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	opened, err := (&Network{Adapter: ad}).Open(ctx, dir, st, &recSink{})
	if err != nil {
		t.Fatal(err)
	}
	sess := opened.(*Session)
	if sess.Account() == "" {
		user, err := sess.br.GetUserByMXID(ctx, ownerMXID)
		if err != nil {
			t.Fatal(err)
		}
		login, err := user.NewLogin(ctx, &database.UserLogin{ID: networkid.UserLoginID(account), RemoteName: "fixture"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		// The same call a finished sign-in makes.
		sess.watch(login)
	}
	return sess, st
}

// addChat has the Network send a Chat: bridgev2 asks the fake what it is
// and makes its room, which stores it.
func addChat(t *testing.T, sess *Session, chat string) {
	t.Helper()
	ctx := context.Background()
	login := sess.login()
	portal, err := sess.br.GetPortalByKey(ctx, networkid.PortalKey{ID: networkid.PortalID(chat), Receiver: login.ID})
	if err != nil {
		t.Fatal(err)
	}
	if err := portal.CreateMatrixRoom(ctx, login, nil); err != nil {
		t.Fatal(err)
	}
	if c, _ := sess.st.GetChat(chat); c == nil {
		t.Fatalf("Chat %s was not stored", chat)
	}
}

// The own Chat is the one-to-one Chat with another account signed in to this
// program, and nothing else: not a person who is not signed in here, not a
// group, not the account's own note-to-self, not a Chat the Network has not
// sent, and not after the other account signs out.
func TestInstagramOwnChatIsTheOtherSignedInAccount(t *testing.T) {
	base := t.TempDir()
	f := newIGFake()
	f.dms[igGroup] = false
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	main, _ := openIG(t, ad, filepath.Join(base, igMain), igMain)
	defer main.Close()
	for _, chat := range []string{igSecond, igPerson, igGroup, igMain} {
		addChat(t, main, chat)
	}
	if main.IsOwnChat(igSecond) || len(main.OwnChats()) != 0 {
		t.Fatal("no Chat is own while the second account is not signed in here")
	}
	second, _ := openIG(t, ad, filepath.Join(base, igSecond), igSecond)
	addChat(t, second, igMain)
	if !main.IsOwnChat(igSecond) || !second.IsOwnChat(igMain) {
		t.Fatal("the Chat between the two accounts is each one's own Chat")
	}
	if got := main.OwnChats(); len(got) != 1 || got[0] != igSecond {
		t.Errorf("main's own Chats %v, want only %s", got, igSecond)
	}
	for _, chat := range []string{igPerson, igGroup, igMain, igPerson2, "", "0" + igSecond, igSecond + "x", "-" + igSecond} {
		if main.IsOwnChat(chat) {
			t.Errorf("%q is not main's own Chat", chat)
		}
	}
	// The second account signs out: nothing is own any more.
	second.Close()
	if main.IsOwnChat(igSecond) || len(main.OwnChats()) != 0 {
		t.Error("the Chat stays own after the other account closed")
	}
}

// A write reaches a Chat Instagram sent (the Owner's decision of
// 2026-11-26), and each write to a Chat it never sent reaches nothing at the
// Network, whatever the caller checked, because deliver asks the Adapter
// again.
func TestInstagramWritesOnlyToChatsItSent(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	f := newIGFake()
	f.dms[igGroup] = false
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	main, _ := openIG(t, ad, filepath.Join(base, igMain), igMain)
	defer main.Close()
	second, _ := openIG(t, ad, filepath.Join(base, igSecond), igSecond)
	defer second.Close()
	for _, chat := range []string{igPerson, igGroup} {
		addChat(t, main, chat)
	}
	for _, chat := range []string{igPerson, igGroup} {
		if _, err := main.Send(ctx, chat, core.Outgoing{Text: "fixture text"}); err != nil {
			t.Errorf("send in %s, a Chat Instagram sent: %v", chat, err)
		}
	}
	if got := f.written(); len(got) != 2 {
		t.Fatalf("sends in the Chats Instagram sent: %v", got)
	}
	f.mu.Lock()
	f.calls = nil
	f.mu.Unlock()
	target := store.Message{Chat: igPerson, ID: "ig-x", Ref: "$fixture", FromMe: true}
	for _, chat := range []string{igNeverSent, igMain} {
		target.Chat = chat
		if _, err := main.Send(ctx, chat, core.Outgoing{Text: "fixture text"}); !core.IsNotSent(err) {
			t.Errorf("send in %s: %v", chat, err)
		}
		if _, err := main.React(ctx, chat, target, "+"); !core.IsNotSent(err) {
			t.Errorf("react in %s: %v", chat, err)
		}
		if _, err := main.Unreact(ctx, chat, target, ""); !core.IsNotSent(err) {
			t.Errorf("unreact in %s: %v", chat, err)
		}
		if err := main.MarkRead(ctx, chat, &target, true); !core.IsNotSent(err) {
			t.Errorf("mark read in %s: %v", chat, err)
		}
		if err := main.Edit(ctx, chat, target, "fixture edit"); !core.IsNotSent(err) {
			t.Errorf("edit in %s: %v", chat, err)
		}
		if err := main.Delete(ctx, chat, target); !core.IsNotSent(err) {
			t.Errorf("delete in %s: %v", chat, err)
		}
	}
	if got := f.written(); len(got) != 0 {
		t.Errorf("refused writes reached the Network: %v", got)
	}
}

// In the own Chat every write reaches the Network: send, reply, a file,
// react, unreact, edit, mark read and delete.
func TestInstagramWritesInTheOwnChat(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	f := newIGFake()
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	main, st := openIG(t, ad, filepath.Join(base, igMain), igMain)
	defer main.Close()
	second, _ := openIG(t, ad, filepath.Join(base, igSecond), igSecond)
	defer second.Close()
	addChat(t, main, igSecond)

	sent, err := main.Send(ctx, igSecond, core.Outgoing{Text: "fixture text"})
	if err != nil || sent.ID == "" || sent.Ref == "" || sent.Sender != igMain {
		t.Fatalf("send: %+v, %v", sent, err)
	}
	m := store.Message{Chat: igSecond, ID: sent.ID, Part: sent.Part, Ref: sent.Ref, Sender: sent.Sender, FromMe: true, TS: sent.TS, Kind: "text", Text: "fixture text"}
	if _, err := st.InsertMessages([]store.Message{m}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := main.Send(ctx, igSecond, core.Outgoing{Text: "fixture reply", ReplyTo: &m}); err != nil {
		t.Fatalf("reply: %v", err)
	}
	file := filepath.Join(t.TempDir(), "fixture.png")
	os.WriteFile(file, []byte("fixture"), 0o600)
	if _, err := main.Send(ctx, igSecond, core.Outgoing{FilePath: file, FileName: "fixture.png", Mime: "image/png"}); err != nil {
		t.Fatalf("file: %v", err)
	}
	if _, err := main.React(ctx, igSecond, m, "+"); err != nil {
		t.Fatalf("react: %v", err)
	}
	if _, err := main.Unreact(ctx, igSecond, m, ""); err != nil {
		t.Fatalf("unreact: %v", err)
	}
	if err := main.Edit(ctx, igSecond, m, "fixture edit"); err != nil {
		t.Fatalf("edit: %v", err)
	}
	if err := main.MarkRead(ctx, igSecond, &m, true); err != nil {
		t.Fatalf("mark read: %v", err)
	}
	if err := main.Delete(ctx, igSecond, m); err != nil {
		t.Fatalf("delete: %v", err)
	}
	want := map[string]int{"send": 3, "react": 1, "unreact": 1, "edit": 1, "read": 1, "delete": 1}
	got := map[string]int{}
	for _, call := range f.written() {
		var kind, account, chat string
		fmt.Sscan(call, &kind, &account, &chat)
		if account != igMain || chat != igSecond {
			t.Errorf("a write went to %s %s", account, chat)
		}
		got[kind]++
	}
	for kind, n := range want {
		if got[kind] != n {
			t.Errorf("%s reached the Network %d times, want %d: %v", kind, got[kind], n, f.written())
		}
	}
}

// An edit goes only to the account's own message, within 15 minutes of the
// send and at most 5 times, as the connector's rules for the Chat say, and a
// refused one reaches nothing.
func TestInstagramEditWindow(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	f := newIGFake()
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	main, _ := openIG(t, ad, filepath.Join(base, igMain), igMain)
	defer main.Close()
	second, _ := openIG(t, ad, filepath.Join(base, igSecond), igSecond)
	defer second.Close()
	addChat(t, main, igSecond)

	send := func() (store.Message, *database.Message) {
		sent, err := main.Send(ctx, igSecond, core.Outgoing{Text: "fixture text"})
		if err != nil {
			t.Fatal(err)
		}
		row, err := main.br.DB.Message.GetPartByMXID(ctx, id.EventID(sent.Ref))
		if err != nil || row == nil {
			t.Fatalf("no row for the send: %v", err)
		}
		return store.Message{Chat: igSecond, ID: sent.ID, Ref: sent.Ref, FromMe: true}, row
	}
	edits := func() int {
		n := 0
		for _, call := range f.written() {
			if len(call) > 4 && call[:4] == "edit" {
				n++
			}
		}
		return n
	}

	// Five edits go, the sixth is refused.
	m, _ := send()
	for i := 0; i < 5; i++ {
		if err := main.Edit(ctx, igSecond, m, fmt.Sprintf("fixture edit %d", i)); err != nil {
			t.Fatalf("edit %d: %v", i+1, err)
		}
	}
	if err := main.Edit(ctx, igSecond, m, "fixture edit 6"); !core.IsNotSent(err) {
		t.Errorf("a sixth edit: %v", err)
	}
	if edits() != 5 {
		t.Errorf("%d edits reached the Network, want 5", edits())
	}

	// Older than 15 minutes is refused.
	old, row := send()
	row.Timestamp = time.Now().Add(-16 * time.Minute)
	if err := main.br.DB.Message.Update(ctx, row); err != nil {
		t.Fatal(err)
	}
	if err := main.Edit(ctx, igSecond, old, "fixture late edit"); !core.IsNotSent(err) {
		t.Errorf("an edit after 15 minutes: %v", err)
	}

	// Another person's message is refused.
	theirs, row := send()
	row.SenderID = igSecond
	if err := main.br.DB.Message.Update(ctx, row); err != nil {
		t.Fatal(err)
	}
	if err := main.Edit(ctx, igSecond, theirs, "fixture edit"); !core.IsNotSent(err) {
		t.Errorf("an edit of the other account's message: %v", err)
	}
	if edits() != 5 {
		t.Errorf("refused edits reached the Network: %d", edits())
	}
}

// IDs on Instagram are the Network's own numbers, never phone numbers, and
// the account's own ID is its sign-in's.
func TestInstagramIDs(t *testing.T) {
	ad := NewInstagram()
	if ad.Handle(igPerson) != core.NetworkIDHandle(igPerson) {
		t.Error("an Instagram user ID is the Network's own ID")
	}
	login := &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: igMain}}
	if ad.Self(login) != igMain || ad.Self(nil) != "" {
		t.Error("the account's own ID is its sign-in's ID")
	}
	for _, chat := range []string{"1", "55555501020000000000"} {
		if !isThreadNumber(chat) {
			t.Errorf("%q is a thread number", chat)
		}
	}
	for _, chat := range []string{"", "0", "01", "555555010200000000001", "5555550102@x", "+5555550102", " 5555550102"} {
		if isThreadNumber(chat) {
			t.Errorf("%q is not a thread number", chat)
		}
	}
	if ad.IsOwnChat(nil, igSecond) || (Instagram{}).IsOwnChat(login, igSecond) {
		t.Error("with no account, or no list of accounts, no Chat is own")
	}
}

// Two Instagram accounts run in one program. Both sign in, each lists only
// its own Chats, neither reads the other's, and the gate holds in core for
// every kind of write: a refused one answers not_own_chat and stores no key.
func TestTwoInstagramAccountsInOneProgram(t *testing.T) {
	ctx := context.Background()
	data := t.TempDir()
	f := newIGFake()
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	chats := map[string][]string{igMain: {igSecond, igPerson}, igSecond: {igMain, igPerson2}}
	for _, account := range []string{igMain, igSecond} {
		sess, st := openIG(t, ad, filepath.Join(data, "instagram", account), account)
		for _, chat := range chats[account] {
			addChat(t, sess, chat)
		}
		sess.Close()
		st.Close()
	}

	svc, err := core.New(data, core.Build{}, protocol.NewWriter(&bytes.Buffer{}), nil, &Network{Adapter: ad})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	call := func(method string, params map[string]any) (map[string]any, string) {
		t.Helper()
		raw, _ := json.Marshal(params)
		res, err := svc.Handle(ctx, method, raw)
		if err != nil {
			return nil, protocol.CodeOf(err)
		}
		b, _ := json.Marshal(res)
		out := map[string]any{}
		json.Unmarshal(b, &out)
		return out, ""
	}

	accounts, _ := call("accounts", nil)
	own := map[string]string{}
	for _, a := range accounts["accounts"].([]any) {
		a := a.(map[string]any)
		own[a["account"].(string)], _ = a["own_chat"].(string)
	}
	if len(own) != 2 || own[igMain] != "instagram##"+igMain+"##"+igSecond || own[igSecond] != "instagram##"+igSecond+"##"+igMain {
		t.Fatalf("accounts and their own Chats: %v", own)
	}

	for _, account := range []string{igMain, igSecond} {
		list, code := call("chats.list", map[string]any{"account": "instagram:" + account})
		if code != "" {
			t.Fatalf("chats.list: %s", code)
		}
		var got []string
		for _, c := range list["chats"].([]any) {
			got = append(got, c.(map[string]any)["id"].(string))
		}
		if len(got) != len(chats[account]) {
			t.Errorf("%s lists %v", account, got)
		}
		for _, id := range got {
			if id != "instagram##"+account+"##"+chats[account][0] && id != "instagram##"+account+"##"+chats[account][1] {
				t.Errorf("%s lists a Chat that is not its own: %s", account, id)
			}
		}
	}
	// The other account's Chat under this account's ID is unknown.
	if _, code := call("chats.get", map[string]any{"chat": "instagram##" + igMain + "##" + igPerson2}); code != protocol.CodeUnknownChat {
		t.Errorf("main read the second account's Chat: %q", code)
	}

	other := "instagram##" + igMain + "##" + igNeverSent
	ownChat := "instagram##" + igMain + "##" + igSecond
	refused := []struct {
		method string
		params map[string]any
	}{
		{"send", map[string]any{"chat": other, "key": "k-send", "text": "fixture text"}},
		{"send", map[string]any{"chat": other, "key": "k-reply", "text": "fixture text", "reply_to": "ig-x"}},
		{"send", map[string]any{"chat": other, "key": "k-file", "file": map[string]any{"path": "/nonexistent", "name": "f", "mime": "image/png"}}},
		{"react", map[string]any{"chat": other, "key": "k-react", "message": "ig-x", "emoji": "👍"}},
		{"unreact", map[string]any{"chat": other, "key": "k-unreact", "message": "ig-x"}},
		{"markRead", map[string]any{"chat": other, "key": "k-read"}},
		{"edit", map[string]any{"chat": other, "key": "k-edit", "message": "ig-x", "text": "fixture edit"}},
	}
	for _, r := range refused {
		if _, code := call(r.method, r.params); code != protocol.CodeNotOwnChat {
			t.Errorf("%s in another Chat answered %q", r.method, code)
		}
		status, _ := call("send.status", map[string]any{"account": "instagram:" + igMain, "key": r.params["key"]})
		if status["status"] != core.StatusNeverStarted {
			t.Errorf("%s stored its key: %v", r.method, status)
		}
	}
	if got := f.written(); len(got) != 0 {
		t.Fatalf("refused writes reached the Network: %v", got)
	}

	// In the own Chat a send and an edit of it are done.
	res, code := call("send", map[string]any{"chat": ownChat, "key": "k-own", "text": "fixture text"})
	if code != "" || res["status"] != core.StatusDone {
		t.Fatalf("send in the own Chat: %v %s", res, code)
	}
	msg := res["result"].(map[string]any)["message"].(map[string]any)
	res, code = call("edit", map[string]any{"chat": ownChat, "key": "k-own-edit", "message": msg["id"], "text": "fixture edit"})
	if code != "" || res["status"] != core.StatusDone {
		t.Fatalf("edit in the own Chat: %v %s", res, code)
	}
	got, _ := call("messages.get", map[string]any{"chat": ownChat, "id": msg["id"]})
	if m := got["message"].(map[string]any); m["text"] != "fixture edit" {
		t.Errorf("the edit was not stored: %v", m)
	}

	// In a Chat Instagram sent, with someone not signed in here, a send
	// passes guardChat and is done (existing_chats).
	sent := "instagram##" + igMain + "##" + igPerson
	res, code = call("send", map[string]any{"chat": sent, "key": "k-sent", "text": "fixture text"})
	if code != "" || res["status"] != core.StatusDone {
		t.Fatalf("send in a Chat Instagram sent: %v %s", res, code)
	}
}

// The connector's example leaves the fetch of older Chats off, which kept an
// account to its inbox's first page (15 of 53 Chats on 2026-11-23). It is on,
// for 20 pages at most, one every 2 seconds: the first page and 19 the
// connector counts.
func TestInstagramFetchesOlderChatsUpToTwentyPages(t *testing.T) {
	built, err := Instagram{}.Connector()
	if err != nil {
		t.Fatal(err)
	}
	backfill := built.(*igconnector.IGConnector).Config.ThreadBackfill
	if !backfill.Enabled() || backfill.BatchCount != 19 || backfill.BatchDelay != 2*time.Second {
		t.Errorf("older Chats: %+v", backfill)
	}
}
