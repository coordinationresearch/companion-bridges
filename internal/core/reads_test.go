package core

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Fixture people. The 555 numbers are not real, and the hidden ID is made up.
const (
	fakeOther  = "15555550123"
	fakeThird  = "15555550145"
	fakeHidden = "lid-900000000000001"
	fakeGroup  = "15555550100-1600000000@fake"
	groupID    = "fake##" + fakeAccount + "##" + fakeGroup
)

func readsHarness(t *testing.T) (*harness, *store.Store) {
	t.Helper()
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	t.Cleanup(h.svc.Close)
	return h, h.svc.slotFor("fake", fakeAccount).st
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func listed(t *testing.T, h *harness, id string) map[string]any {
	t.Helper()
	for _, item := range h.ok("chats.list", map[string]any{"account": accountKey})["chats"].([]any) {
		if row := item.(map[string]any); row["id"] == id {
			return row
		}
	}
	t.Fatalf("chats.list does not hold the Chat")
	return nil
}

func got(t *testing.T, h *harness, id string) map[string]any {
	t.Helper()
	return h.ok("chats.get", map[string]any{"chat": id})["chat"].(map[string]any)
}

// chats.get names every member with a Handle, and chats.list only counts them.
func TestChatMembers(t *testing.T) {
	h, st := readsHarness(t)
	must(t, st.EnsureChat(fakeGroup, "", "group"))
	must(t, st.SetChatName(fakeGroup, "Fixture Group"))
	_, err := st.SetMembers(fakeGroup, []store.Member{{ID: fakeOther}, {ID: fakeHidden}, {ID: fakeAccount, Self: true}})
	must(t, err)
	must(t, st.SetContact(fakeOther, "Fixture Person"))

	row := listed(t, h, groupID)
	if row["member_count"] != float64(3) {
		t.Errorf("chats.list member_count: %v", row["member_count"])
	}
	if _, has := row["members"]; has {
		t.Error("chats.list must not carry the member list")
	}

	chat := got(t, h, groupID)
	members, _ := chat["members"].([]any)
	if len(members) != 3 || chat["member_count"] != float64(3) {
		t.Fatalf("chats.get members: %v", chat["members"])
	}
	want := []map[string]any{
		{"id": fakeOther, "name": "Fixture Person", "is_self": false, "handle": map[string]any{"kind": "phone", "value": "+15555550123"}},
		{"id": fakeHidden, "is_self": false, "handle": map[string]any{"kind": "network_id", "value": fakeHidden}},
		{"id": fakeAccount, "is_self": true, "handle": map[string]any{"kind": "phone", "value": "+15555550100"}},
	}
	a, _ := json.Marshal(members)
	b, _ := json.Marshal(want)
	if string(a) != string(b) {
		t.Errorf("members:\n got %s\nwant %s", a, b)
	}

	// A member change reaches Companion as chat.changed with its reason.
	before := h.out.Len()
	h.svc.slotFor("fake", fakeAccount).ChatChanged(fakeGroup, "members")
	var ev struct {
		Event string
		Data  struct {
			Reason string
			Chat   map[string]any
		}
	}
	must(t, json.Unmarshal(h.out.Bytes()[before:], &ev))
	if ev.Event != "chat.changed" || ev.Data.Reason != "members" || ev.Data.Chat["member_count"] != float64(3) {
		t.Errorf("the member change event: %+v", ev)
	}
}

// last is the newest stored message, and stays right after an edit, a
// removal and a run of older history.
func TestChatRowCarriesTheNewestMessage(t *testing.T) {
	h, st := readsHarness(t)
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	if row := listed(t, h, otherChatID); row["last"] != nil {
		t.Fatalf("a Chat with no message has a last: %v", row["last"])
	}
	must(t, st.SetContact(fakeOther, "Fixture Person"))
	_, err := st.InsertMessages([]store.Message{
		{Chat: fakeOtherChat, ID: "m1", Ref: "$1", Sender: fakeAccount, FromMe: true, TS: 1000, Kind: "text", Text: "one"},
		{Chat: fakeOtherChat, ID: "m2", Part: "a", Ref: "$2a", Sender: fakeOther, TS: 2000, Kind: "text", Text: "two"},
		{Chat: fakeOtherChat, ID: "m2", Part: "b", Ref: "$2b", Sender: fakeOther, TS: 2000, Kind: "image"},
	}, false)
	must(t, err)

	last := func(read func(*testing.T, *harness, string) map[string]any) map[string]any {
		t.Helper()
		l, _ := read(t, h, otherChatID)["last"].(map[string]any)
		if l == nil {
			t.Fatal("no last")
		}
		return l
	}
	for _, read := range []func(*testing.T, *harness, string) map[string]any{listed, got} {
		l := last(read)
		if l["id"] != "m2" || l["part"] != "a" || l["ts"] != float64(2000) || l["sender"] != fakeOther || l["kind"] != "text" || l["text"] != "two" ||
			l["from_me"] != false || l["sender_name"] != "Fixture Person" {
			t.Errorf("last: %v", l)
		}
		if hd, _ := l["sender_handle"].(map[string]any); hd["kind"] != "phone" || hd["value"] != "+15555550123" {
			t.Errorf("last sender_handle: %v", l["sender_handle"])
		}
	}

	must(t, st.EditMessageByID(fakeOtherChat, "m2", "a", "two, edited", 2500))
	if l := last(listed); l["text"] != "two, edited" {
		t.Errorf("after an edit: %v", l)
	}
	// A run of older history does not move it.
	_, err = st.InsertMessages([]store.Message{{Chat: fakeOtherChat, ID: "m0", Sender: fakeOther, TS: 500, Kind: "text", Text: "zero"}}, false)
	must(t, err)
	if l := last(listed); l["id"] != "m2" {
		t.Errorf("after older history: %v", l)
	}
	// A removed message is still the newest thing: its kind, and no text.
	must(t, st.MarkGone("$2a"))
	if l := last(listed); l["id"] != "m2" || l["kind"] != "text" || l["text"] != "" || l["gone"] != true {
		t.Errorf("after a removal: %v", l)
	}
	// A newer message takes its place.
	_, err = st.InsertMessages([]store.Message{{Chat: fakeOtherChat, ID: "m3", Sender: fakeAccount, FromMe: true, TS: 3000, Kind: "text", Text: "three"}}, false)
	must(t, err)
	if l := last(got); l["id"] != "m3" || l["from_me"] != true || l["gone"] != nil {
		t.Errorf("after a newer message: %v", l)
	}
}

// Every sender gets a Handle from the Network's own rule.
func TestSendersCarryHandles(t *testing.T) {
	h, st := readsHarness(t)
	must(t, st.EnsureChat(fakeGroup, "", "group"))
	_, err := st.InsertMessages([]store.Message{
		{Chat: fakeGroup, ID: "m1", Sender: fakeOther, TS: 1000, Kind: "text", Text: "one"},
		{Chat: fakeGroup, ID: "m2", Sender: fakeHidden, TS: 2000, Kind: "text", Text: "two"},
		{Chat: fakeGroup, ID: "m3", Sender: "", TS: 3000, Kind: "notice", Text: "three"},
	}, false)
	must(t, err)
	must(t, st.PutReaction(fakeGroup, "m1", store.Reaction{Sender: fakeHidden, Emoji: "+", TS: 1100}, false))
	page := h.ok("messages.page", map[string]any{"chat": groupID})["messages"].([]any)
	handle := func(v any) string {
		b, _ := json.Marshal(v)
		return string(b)
	}
	notice, hidden, phone := page[0].(map[string]any), page[1].(map[string]any), page[2].(map[string]any)
	if got := handle(phone["sender_handle"]); got != `{"kind":"phone","value":"+15555550123"}` {
		t.Errorf("a phone-number sender: %s", got)
	}
	if got := handle(hidden["sender_handle"]); got != `{"kind":"network_id","value":"lid-900000000000001"}` {
		t.Errorf("a hidden sender: %s", got)
	}
	if _, has := notice["sender_handle"]; has {
		t.Errorf("a message with no sender has a Handle: %v", notice["sender_handle"])
	}
	reactions, _ := phone["reactions"].([]any)
	if len(reactions) != 1 {
		t.Fatalf("reactions: %v", phone["reactions"])
	}
	if r := reactions[0].(map[string]any); r["sender"] != fakeHidden || r["emoji"] != "+" || handle(r["handle"]) != `{"kind":"network_id","value":"lid-900000000000001"}` {
		t.Errorf("a reaction's sender: %v", r)
	}
}

// A one-to-one Chat the Network did not name takes its other member's name,
// and an empty name says that nothing names the Chat.
func TestOneToOneChatName(t *testing.T) {
	h, st := readsHarness(t)
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	name := func(id string) (any, any) {
		t.Helper()
		row, chat := listed(t, h, id), got(t, h, id)
		if row["name"] != chat["name"] || row["name_source"] != chat["name_source"] {
			t.Errorf("chats.list and chats.get disagree: %v %v, %v %v", row["name"], row["name_source"], chat["name"], chat["name_source"])
		}
		return row["name"], row["name_source"]
	}
	if n, src := name(otherChatID); n != "" || src != "none" {
		t.Errorf("no members and no name: %q %v", n, src)
	}
	_, err := st.SetMembers(fakeOtherChat, []store.Member{{ID: fakeOther}, {ID: fakeAccount, Self: true}})
	must(t, err)
	if n, src := name(otherChatID); n != "" || src != "none" {
		t.Errorf("a member with no known name: %q %v", n, src)
	}
	// The account's own name is never the Chat's name.
	must(t, st.SetContact(fakeAccount, "Fixture Owner"))
	if n, src := name(otherChatID); n != "" || src != "none" {
		t.Errorf("only the account's own name is known: %q %v", n, src)
	}
	must(t, st.SetContact(fakeOther, "Fixture Person"))
	if n, src := name(otherChatID); n != "Fixture Person" || src != "member" {
		t.Errorf("the other member's name: %q %v", n, src)
	}
	must(t, st.SetChatName(fakeOtherChat, "Named By Network"))
	if n, src := name(otherChatID); n != "Named By Network" || src != "network" {
		t.Errorf("the Network's name: %q %v", n, src)
	}
	// A group is never named after a member.
	must(t, st.EnsureChat(fakeGroup, "", "group"))
	_, err = st.SetMembers(fakeGroup, []store.Member{{ID: fakeOther}, {ID: fakeAccount, Self: true}})
	must(t, err)
	if n, src := name(groupID); n != "" || src != "none" {
		t.Errorf("a group with no name: %q %v", n, src)
	}
}

// start is true only when the Network said there is no older history and
// the page holds the oldest stored message. An empty page never says so.
func TestStartIsOnlyWhatTheNetworkSaid(t *testing.T) {
	h, st := readsHarness(t)
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	page := func(params map[string]any) map[string]any {
		t.Helper()
		params["chat"] = otherChatID
		return h.ok("messages.page", params)
	}
	if res := page(map[string]any{}); res["start"] != false || len(res["messages"].([]any)) != 0 {
		t.Errorf("an empty page with nothing said by the Network: start %v", res["start"])
	}
	if res := page(map[string]any{"older": true}); res["start"] != false {
		t.Errorf("an empty page after a fetch: start %v", res["start"])
	}
	_, err := st.InsertMessages([]store.Message{
		{Chat: fakeOtherChat, ID: "m1", Sender: fakeOther, TS: 1000, Kind: "text", Text: "one"},
		{Chat: fakeOtherChat, ID: "m2", Sender: fakeOther, TS: 2000, Kind: "text", Text: "two"},
	}, false)
	must(t, err)
	if res := page(map[string]any{}); res["start"] != false || res["more"] != false {
		t.Errorf("every stored message, nothing said by the Network: start %v", res["start"])
	}
	h.fake.mu.Lock()
	h.fake.reachedStart = true
	h.fake.mu.Unlock()
	first := page(map[string]any{"limit": 1})
	if first["start"] != false || first["more"] != true {
		t.Errorf("a page with older stored messages after it: start %v", first["start"])
	}
	if res := page(map[string]any{"limit": 1, "cursor": first["next"]}); res["start"] != true || res["more"] != false {
		t.Errorf("the page with the first message: start %v", res["start"])
	}
	if res := page(map[string]any{}); res["start"] != true {
		t.Errorf("the whole Chat in one page: start %v", res["start"])
	}
}

// A Chat row reads up to four other members' names, an avatar file.get
// fetches, and how far the account has read.
func TestChatRowNamesAvatarAndReadMark(t *testing.T) {
	h, st := readsHarness(t)
	must(t, st.EnsureChat(fakeGroup, "", "group"))
	_, err := st.SetMembers(fakeGroup, []store.Member{{ID: fakeOther}, {ID: fakeHidden}, {ID: fakeThird}, {ID: fakeAccount, Self: true}})
	must(t, err)
	must(t, st.SetContact(fakeOther, "Fixture Person"))
	must(t, st.SetContact(fakeThird, "Fixture Third"))
	must(t, st.SetContact(fakeAccount, "Fixture Self"))

	row := listed(t, h, groupID)
	if names, _ := json.Marshal(row["member_names"]); string(names) != `["Fixture Person","Fixture Third"]` {
		t.Errorf("member_names: %s", names)
	}
	if row["avatar"] != nil || row["read_up_to"] != nil {
		t.Errorf("a Chat with no avatar and no read mark: %v", row)
	}
	if _, code := h.call("file.get", map[string]any{"chat": groupID, "avatar": "a00"}); code != protocol.CodeNoFile {
		t.Errorf("file.get of an avatar the Chat does not have: %q", code)
	}

	_, err = st.SetChatAvatar(fakeGroup, "fixture:avatar-1")
	must(t, err)
	name, _ := listed(t, h, groupID)["avatar"].(string)
	if name == "" || strings.Contains(name, "fixture") {
		t.Fatalf("avatar: %q", name)
	}
	f := h.ok("file.get", map[string]any{"chat": groupID, "avatar": name})
	if f["mime"] != "image/png" || f["size"] != float64(len("\x89PNG\r\n\x1a\nfixture")) {
		t.Errorf("file.get of the avatar: %v", f)
	}
	_, err = st.SetChatAvatar(fakeGroup, "fixture:avatar-2")
	must(t, err)
	if again := listed(t, h, groupID)["avatar"]; again == name {
		t.Error("a new avatar kept the old name")
	}
	if _, code := h.call("file.get", map[string]any{"chat": groupID, "avatar": name}); code != protocol.CodeNoFile {
		t.Errorf("file.get of a replaced avatar: %q", code)
	}

	// markRead in the own Chat moves the mark to the newest message.
	must(t, st.EnsureChat(fakeOwnChat, "", "dm"))
	_, err = st.InsertMessages([]store.Message{{Chat: fakeOwnChat, ID: "m1", Sender: fakeAccount, FromMe: true, TS: 1000, Kind: "text", Text: "fixture", Ref: "$1"}}, false)
	must(t, err)
	h.ok("markRead", map[string]any{"chat": ownChatID, "key": "R1"})
	if mark, _ := json.Marshal(listed(t, h, ownChatID)["read_up_to"]); string(mark) != `{"id":"m1","ts":1000}` {
		t.Errorf("read_up_to: %s", mark)
	}
}

// chats.get names each member's picture, which file.get with the Chat and the
// member fetches, and never for a user outside the Chat or a replaced picture.
func TestMemberAvatar(t *testing.T) {
	h, st := readsHarness(t)
	must(t, st.EnsureChat(fakeGroup, "", "group"))
	_, err := st.SetMembers(fakeGroup, []store.Member{{ID: fakeOther}, {ID: fakeThird}, {ID: fakeAccount, Self: true}})
	must(t, err)
	h.fake.mu.Lock()
	h.fake.pictures = map[string]string{fakeOther: "fixture:other-1", fakeHidden: "fixture:hidden-1"}
	h.fake.mu.Unlock()

	avatars := func() map[string]string {
		chat, _ := h.ok("chats.get", map[string]any{"chat": groupID})["chat"].(map[string]any)
		members, _ := chat["members"].([]any)
		out := map[string]string{}
		for _, m := range members {
			m := m.(map[string]any)
			if a, ok := m["avatar"].(string); ok {
				out[m["id"].(string)] = a
			}
		}
		return out
	}
	got := avatars()
	name := got[fakeOther]
	if len(got) != 1 || name == "" || strings.Contains(name, "fixture") {
		t.Fatalf("member avatars: %v", got)
	}
	f := h.ok("file.get", map[string]any{"chat": groupID, "member": fakeOther, "avatar": name})
	if f["mime"] != "image/png" {
		t.Errorf("file.get of a member's avatar: %v", f)
	}
	hidden := avatarName("fixture:hidden-1")
	if _, code := h.call("file.get", map[string]any{"chat": groupID, "member": fakeHidden, "avatar": hidden}); code != protocol.CodeNoFile {
		t.Errorf("file.get of someone outside the Chat: %q", code)
	}
	h.fake.mu.Lock()
	h.fake.pictures[fakeOther] = "fixture:other-2"
	h.fake.mu.Unlock()
	if again := avatars()[fakeOther]; again == name || again == "" {
		t.Errorf("a new picture kept the old name: %q", again)
	}
	if _, code := h.call("file.get", map[string]any{"chat": groupID, "member": fakeOther, "avatar": name}); code != protocol.CodeNoFile {
		t.Errorf("file.get of a replaced picture: %q", code)
	}
}

// A message names its sender's picture, and its formatted text, beside the
// plain text. A sender outside the Chat's member list, such as a bot that
// posts in a Slack channel whose stored members are the connector's first
// five, still gets a face: file.get fetches it as a member's. A user who
// neither is a member nor sent a stored message gets nothing.
func TestSenderAvatarAndHTML(t *testing.T) {
	h, st := readsHarness(t)
	const bot = "invented-bot"
	must(t, st.EnsureChat(fakeGroup, "", "group"))
	_, err := st.SetMembers(fakeGroup, []store.Member{{ID: fakeOther}, {ID: fakeAccount, Self: true}})
	must(t, err)
	_, err = st.InsertMessages([]store.Message{
		{Chat: fakeGroup, ID: "m1", Sender: bot, TS: 1000, Kind: "text", Text: "# Invented heading", HTML: "<h1>Invented heading</h1>"},
		{Chat: fakeGroup, ID: "m2", Sender: fakeOther, TS: 2000, Kind: "text", Text: "plain"},
	}, false)
	must(t, err)
	h.fake.mu.Lock()
	h.fake.pictures = map[string]string{bot: "fixture:bot-1", fakeThird: "fixture:third-1"}
	h.fake.mu.Unlock()

	page := h.ok("messages.page", map[string]any{"chat": groupID})["messages"].([]any)
	byID := map[string]map[string]any{}
	for _, m := range page {
		m := m.(map[string]any)
		byID[m["id"].(string)] = m
	}
	fromBot, plain := byID["m1"], byID["m2"]
	if fromBot["html"] != "<h1>Invented heading</h1>" || fromBot["text"] != "# Invented heading" {
		t.Errorf("the formatted message: %v", fromBot)
	}
	if _, ok := plain["html"]; ok {
		t.Errorf("a plain message carries html: %v", plain)
	}
	name, _ := fromBot["sender_avatar"].(string)
	if name != avatarName("fixture:bot-1") {
		t.Fatalf("the bot's sender_avatar: %v", fromBot)
	}
	if _, ok := plain["sender_avatar"]; ok {
		t.Errorf("a sender with no picture has a sender_avatar: %v", plain)
	}
	f := h.ok("file.get", map[string]any{"chat": groupID, "member": bot, "avatar": name})
	if f["mime"] != "image/png" {
		t.Errorf("file.get of a sender's avatar: %v", f)
	}
	third := avatarName("fixture:third-1")
	if _, code := h.call("file.get", map[string]any{"chat": groupID, "member": fakeThird, "avatar": third}); code != protocol.CodeNoFile {
		t.Errorf("file.get of someone who neither is in the Chat nor wrote in it: %q", code)
	}
}
