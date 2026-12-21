package core

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// anyChatNet is the fake Network saying what its writes reach, with a
// Session that says, or does not say, CanWrite.
type anyChatNet struct {
	*fakeNet
	writes string
	// chatWriter gives the Session CanWrite, true for every stored Chat.
	chatWriter bool
	maker      *fakeMaker
	// groups is what the Network says its new groups need. Unset, a Network
	// whose writes reach any Chat says what WhatsApp does.
	groups *GroupRule
}

func (n anyChatNet) Writes() string { return n.writes }

func (n anyChatNet) Groups() *GroupRule {
	if n.groups == nil && n.writes == WritesAnyChat {
		return &GroupRule{Name: GroupNameRequired, Least: 1, Most: MaxGroupMembers}
	}
	return n.groups
}

func (n anyChatNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	s, err := n.fakeNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	if n.maker != nil {
		n.maker.st = st
		return makerSess{fakeSess: s.(*fakeSess), m: n.maker}, nil
	}
	if n.chatWriter {
		return chatWriterSess{s.(*fakeSess)}, nil
	}
	return s, nil
}

type chatWriterSess struct{ *fakeSess }

func (s chatWriterSess) CanWrite(chat string) bool {
	c, err := s.st.GetChat(chat)
	return err == nil && c != nil
}

// fakeMaker checks numbers and makes Chats for makerSess.
type fakeMaker struct {
	mu       sync.Mutex
	st       *store.Store
	asked    int
	checkErr error
	makeErr  error
	made     int
	// members and name are what the last CreateChat was asked to make.
	members []string
	name    string
	// opening: the connector's own message the create puts in the new
	// Chat and the answer names, removed when openingGone.
	opening, openingGone bool
}

type makerSess struct {
	*fakeSess
	m *fakeMaker
}

func (s makerSess) CanWrite(chat string) bool { return chatWriterSess{s.fakeSess}.CanWrite(chat) }
func (s makerSess) ChecksPhones() bool        { return true }
func (s makerSess) CreatesChats() bool        { return true }

func (s makerSess) CheckPhones(_ context.Context, phones []string) ([]Contact, error) {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	s.m.asked += len(phones)
	if s.m.checkErr != nil {
		return nil, s.m.checkErr
	}
	var out []Contact
	for _, p := range phones {
		out = append(out, Contact{Phone: p, OnNetwork: true, User: p[1:]})
	}
	// An answer for a number nobody asked about is dropped.
	out = append(out, Contact{Phone: "+15555550999", OnNetwork: true, User: "15555550999"})
	return out, nil
}

func (s makerSess) CreateChat(_ context.Context, members []string, name string) (Created, error) {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	s.m.made++
	s.m.members, s.m.name = append([]string(nil), members...), name
	if s.m.makeErr != nil {
		return Created{}, s.m.makeErr
	}
	chat := "group-" + strconv.Itoa(s.m.made) + "@fake"
	if err := s.m.st.EnsureChat(chat, "", "group"); err != nil {
		return Created{}, err
	}
	if !s.m.opening {
		return Created{Chat: chat}, nil
	}
	if _, err := s.m.st.InsertMessages([]store.Message{{Chat: chat, ID: "opening", Ref: "$opening", Sender: fakeAccount, FromMe: true, TS: 1000, Kind: "text", Text: "New chat"}}, false); err != nil {
		return Created{}, err
	}
	return Created{Chat: chat, Opening: &Opening{ID: "opening", Deleted: s.m.openingGone}}, nil
}

func anyChatHarness(t *testing.T, net anyChatNet) *harness {
	t.Helper()
	dir, fake := signedIn(t)
	net.fakeNet = fake
	h, _ := otherChatWithOwnMessage(t, net, fake, dir)
	return h
}

// The gate opens a Chat with someone else only when the Network says
// any_chat and the Session's CanWrite agrees. Either one alone leaves it shut.
func TestAnyChatNeedsTheNetworkAndTheSession(t *testing.T) {
	cases := []struct {
		name       string
		writes     string
		chatWriter bool
		open       bool
	}{
		{"both", WritesAnyChat, true, true},
		{"existing chats", WritesExistingChats, true, true},
		{"existing chats, network only", WritesExistingChats, false, false},
		{"existing and created chats", WritesExistingAndCreatedChats, true, true},
		{"existing and created chats, network only", WritesExistingAndCreatedChats, false, false},
		{"network only", WritesAnyChat, false, false},
		{"session only", WritesOwnChatOnly, true, false},
		{"unknown value", "everything", true, false},
		// created_chats asks IsCreatedChat, never CanWrite, and this Session
		// records no Chat a create gave.
		{"created chats", WritesCreatedChats, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := anyChatHarness(t, anyChatNet{writes: c.writes, chatWriter: c.chatWriter})
			res, code := h.call("send", map[string]any{"chat": otherChatID, "key": "k", "text": "fixture"})
			if c.open && (code != "" || res["status"] != StatusDone) {
				t.Fatalf("send: %v %q", res, code)
			}
			if !c.open && code != protocol.CodeNotOwnChat {
				t.Fatalf("send answered %q, want not_own_chat", code)
			}
			hello := h.ok("hello", nil)
			want := WritesOwnChatOnly
			if c.writes == WritesAnyChat || c.writes == WritesCreatedChats || c.writes == WritesExistingChats || c.writes == WritesExistingAndCreatedChats {
				want = c.writes
			}
			if got := hello["networks"].([]any)[0].(map[string]any)["writes"]; got != want {
				t.Errorf("hello writes %v, want %s", got, want)
			}
			// chats.get says whether a write may go there, on a Network whose
			// writes reach any Chat it sent, and says nothing on the others.
			chat := h.ok("chats.get", map[string]any{"chat": otherChatID})["chat"].(map[string]any)
			writable, said := chat["writable"]
			if scoped := c.writes == WritesAnyChat || c.writes == WritesExistingChats || c.writes == WritesExistingAndCreatedChats; said != scoped || (scoped && writable != c.open) {
				t.Errorf("chats.get writable %v (said %v), want %v", writable, said, c.open)
			}
			// A Chat the store does not hold stays shut either way.
			if _, code := h.call("send", map[string]any{"chat": "fake##" + fakeAccount + "##nobody@fake", "key": "k2", "text": "fixture"}); code != protocol.CodeNotOwnChat {
				t.Errorf("a Chat never sent answered %q", code)
			}
		})
	}
}

// existing_chats writes to the Chats the Network sent, starts none and checks
// no number: with a Session that could, both answer unsupported.
func TestExistingChatsStartNoChat(t *testing.T) {
	m := &fakeMaker{}
	h := anyChatHarness(t, anyChatNet{writes: WritesExistingChats, maker: m})
	if _, code := h.call("chats.create", map[string]any{"account": "fake:" + fakeAccount, "key": "c", "members": []string{"+15555550124"}}); code != protocol.CodeUnsupported {
		t.Fatalf("chats.create answered %q, want unsupported", code)
	}
	if _, code := h.call("contacts.check", map[string]any{"account": "fake:" + fakeAccount, "phones": []string{"+15555550124"}}); code != protocol.CodeUnsupported {
		t.Errorf("contacts.check answered %q, want unsupported", code)
	}
	if m.made != 0 || m.asked != 0 {
		t.Errorf("the Network was asked to make %d Chats and check %d numbers", m.made, m.asked)
	}
}

// memberSess is makerSess on a Network that checks members by their user IDs.
type memberSess struct{ makerSess }

func (s memberSess) ValidMember(user string) bool { return user != "" && user[0] == 'u' }

type memberNet struct{ anyChatNet }

func (n memberNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	s, err := n.anyChatNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	return memberSess{s.(makerSess)}, nil
}

// A Network that says what its groups need makes one under that rule, though
// its writes start no one-to-one Chat. hello carries the rule.
func TestChatsCreateGroupRule(t *testing.T) {
	for _, c := range []struct {
		name  string
		rule  *GroupRule
		group any
		ids   []string
		want  string
	}{
		{"no rule", nil, "Test Group", []string{"u1", "u2"}, protocol.CodeUnsupported},
		{"name required", &GroupRule{GroupNameRequired, 2, 3}, "Test Group", []string{"u1", "u2"}, ""},
		{"name missing", &GroupRule{GroupNameRequired, 2, 3}, nil, []string{"u1", "u2"}, protocol.CodeBadRequest},
		{"name left out", &GroupRule{GroupNameOptional, 2, 3}, nil, []string{"u1", "u2", "u3"}, ""},
		{"name given", &GroupRule{GroupNameOptional, 2, 3}, "Test Group", []string{"u1", "u2"}, ""},
		{"no name taken", &GroupRule{GroupNameNone, 2, 3}, "Test Group", []string{"u1", "u2"}, protocol.CodeBadRequest},
		{"no name", &GroupRule{GroupNameNone, 2, 3}, nil, []string{"u1", "u2"}, ""},
		{"too many", &GroupRule{GroupNameOptional, 2, 3}, nil, []string{"u1", "u2", "u3", "u4"}, protocol.CodeBadRequest},
		{"too few", &GroupRule{GroupNameOptional, 2, 3}, "Test Group", []string{"u1"}, protocol.CodeBadRequest},
		{"the same one twice", &GroupRule{GroupNameOptional, 2, 3}, "Test Group", []string{"u1", "u1"}, protocol.CodeBadRequest},
		{"a bad member", &GroupRule{GroupNameOptional, 2, 3}, nil, []string{"u1", "x2"}, protocol.CodeBadRequest},
		{"a number", &GroupRule{GroupNameOptional, 2, 3}, nil, []string{"u1", "+15555550124"}, protocol.CodeBadRequest},
		{"one person", &GroupRule{GroupNameOptional, 2, 3}, nil, []string{"u1"}, protocol.CodeUnsupported},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := &fakeMaker{}
			dir, fake := signedIn(t)
			h, _ := otherChatWithOwnMessage(t, memberNet{anyChatNet{fakeNet: fake, writes: WritesExistingChats, maker: m, groups: c.rule}}, fake, dir)
			said := h.ok("hello", nil)["networks"].([]any)[0].(map[string]any)["groups"]
			if c.rule == nil && said != nil {
				t.Errorf("hello says groups %v", said)
			}
			if got, _ := said.(map[string]any); c.rule != nil && (got["name"] != c.rule.Name || got["least"] != float64(c.rule.Least) || got["most"] != float64(c.rule.Most)) {
				t.Errorf("hello says groups %v, want %v", said, c.rule)
			}
			params := map[string]any{"account": "fake:" + fakeAccount, "key": "k", "members": c.ids}
			if c.group != nil {
				params["name"] = c.group
			}
			res, code := h.call("chats.create", params)
			if code != c.want || (c.want == "" && res["status"] != StatusDone) {
				t.Fatalf("answered %v %q, want %q", res, code, c.want)
			}
			if made := m.made; (c.want == "") != (made == 1) || m.asked != 0 {
				t.Errorf("the Network was asked to make %d and check %d", made, m.asked)
			}
			if want, _ := c.group.(string); c.want == "" && (m.name != want || len(m.members) != len(c.ids)) {
				t.Errorf("asked for %q with %v", m.name, m.members)
			}
		})
	}
}

// The window ends: an hour after the account hit its limit, it may check again.
func TestCheckLimitEndsWithItsWindow(t *testing.T) {
	m := &fakeMaker{}
	h := anyChatHarness(t, anyChatNet{writes: WritesAnyChat, maker: m})
	now := time.Unix(1_900_000_000, 0)
	h.svc.checks.now = func() time.Time { return now }
	phones := func(from, n int) []string {
		var out []string
		for i := 0; i < n; i++ {
			out = append(out, "+1555558"+strconv.Itoa(1000+from+i))
		}
		return out
	}
	for i := 0; i < MaxChecksPerWindow/MaxCheckPhones; i++ {
		res := h.ok("contacts.check", map[string]any{"account": "fake:" + fakeAccount, "phones": phones(i*MaxCheckPhones, MaxCheckPhones)})
		if got := res["contacts"].([]any); len(got) != MaxCheckPhones {
			t.Fatalf("an answer for a number not asked about was kept: %d", len(got))
		}
	}
	if _, code := h.call("contacts.check", map[string]any{"account": "fake:" + fakeAccount, "phones": phones(100, 1)}); code != protocol.CodeRateLimited {
		t.Fatalf("at the limit: %q", code)
	}
	now = now.Add(CheckWindow)
	h.ok("contacts.check", map[string]any{"account": "fake:" + fakeAccount, "phones": phones(100, 1)})
	if m.asked != MaxChecksPerWindow+1 {
		t.Errorf("the Network was asked about %d numbers", m.asked)
	}
	// A check that fails is a network_error, and its numbers stay counted.
	m.checkErr = errors.New("fixture failure")
	if _, code := h.call("contacts.check", map[string]any{"account": "fake:" + fakeAccount, "phones": phones(200, 2)}); code != protocol.CodeNetworkError {
		t.Errorf("a failed check answered %q", code)
	}
}

// A group whose making fails in a way that may have reached the Network is
// unsure, and its key never makes another; a sure failure is not done.
func TestChatsCreateOutcomes(t *testing.T) {
	m := &fakeMaker{}
	h := anyChatHarness(t, anyChatNet{writes: WritesAnyChat, maker: m})
	params := func(key string) map[string]any {
		return map[string]any{"account": "fake:" + fakeAccount, "key": key, "members": []string{"+15555550124", "+15555550125"}, "name": "Test Group"}
	}
	res := h.ok("chats.create", params("ok"))
	if res["status"] != StatusDone || res["result"].(map[string]any)["chat"] != "fake##"+fakeAccount+"##group-1@fake" {
		t.Fatalf("done: %v", res)
	}
	if res := h.ok("send", map[string]any{"chat": "fake##" + fakeAccount + "##group-1@fake", "key": "s", "text": "fixture"}); res["status"] != StatusDone {
		t.Fatalf("send to the new group: %v", res)
	}
	m.makeErr = errors.New("fixture timeout")
	if res := h.ok("chats.create", params("unsure")); res["status"] != StatusUnsure {
		t.Fatalf("unsure: %v", res)
	}
	m.makeErr = NotSent(errors.New("fixture refusal"))
	if res := h.ok("chats.create", params("sure")); res["status"] != StatusNotDone {
		t.Fatalf("not done: %v", res)
	}
	made := m.made
	for _, key := range []string{"ok", "unsure", "sure"} {
		h.ok("chats.create", params(key))
	}
	if m.made != made {
		t.Errorf("a key seen before made another group")
	}
	// The user IDs a check answered are members too, and an ID no check
	// answered is not.
	m.makeErr = nil
	if res := h.ok("chats.create", map[string]any{"account": "fake:" + fakeAccount, "key": "ids", "members": []string{"15555550124"}}); res["status"] != StatusDone {
		t.Fatalf("a checked user ID: %v", res)
	}
	if _, code := h.call("chats.create", map[string]any{"account": "fake:" + fakeAccount, "key": "ids2", "members": []string{"15555550126"}}); code != protocol.CodeBadRequest {
		t.Errorf("an unchecked user ID answered %q", code)
	}
}

// The hour's count is on disk, so a restart, or a crash, does not start it
// again: 60 numbers before a restart leave none for the rest of the hour.
func TestCheckLimitHoldsAcrossARestart(t *testing.T) {
	m := &fakeMaker{}
	net := anyChatNet{writes: WritesAnyChat, maker: m}
	h := anyChatHarness(t, net)
	phones := func(from, n int) []string {
		var out []string
		for i := 0; i < n; i++ {
			out = append(out, "+1555557"+strconv.Itoa(1000+from+i))
		}
		return out
	}
	for i := 0; i < MaxChecksPerWindow/MaxCheckPhones; i++ {
		h.ok("contacts.check", map[string]any{"account": "fake:" + fakeAccount, "phones": phones(i*MaxCheckPhones, MaxCheckPhones)})
	}
	h.svc.Close()
	net.fakeNet = h.fake
	again, _ := otherChatWithOwnMessage(t, net, h.fake, h.dir)
	if _, code := again.call("contacts.check", map[string]any{"account": "fake:" + fakeAccount, "phones": phones(100, 1)}); code != protocol.CodeRateLimited {
		t.Fatalf("after a restart at the limit: %q", code)
	}
	// A number answered before the restart is not known after it, so it
	// counts again and is refused too.
	if _, code := again.call("contacts.check", map[string]any{"account": "fake:" + fakeAccount, "phones": phones(0, 1)}); code != protocol.CodeRateLimited {
		t.Fatalf("an answer from before the restart: %q", code)
	}
	if m.asked != MaxChecksPerWindow {
		t.Errorf("the Network was asked about %d numbers", m.asked)
	}
	// The hour ends after the restart too.
	again.svc.checks.now = func() time.Time { return time.Now().Add(CheckWindow) }
	again.ok("contacts.check", map[string]any{"account": "fake:" + fakeAccount, "phones": phones(100, 1)})
}

// A chats.create key used again with other members or another name answers
// key_reused, and makes nothing; the same request in another order answers
// what it did.
func TestChatsCreateKeyReusedForAnotherGroup(t *testing.T) {
	m := &fakeMaker{}
	h := anyChatHarness(t, anyChatNet{writes: WritesAnyChat, maker: m})
	create := func(members []string, name *string) (map[string]any, string) {
		p := map[string]any{"account": "fake:" + fakeAccount, "key": "g", "members": members}
		if name != nil {
			p["name"] = *name
		}
		return h.call("chats.create", p)
	}
	group, other := "Test Group", "Other Group"
	if res, code := create([]string{"+15555550131", "+15555550132"}, &group); code != "" || res["status"] != StatusDone {
		t.Fatalf("first: %v %q", res, code)
	}
	if res, code := create([]string{"+15555550132", "+15555550131", "+15555550131"}, &group); code != "" || res["status"] != StatusDone {
		t.Errorf("the same members in another order: %v %q", res, code)
	}
	for name, c := range map[string]struct {
		members []string
		name    *string
	}{
		"another member": {[]string{"+15555550131", "+15555550133"}, &group},
		"a member fewer": {[]string{"+15555550131"}, &group},
		"another name":   {[]string{"+15555550131", "+15555550132"}, &other},
		"no name":        {[]string{"+15555550131"}, nil},
	} {
		if _, code := create(c.members, c.name); code != protocol.CodeKeyReused {
			t.Errorf("%s answered %q, want key_reused", name, code)
		}
	}
	if m.made != 1 {
		t.Errorf("made %d groups", m.made)
	}
}

// On a Network whose writes reach the Chats chats.create gave, a Session
// that says nothing about members starts none.
func TestCreatedChatsNeedsAMemberCheck(t *testing.T) {
	m := &fakeMaker{}
	h := anyChatHarness(t, anyChatNet{writes: WritesCreatedChats, maker: m})
	if _, code := h.call("chats.create", map[string]any{"account": "fake:" + fakeAccount, "key": "k", "members": []string{"someone"}}); code != protocol.CodeUnsupported {
		t.Fatalf("chats.create answered %q", code)
	}
	if m.made != 0 || m.asked != 0 {
		t.Fatalf("the Network was asked: %d made, %d checked", m.made, m.asked)
	}
}

// The connector's opening that the create removed is stored as removed, so
// the Chat no longer shows "New chat" where the Network shows it deleted;
// one it couldn't remove stays as it is (the Owner's TJ invites, 2026-12-13).
func TestChatsCreateStoresARemovedOpeningAsGone(t *testing.T) {
	for _, gone := range []bool{true, false} {
		m := &fakeMaker{opening: true, openingGone: gone}
		h := anyChatHarness(t, anyChatNet{writes: WritesAnyChat, maker: m})
		res := h.ok("chats.create", map[string]any{"account": "fake:" + fakeAccount, "key": "k", "members": []string{"+15555550124", "+15555550125"}, "name": "Test Group"})
		opening, _ := res["result"].(map[string]any)["opening"].(map[string]any)
		if res["status"] != StatusDone || opening["message"] != "opening" || opening["deleted"] != gone {
			t.Fatalf("gone %v: %v", gone, res)
		}
		msgs, err := m.st.Page("group-1@fake", nil, 10)
		if err != nil || len(msgs) != 1 {
			t.Fatalf("gone %v: %v %v", gone, msgs, err)
		}
		if msgs[0].Gone != gone || (gone && msgs[0].Text != "") {
			t.Errorf("gone %v: the stored opening is %+v", gone, msgs[0])
		}
	}
}

// A group's member known only by a hidden ID, with no number, starts the
// one-to-one Chat from the store's member list: no number is checked and
// nothing is sent. An ID no check answered and no stored Chat holds, and the
// account's own ID, are refused before anything goes out. A number still goes
// through a check. The store outlives the run, so after a restart the member
// is still known though no check is.
func TestChatsCreateTakesAStoredMember(t *testing.T) {
	const (
		group  = "120363000000000001@fake"
		member = "lid-123456789012345"
	)
	m := &fakeMaker{}
	net := anyChatNet{writes: WritesAnyChat, maker: m}
	h := anyChatHarness(t, net)
	st := h.svc.slotFor("fake", fakeAccount).st
	must(t, st.EnsureChat(group, fakeAccount, "group"))
	if _, err := st.SetMembers(group, []store.Member{{ID: member}, {ID: fakeAccount, Self: true}}); err != nil {
		t.Fatal(err)
	}
	create := func(h *harness, key, who string) (map[string]any, string) {
		return h.call("chats.create", map[string]any{"account": "fake:" + fakeAccount, "key": key, "members": []string{who}})
	}
	sends := h.fake.called("send")

	res, code := create(h, "member", member)
	if code != "" || res["status"] != StatusDone {
		t.Fatalf("a stored member: %v %q", res, code)
	}
	if m.made != 1 || len(m.members) != 1 || m.members[0] != member || m.name != "" {
		t.Fatalf("made %d, asked for %v %q", m.made, m.members, m.name)
	}
	if m.asked != 0 {
		t.Errorf("the Network was asked about %d numbers", m.asked)
	}
	if h.fake.called("send") != sends {
		t.Errorf("the create sent something: %v", h.fake.calls)
	}
	if msgs, err := m.st.Page("group-1@fake", nil, 10); err != nil || len(msgs) != 0 {
		t.Errorf("the new Chat holds %v %v", msgs, err)
	}

	for _, who := range []string{"lid-999999999999999", fakeAccount} {
		if _, code := create(h, "refused-"+who, who); code != protocol.CodeBadRequest {
			t.Errorf("%s answered %q, want bad_request", who, code)
		}
	}
	if m.made != 1 || m.asked != 0 {
		t.Fatalf("a refused ID reached the Network: %d made, %d checked", m.made, m.asked)
	}

	if res, code := create(h, "number", "+15555550124"); code != "" || res["status"] != StatusDone {
		t.Fatalf("a number: %v %q", res, code)
	}
	if m.asked != 1 || m.members[0] != "15555550124" {
		t.Errorf("a number: %d checked, made with %v", m.asked, m.members)
	}

	h.svc.Close()
	net.fakeNet = h.fake
	again, _ := otherChatWithOwnMessage(t, net, h.fake, h.dir)
	if res, code := create(again, "after-restart", member); code != "" || res["status"] != StatusDone {
		t.Fatalf("a stored member after a restart: %v %q", res, code)
	}
	if m.asked != 1 || m.members[0] != member {
		t.Errorf("after a restart: %d checked, made with %v", m.asked, m.members)
	}
	// A user ID a check answered before the restart is not known after it.
	if _, code := create(again, "checked-before", "15555550124"); code != protocol.CodeBadRequest {
		t.Errorf("a user ID checked before the restart answered %q", code)
	}
}
