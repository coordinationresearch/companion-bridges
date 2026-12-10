package core

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Fixture Chats for leave: a group the account may leave, and a one-to-one
// Chat it may not.
const (
	leaveGroup   = "120363000000000003@fake"
	leaveGroupID = "fake##" + fakeAccount + "##" + leaveGroup
)

// leaveHarness is a signed-in fake account on a Network that leaves, whose
// store holds a group with a member, a message with a file and the account
// itself, and a one-to-one Chat.
func leaveHarness(t *testing.T) (*harness, *store.Store, *error) {
	t.Helper()
	dir, fake := signedIn(t)
	leaveErr := new(error)
	out := &bytes.Buffer{}
	svc, err := New(dir, Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(out), nil, leaveNet{fake, leaveErr})
	must(t, err)
	must(t, svc.Start(context.Background()))
	t.Cleanup(svc.Close)
	h := &harness{t: t, dir: dir, fake: fake, svc: svc, out: out}
	st := svc.slotFor("fake", fakeAccount).st
	must(t, st.EnsureChat(leaveGroup, "", "group"))
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	_, err = st.SetMembers(leaveGroup, []store.Member{{ID: fakeAccount, Self: true}, {ID: "15555550123"}})
	must(t, err)
	_, err = st.InsertMessages([]store.Message{{Chat: leaveGroup, ID: "g1", Sender: "15555550123", TS: 1000, Kind: "image",
		File: &store.File{Name: "fixture.png", Mime: "image/png", URI: "fixture:g1"}}}, false)
	must(t, err)
	return h, st, leaveErr
}

// goneEvents counts the chat.changed events with reason gone for id.
func goneEvents(h *harness, id string) int {
	n := 0
	for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
		ev := item.(map[string]any)
		data, _ := ev["data"].(map[string]any)
		chat, _ := data["chat"].(map[string]any)
		if ev["event"] == "chat.changed" && data["reason"] == "gone" && chat["id"] == id {
			n++
		}
	}
	return n
}

func isListed(h *harness, id string) bool {
	for _, item := range h.ok("chats.list", map[string]any{"account": accountKey})["chats"].([]any) {
		if item.(map[string]any)["id"] == id {
			return true
		}
	}
	return false
}

// hello says per Network whether chats.leave can leave any of its Chats,
// and chats.list says per Chat whether it can leave that one.
func TestHelloAndChatsSayWhatCanBeLeft(t *testing.T) {
	h, _, _ := leaveHarness(t)
	nets := h.ok("hello", nil)["networks"].([]any)
	if leave, ok := nets[0].(map[string]any)["leave"].(bool); !ok || !leave {
		t.Errorf("hello on a Network that leaves: %v", nets)
	}
	if row := listed(t, h, leaveGroupID); row["can_leave"] != true || row["left"] != nil {
		t.Errorf("the group's row: %v", row)
	}
	if row := listed(t, h, otherChatID); row["can_leave"] != nil {
		t.Errorf("a one-to-one Chat says it can be left: %v", row)
	}

	dir, fake := signedIn(t)
	plain := start(t, dir, fake)
	defer plain.svc.Close()
	if leave, ok := plain.ok("hello", nil)["networks"].([]any)[0].(map[string]any)["leave"].(bool); !ok || leave {
		t.Errorf("hello on a Network that leaves nothing says leave %v", leave)
	}
}

// A leave the Network takes is done: the Chat is marked left and sends gone
// once, chats.list leaves it out, and its history stays readable. The same
// key again answers done though the Chat can no longer be left, and reaches
// nothing; a new key answers unsupported and stores nothing.
func TestLeave(t *testing.T) {
	h, st, _ := leaveHarness(t)
	params := map[string]any{"chat": leaveGroupID, "key": "L1"}
	if res := h.ok("chats.leave", params); res["status"] != StatusDone || res["method"] != "chats.leave" {
		t.Fatalf("leave: %v", res)
	}
	if h.fake.called("leave "+leaveGroup) != 1 {
		t.Fatalf("the Network saw %v", h.fake.calls)
	}
	if st.LeaveState(leaveGroup) != store.Left || goneEvents(h, leaveGroupID) != 1 || isListed(h, leaveGroupID) {
		t.Errorf("after the leave: state %q, gone events %d, listed %v", st.LeaveState(leaveGroup), goneEvents(h, leaveGroupID), isListed(h, leaveGroupID))
	}
	row := got(t, h, leaveGroupID)
	if row["left"] != true || row["can_leave"] != nil {
		t.Errorf("chats.get of the left Chat: %v", row)
	}
	for _, m := range row["members"].([]any) {
		if m.(map[string]any)["is_self"] == true {
			t.Errorf("the account is still a member: %v", row["members"])
		}
	}
	if page := h.ok("messages.page", map[string]any{"chat": leaveGroupID})["messages"].([]any); len(page) != 1 {
		t.Errorf("the left Chat's messages: %v", page)
	}
	if res := h.ok("file.get", map[string]any{"chat": leaveGroupID, "id": "g1"}); res["path"] == "" {
		t.Errorf("file.get in the left Chat: %v", res)
	}
	// The same key again: done, as the first time, before the gate that now
	// refuses the Chat.
	if res := h.ok("chats.leave", params); res["status"] != StatusDone || h.fake.called("leave") != 1 {
		t.Errorf("the same key again: %v, %d calls", res, h.fake.called("leave"))
	}
	if _, code := h.call("chats.leave", map[string]any{"chat": leaveGroupID, "key": "L2"}); code != protocol.CodeUnsupported {
		t.Errorf("a new key on the left Chat answered %q", code)
	}
	if res := h.ok("send.status", map[string]any{"account": accountKey, "key": "L2"}); res["status"] != StatusNeverStarted {
		t.Errorf("the refused leave stored its key: %v", res)
	}
	if goneEvents(h, leaveGroupID) != 1 {
		t.Errorf("gone sent %d times", goneEvents(h, leaveGroupID))
	}
	// A key another method used, or another Chat's, is reused.
	if _, code := h.call("chats.leave", map[string]any{"chat": otherChatID, "key": "L1"}); code != protocol.CodeKeyReused {
		t.Errorf("the key on another Chat answered %q", code)
	}
}

// Every refusal comes before the key is used, and nothing reaches the
// Network: a one-to-one Chat, a Chat the store does not hold, a Network
// that leaves nothing, a missing key, and a key another write used.
func TestLeaveRefusalsComeBeforeTheKey(t *testing.T) {
	h, st, _ := leaveHarness(t)
	must(t, st.EnsureChat(fakeOwnChat, "", "dm"))
	for _, c := range []struct {
		params map[string]any
		code   string
	}{
		{map[string]any{"chat": otherChatID, "key": "R1"}, protocol.CodeUnsupported},
		{map[string]any{"chat": ownChatID, "key": "R2"}, protocol.CodeUnsupported},
		{map[string]any{"chat": "fake##" + fakeAccount + "##nothing@fake", "key": "R3"}, protocol.CodeUnsupported},
		{map[string]any{"chat": leaveGroupID}, protocol.CodeKeyRequired},
		{map[string]any{"chat": "nonsense", "key": "R4"}, protocol.CodeBadRequest},
		{map[string]any{"chat": "fake##15555550999##" + leaveGroup, "key": "R5"}, protocol.CodeUnknownAccount},
	} {
		if _, code := h.call("chats.leave", c.params); code != c.code {
			t.Errorf("chats.leave %v answered %q, want %q", c.params, code, c.code)
		}
		if key, ok := c.params["key"]; ok {
			if res := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); res["status"] != StatusNeverStarted {
				t.Errorf("a refused leave stored its key %v: %v", key, res)
			}
		}
	}
	h.ok("markRead", map[string]any{"chat": ownChatID, "key": "R6"})
	if _, code := h.call("chats.leave", map[string]any{"chat": leaveGroupID, "key": "R6"}); code != protocol.CodeKeyReused {
		t.Errorf("a key markRead used answered %q", code)
	}
	if n := h.fake.called("leave"); n != 0 {
		t.Errorf("refused leaves reached the Network %d times", n)
	}

	// A Network that leaves nothing answers unsupported for its group.
	dir, fake := signedIn(t)
	plain := start(t, dir, fake)
	defer plain.svc.Close()
	must(t, plain.svc.slotFor("fake", fakeAccount).st.EnsureChat(leaveGroup, "", "group"))
	if _, code := plain.call("chats.leave", map[string]any{"chat": leaveGroupID, "key": "R7"}); code != protocol.CodeUnsupported {
		t.Errorf("a Network that leaves nothing answered %q", code)
	}
}

// A leave the Network surely refused is not done, and the Chat is as it
// was: listed, a member, and leavable with a new key.
func TestLeaveTheNetworkRefuses(t *testing.T) {
	h, st, leaveErr := leaveHarness(t)
	*leaveErr = NotSent(errSendFixture)
	if res := h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "N1"}); res["status"] != StatusNotDone {
		t.Fatalf("a refused leave: %v", res)
	}
	if st.LeaveState(leaveGroup) != store.LeaveNone || !isListed(h, leaveGroupID) || goneEvents(h, leaveGroupID) != 0 {
		t.Errorf("after a refused leave: state %q, listed %v", st.LeaveState(leaveGroup), isListed(h, leaveGroupID))
	}
	if n, _ := st.MemberCount(leaveGroup); n != 2 {
		t.Errorf("members after a refused leave: %d", n)
	}
	if row := listed(t, h, leaveGroupID); row["can_leave"] != true {
		t.Errorf("the group can no longer be left: %v", row)
	}
}

// A leave with no answer is unsure: the Chat stays listed and leavable,
// and stays marked leaving, so a delete the Network reports keeps its
// history (the stand-in's DeleteRoom). The same key again stays unsure and
// reaches nothing; a new key may try again.
func TestLeaveWithNoAnswerIsUnsure(t *testing.T) {
	h, st, leaveErr := leaveHarness(t)
	*leaveErr = errSendFixture
	if res := h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "U1"}); res["status"] != StatusUnsure {
		t.Fatalf("a leave with no answer: %v", res)
	}
	if st.LeaveState(leaveGroup) != store.Leaving || !isListed(h, leaveGroupID) || goneEvents(h, leaveGroupID) != 0 {
		t.Errorf("after an unsure leave: state %q, listed %v", st.LeaveState(leaveGroup), isListed(h, leaveGroupID))
	}
	if res := h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "U1"}); res["status"] != StatusUnsure || h.fake.called("leave") != 1 {
		t.Errorf("the unsure key again: %v, %d calls", res, h.fake.called("leave"))
	}
	// A retry the Network refuses, as it may once the account is already
	// out, keeps the mark the unsure leave made.
	*leaveErr = NotSent(errSendFixture)
	if res := h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "U3"}); res["status"] != StatusNotDone {
		t.Errorf("a refused retry: %v", res)
	}
	if st.LeaveState(leaveGroup) != store.Leaving {
		t.Errorf("a refused retry cleared the mark of the unsure leave: %q", st.LeaveState(leaveGroup))
	}
	*leaveErr = nil
	if res := h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "U2"}); res["status"] != StatusDone {
		t.Errorf("a new key after an unsure leave: %v", res)
	}
	if st.LeaveState(leaveGroup) != store.Left || goneEvents(h, leaveGroupID) != 1 {
		t.Errorf("after the second leave: state %q, gone %d", st.LeaveState(leaveGroup), goneEvents(h, leaveGroupID))
	}
}

// A left Chat takes no write, and a change the Network reports for it is
// not sent. The Network putting the account back (the stand-in clears the
// mark and announces the Chat as created) lists it again.
func TestALeftChatReturns(t *testing.T) {
	h, st, _ := leaveHarness(t)
	h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "B1"})
	sl := h.svc.slotFor("fake", fakeAccount)
	if err := h.svc.guardChat(sl, leaveGroup); err == nil {
		t.Error("the gate lets a write into a left Chat")
	}
	count := func(reason string) int {
		n := 0
		for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
			ev := item.(map[string]any)
			if data, _ := ev["data"].(map[string]any); ev["event"] == "chat.changed" && data["reason"] == reason {
				n++
			}
		}
		return n
	}
	sl.ChatChanged(leaveGroup, "name")
	if count("name") != 0 {
		t.Error("a change in a left Chat was sent")
	}
	if was := clearMark(t, st, leaveGroup); was != store.Left {
		t.Fatalf("the return found %q", was)
	}
	sl.ChatChanged(leaveGroup, "created")
	if count("created") != 1 || !isListed(h, leaveGroupID) {
		t.Errorf("the returned Chat: created %d, listed %v", count("created"), isListed(h, leaveGroupID))
	}
	if row := listed(t, h, leaveGroupID); row["can_leave"] != true || row["left"] != nil {
		t.Errorf("the returned Chat's row: %v", row)
	}
	if page := h.ok("messages.page", map[string]any{"chat": leaveGroupID})["messages"].([]any); len(page) != 1 {
		t.Errorf("the returned Chat's history: %v", page)
	}
}

// file.get reads a file fetched before the leave from the account's folder.
func TestLeftChatFileIsStillRead(t *testing.T) {
	h, _, _ := leaveHarness(t)
	h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "F1"})
	res := h.ok("file.get", map[string]any{"chat": leaveGroupID, "id": "g1"})
	path, _ := res["path"].(string)
	if _, err := os.Stat(path); err != nil || filepath.Dir(path) != filepath.Join(h.dir, "fake", fakeAccount, "files") {
		t.Errorf("file.get after the leave: %v, %v", res, err)
	}
}

// A Chat the account left answers older history from the store: asking
// the Network could make its room again, which reads as a return.
func TestOlderHistoryOfALeftChatStaysInTheStore(t *testing.T) {
	h, _, _ := leaveHarness(t)
	h.ok("messages.page", map[string]any{"chat": leaveGroupID, "older": true})
	if n := h.fake.called("older"); n != 1 {
		t.Fatalf("older history before the leave asked the Network %d times", n)
	}
	if res := h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "O1"}); res["status"] != StatusDone {
		t.Fatalf("the leave: %v", res)
	}
	res := h.ok("messages.page", map[string]any{"chat": leaveGroupID, "older": true})
	if n := h.fake.called("older"); n != 1 {
		t.Errorf("older history of a left Chat asked the Network")
	}
	if msgs, _ := res["messages"].([]any); len(msgs) != 1 {
		t.Errorf("older history of a left Chat: %v", res)
	}
}

// A change of a Chat sent while a leave of it ends goes out before the
// leave's gone, or not at all: one that read the Chat before the leave
// and paused building its row never follows the gone, which would list the
// Chat again for a caller reading the journal in order.
func TestNoChangeOfAChatFollowsItsGone(t *testing.T) {
	h, _, _ := leaveHarness(t)
	sl := h.svc.slotFor("fake", fakeAccount)
	paused, resume := make(chan struct{}), make(chan struct{})
	// Only the first CanLeave, the change's, pauses; the leave's own goes
	// straight through.
	var calls atomic.Int32
	canLeaveHook = func() {
		if calls.Add(1) == 1 {
			close(paused)
			<-resume
		}
	}
	t.Cleanup(func() { canLeaveHook = nil })
	changed := make(chan struct{})
	go func() {
		sl.ChatChanged(leaveGroup, "members")
		close(changed)
	}()
	<-paused
	left := make(chan map[string]any, 1)
	go func() { left <- h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "E1"}) }()
	time.Sleep(100 * time.Millisecond)
	close(resume)
	<-changed
	if res := <-left; res["status"] != StatusDone {
		t.Fatalf("the leave: %v", res)
	}
	gone := false
	for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
		ev := item.(map[string]any)
		data, _ := ev["data"].(map[string]any)
		chat, _ := data["chat"].(map[string]any)
		if ev["event"] != "chat.changed" || chat["id"] != leaveGroupID {
			continue
		}
		if gone {
			t.Errorf("a change after the gone: %v", data["reason"])
		}
		gone = gone || data["reason"] == "gone"
	}
	if !gone {
		t.Error("no gone")
	}
}

// Two leaves under one key, the second checked only after the first has
// finished, both answer done: a key seen before answers what it did even
// when the Chat can no longer be left.
func TestALeaveKeyAnswersDoneToARequestThatRacedIt(t *testing.T) {
	h, _, _ := leaveHarness(t)
	firstIn, secondIn := make(chan struct{}), make(chan struct{})
	releaseFirst, releaseSecond := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	canLeaveHook = func() {
		switch calls.Add(1) {
		case 1:
			close(firstIn)
			<-releaseFirst
		case 2:
			close(secondIn)
			<-releaseSecond
		}
	}
	t.Cleanup(func() { canLeaveHook = nil })
	answers := make(chan string, 2)
	leave := func() {
		raw, _ := json.Marshal(map[string]any{"chat": leaveGroupID, "key": "S1"})
		res, err := h.svc.Handle(context.Background(), "chats.leave", raw)
		if err != nil {
			answers <- protocol.CodeOf(err)
			return
		}
		answers <- res.(map[string]any)["status"].(string)
	}
	go leave()
	<-firstIn
	go leave()
	<-secondIn
	close(releaseFirst)
	if a := <-answers; a != StatusDone {
		t.Fatalf("the first leave: %s", a)
	}
	close(releaseSecond)
	if a := <-answers; a != StatusDone {
		t.Errorf("the second leave under the same key: %s", a)
	}
	if n := h.fake.called("leave"); n != 1 {
		t.Errorf("the Network got %d leaves", n)
	}
}
