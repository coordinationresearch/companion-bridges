package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// tagNet is the fake as a Network whose Session tags. tagErr is how it
// answers a tag.
type tagNet struct {
	*fakeNet
	tagErr *error
}

func (n tagNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	s, err := n.fakeNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	return tagSess{fakeSess: s.(*fakeSess), err: n.tagErr}, nil
}

type tagSess struct {
	*fakeSess
	err *error
}

// Tag is the Network taking the tag unless tagErr says otherwise. With
// failStore the store closes just after the Network took it, so the tag
// cannot be recorded.
func (s tagSess) Tag(ctx context.Context, chat, tag string, took func() error) error {
	s.net.note(fmt.Sprintf("tag %s %q", chat, tag))
	if *s.err != nil {
		return *s.err
	}
	if s.net.failStore {
		s.st.Close()
	}
	return took()
}

// tagHarness is a signed-in fake account on a Network that tags, whose
// store holds a one-to-one Chat with someone else and a group. The fake's
// writes reach only the own Chat, so a tag that goes through shows it asks
// no write scope.
func tagHarness(t *testing.T) (*harness, *store.Store, *error) {
	t.Helper()
	dir, fake := signedIn(t)
	tagErr := new(error)
	out := &bytes.Buffer{}
	svc, err := New(dir, Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(out), nil, tagNet{fake, tagErr})
	must(t, err)
	must(t, svc.Start(context.Background()))
	t.Cleanup(svc.Close)
	h := &harness{t: t, dir: dir, fake: fake, svc: svc, out: out}
	st := svc.slotFor("fake", fakeAccount).st
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	must(t, st.EnsureChat(leaveGroup, "", "group"))
	return h, st, tagErr
}

// tagEvents counts the chat.changed events with reason tag for id, and
// gives the tag the last one carried.
func tagEvents(h *harness, id string) (int, any) {
	n := 0
	var last any
	for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
		ev := item.(map[string]any)
		data, _ := ev["data"].(map[string]any)
		chat, _ := data["chat"].(map[string]any)
		if ev["event"] == "chat.changed" && data["reason"] == "tag" && chat["id"] == id {
			n++
			last = chat["tag"]
		}
	}
	return n, last
}

func storedTag(t *testing.T, st *store.Store, chat string) string {
	t.Helper()
	c, err := st.GetChat(chat)
	if err != nil || c == nil {
		t.Fatalf("the stored Chat: %v %v", c, err)
	}
	return c.Tag
}

// hello lists chats.tag, so a caller asks only a build that answers it.
func TestHelloListsChatsTag(t *testing.T) {
	h, _, _ := tagHarness(t)
	methods, _ := h.ok("hello", map[string]any{})["methods"].([]any)
	for _, m := range methods {
		if m == "chats.tag" {
			return
		}
	}
	t.Errorf("hello's methods leave out chats.tag: %v", methods)
}

// A pin reaches the Network once per key, is stored once the Network took
// it, and goes out as chat.changed with the reason tag. An unpin stores no
// tag. A key seen before answers what it did and asks the Session nothing.
func TestTagStoresWhatTheNetworkTook(t *testing.T) {
	h, st, _ := tagHarness(t)
	if res := h.ok("chats.tag", map[string]any{"chat": otherChatID, "key": "T1", "tag": store.TagPinned}); res["status"] != StatusDone {
		t.Fatalf("pin: %v", res)
	}
	if n := h.fake.called(fmt.Sprintf("tag %s %q", fakeOtherChat, store.TagPinned)); n != 1 {
		t.Errorf("the Session was asked %d times", n)
	}
	if got := storedTag(t, st, fakeOtherChat); got != store.TagPinned {
		t.Errorf("stored tag %q", got)
	}
	if n, last := tagEvents(h, otherChatID); n != 1 || last != store.TagPinned {
		t.Errorf("tag events: %d, last tag %v", n, last)
	}
	if row := listed(t, h, otherChatID); row["tag"] != store.TagPinned {
		t.Errorf("the listed row: %v", row)
	}

	// The same key again: done, and nothing more reaches the Session.
	if res := h.ok("chats.tag", map[string]any{"chat": otherChatID, "key": "T1", "tag": store.TagPinned}); res["status"] != StatusDone {
		t.Errorf("the key again: %v", res)
	}
	if n := h.fake.called("tag "); n != 1 {
		t.Errorf("a key seen before reached the Session: %d tags", n)
	}
	if n, _ := tagEvents(h, otherChatID); n != 1 {
		t.Errorf("a key seen before sent %d tag events", n)
	}
	if _, code := h.call("chats.tag", map[string]any{"chat": leaveGroupID, "key": "T1", "tag": store.TagPinned}); code != protocol.CodeKeyReused {
		t.Errorf("the key in another Chat answered %q", code)
	}

	// Unpin.
	if res := h.ok("chats.tag", map[string]any{"chat": otherChatID, "key": "T2", "tag": ""}); res["status"] != StatusDone {
		t.Fatalf("unpin: %v", res)
	}
	if got := storedTag(t, st, fakeOtherChat); got != "" {
		t.Errorf("after the unpin: tag %q", got)
	}
	if n, _ := tagEvents(h, otherChatID); n != 2 {
		t.Errorf("after the unpin: %d tag events", n)
	}
	if row := listed(t, h, otherChatID); row["tag"] != nil {
		t.Errorf("the listed row after the unpin: %v", row)
	}
}

// No key, a missing tag, a tag other than the pin, a Chat the store does
// not hold, a left Chat and a Session that does not tag are each refused
// before the key is used: nothing reaches the Session and nothing is
// stored.
func TestTagRefusals(t *testing.T) {
	h, st, _ := tagHarness(t)
	must(t, st.SetChatTag(fakeOtherChat, "m.lowpriority"))
	left := "15555550124@fake"
	must(t, st.EnsureChat(left, "", "group"))
	now := time.Now().UnixMilli()
	if _, err := st.MarkLeaving(left, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ConfirmLeave(left, now); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		params map[string]any
		want   string
	}{
		"no key":           {map[string]any{"chat": otherChatID, "tag": store.TagPinned}, protocol.CodeKeyRequired},
		"no tag":           {map[string]any{"chat": otherChatID, "key": "R1"}, protocol.CodeBadRequest},
		"low priority":     {map[string]any{"chat": otherChatID, "key": "R2", "tag": "m.lowpriority"}, protocol.CodeBadRequest},
		"another tag":      {map[string]any{"chat": otherChatID, "key": "R6", "tag": "u.work"}, protocol.CodeBadRequest},
		"a tag not a text": {map[string]any{"chat": otherChatID, "key": "R7", "tag": true}, protocol.CodeBadRequest},
		"no Chat":          {map[string]any{"key": "R3", "tag": store.TagPinned}, protocol.CodeBadRequest},
		"unknown Chat":     {map[string]any{"chat": "fake##" + fakeAccount + "##15555550199@fake", "key": "R4", "tag": store.TagPinned}, protocol.CodeNotOwnChat},
		"a left Chat":      {map[string]any{"chat": "fake##" + fakeAccount + "##" + left, "key": "R5", "tag": store.TagPinned}, protocol.CodeNotOwnChat},
	} {
		if _, code := h.call("chats.tag", c.params); code != c.want {
			t.Errorf("%s answered %q, want %q", name, code, c.want)
		}
		if key, _ := c.params["key"].(string); key != "" {
			if res := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); res["status"] != StatusNeverStarted {
				t.Errorf("%s used its key: %v", name, res)
			}
		}
	}
	if n := h.fake.called("tag "); n != 0 {
		t.Errorf("refused tags reached the Session %d times", n)
	}
	if got := storedTag(t, st, fakeOtherChat); got != "m.lowpriority" {
		t.Errorf("a refused tag changed the store: %q", got)
	}
	if n, _ := tagEvents(h, otherChatID); n != 0 {
		t.Errorf("a refused tag sent %d events", n)
	}

	// A Session that does not tag answers unsupported.
	dir, fake := signedIn(t)
	plain := start(t, dir, fake)
	defer plain.svc.Close()
	must(t, plain.svc.slotFor("fake", fakeAccount).st.EnsureChat(fakeOtherChat, "", "dm"))
	if _, code := plain.call("chats.tag", map[string]any{"chat": otherChatID, "key": "U1", "tag": store.TagPinned}); code != protocol.CodeUnsupported {
		t.Errorf("a Session that does not tag answered %q", code)
	}
}

// A tag the Network surely refused answers not_done, and one whose answer
// was lost answers unsure. Neither changes the store or sends an event.
func TestTagTheNetworkDidNotTakeStoresNothing(t *testing.T) {
	h, st, tagErr := tagHarness(t)
	for key, c := range map[string]struct {
		err  error
		want string
	}{
		"N1": {NotSent(errors.New("refused")), StatusNotDone},
		"N2": {errors.New("the answer was lost"), StatusUnsure},
	} {
		*tagErr = c.err
		if res := h.ok("chats.tag", map[string]any{"chat": otherChatID, "key": key, "tag": store.TagPinned}); res["status"] != c.want {
			t.Errorf("%v answered %v, want %s", c.err, res, c.want)
		}
	}
	if got := storedTag(t, st, fakeOtherChat); got != "" {
		t.Errorf("a tag the Network did not take was stored: %q", got)
	}
	if n, _ := tagEvents(h, otherChatID); n != 0 {
		t.Errorf("a tag the Network did not take sent %d events", n)
	}
}

// A tag the Network took that the store then fails to record answers
// unsure, and sends no event: the caller can't count on the row.
func TestTagTheStoreFailedIsUnsure(t *testing.T) {
	h, _, _ := tagHarness(t)
	h.fake.failStore = true
	if res := h.ok("chats.tag", map[string]any{"chat": otherChatID, "key": "S1", "tag": store.TagPinned}); res["status"] != StatusUnsure {
		t.Errorf("a tag the store could not record: %v", res)
	}
	if n, _ := tagEvents(h, otherChatID); n != 0 {
		t.Errorf("a tag the store could not record sent %d events", n)
	}
}
