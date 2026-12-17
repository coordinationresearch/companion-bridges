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

// muteNet is the fake as a Network whose Session mutes. muteErr is how it
// answers a mute.
type muteNet struct {
	*fakeNet
	muteErr *error
}

func (n muteNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	s, err := n.fakeNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	return muteSess{fakeSess: s.(*fakeSess), err: n.muteErr}, nil
}

type muteSess struct {
	*fakeSess
	err *error
}

// Mute is the Network taking the mute unless muteErr says otherwise. With
// failStore the store closes just after the Network took it, so the mute
// cannot be recorded.
func (s muteSess) Mute(ctx context.Context, chat string, until int64, took func() error) error {
	s.net.note(fmt.Sprintf("mute %s %d", chat, until))
	if *s.err != nil {
		return *s.err
	}
	if s.net.failStore {
		s.st.Close()
	}
	return took()
}

// muteHarness is a signed-in fake account on a Network that mutes, whose
// store holds a one-to-one Chat with someone else and a group. The fake's
// writes reach only the own Chat, so a mute that goes through shows it
// asks no write scope.
func muteHarness(t *testing.T) (*harness, *store.Store, *error) {
	t.Helper()
	dir, fake := signedIn(t)
	muteErr := new(error)
	out := &bytes.Buffer{}
	svc, err := New(dir, Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(out), nil, muteNet{fake, muteErr})
	must(t, err)
	must(t, svc.Start(context.Background()))
	t.Cleanup(svc.Close)
	h := &harness{t: t, dir: dir, fake: fake, svc: svc, out: out}
	st := svc.slotFor("fake", fakeAccount).st
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	must(t, st.EnsureChat(leaveGroup, "", "group"))
	return h, st, muteErr
}

// muteEvents counts the chat.changed events with reason mute for id, and
// gives the muted_until the last one carried.
func muteEvents(h *harness, id string) (int, any) {
	n := 0
	var last any
	for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
		ev := item.(map[string]any)
		data, _ := ev["data"].(map[string]any)
		chat, _ := data["chat"].(map[string]any)
		if ev["event"] == "chat.changed" && data["reason"] == "mute" && chat["id"] == id {
			n++
			last = chat["muted_until"]
		}
	}
	return n, last
}

func mutedUntil(t *testing.T, st *store.Store, chat string) int64 {
	t.Helper()
	c, err := st.GetChat(chat)
	if err != nil || c == nil {
		t.Fatalf("the stored Chat: %v %v", c, err)
	}
	return c.MutedUntil
}

// A mute reaches the Network once per key, is stored once the Network took
// it, and goes out as chat.changed with the reason mute. -1 is stored as a
// mute with no end, as the stand-in stores one the Network reports, and 0
// unmutes. A key seen before answers what it did and asks the Session
// nothing.
func TestMuteStoresWhatTheNetworkTook(t *testing.T) {
	h, st, _ := muteHarness(t)
	if res := h.ok("chats.mute", map[string]any{"chat": otherChatID, "key": "M1", "until": -1}); res["status"] != StatusDone {
		t.Fatalf("mute: %v", res)
	}
	if n := h.fake.called("mute " + fakeOtherChat + " -1"); n != 1 {
		t.Errorf("the Session was asked %d times", n)
	}
	if got := mutedUntil(t, st, fakeOtherChat); got != store.MutedForever {
		t.Errorf("stored muted_until %d, want %d", got, store.MutedForever)
	}
	if n, last := muteEvents(h, otherChatID); n != 1 || last != float64(store.MutedForever) {
		t.Errorf("mute events: %d, last muted_until %v", n, last)
	}
	if row := listed(t, h, otherChatID); row["muted_until"] != float64(store.MutedForever) {
		t.Errorf("the listed row: %v", row)
	}

	// The same key again: done, and nothing more reaches the Session.
	if res := h.ok("chats.mute", map[string]any{"chat": otherChatID, "key": "M1", "until": -1}); res["status"] != StatusDone {
		t.Errorf("the key again: %v", res)
	}
	if n := h.fake.called("mute "); n != 1 {
		t.Errorf("a key seen before reached the Session: %d mutes", n)
	}
	if n, _ := muteEvents(h, otherChatID); n != 1 {
		t.Errorf("a key seen before sent %d mute events", n)
	}
	if _, code := h.call("chats.mute", map[string]any{"chat": leaveGroupID, "key": "M1", "until": -1}); code != protocol.CodeKeyReused {
		t.Errorf("the key in another Chat answered %q", code)
	}

	// Unmute.
	if res := h.ok("chats.mute", map[string]any{"chat": otherChatID, "key": "M2", "until": 0}); res["status"] != StatusDone {
		t.Fatalf("unmute: %v", res)
	}
	if got := mutedUntil(t, st, fakeOtherChat); got != 0 {
		t.Errorf("after the unmute: muted_until %d", got)
	}
	if n, _ := muteEvents(h, otherChatID); n != 2 {
		t.Errorf("after the unmute: %d mute events", n)
	}
}

// No key, an until other than -1 or 0, a Chat the store
// does not hold, a left Chat and a Session that does not mute are each
// refused before the key is used: nothing reaches the Session and nothing
// is stored.
func TestMuteRefusals(t *testing.T) {
	h, st, _ := muteHarness(t)
	must(t, st.SetChatMuted(fakeOtherChat, 77))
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
		"no key":       {map[string]any{"chat": otherChatID, "until": -1}, protocol.CodeKeyRequired},
		"a past time":  {map[string]any{"chat": otherChatID, "key": "R1", "until": now - 1000}, protocol.CodeBadRequest},
		"a timed mute": {map[string]any{"chat": otherChatID, "key": "R6", "until": now + 3600000}, protocol.CodeBadRequest},
		"no until":     {map[string]any{"chat": otherChatID, "key": "R7"}, protocol.CodeBadRequest},
		"below -1":     {map[string]any{"chat": otherChatID, "key": "R2", "until": -2}, protocol.CodeBadRequest},
		"no Chat":      {map[string]any{"key": "R3", "until": -1}, protocol.CodeBadRequest},
		"unknown Chat": {map[string]any{"chat": "fake##" + fakeAccount + "##15555550199@fake", "key": "R4", "until": -1}, protocol.CodeNotOwnChat},
		"a left Chat":  {map[string]any{"chat": "fake##" + fakeAccount + "##" + left, "key": "R5", "until": -1}, protocol.CodeNotOwnChat},
	} {
		if _, code := h.call("chats.mute", c.params); code != c.want {
			t.Errorf("%s answered %q, want %q", name, code, c.want)
		}
		if key, _ := c.params["key"].(string); key != "" {
			if res := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); res["status"] != StatusNeverStarted {
				t.Errorf("%s used its key: %v", name, res)
			}
		}
	}
	if n := h.fake.called("mute "); n != 0 {
		t.Errorf("refused mutes reached the Session %d times", n)
	}
	if got := mutedUntil(t, st, fakeOtherChat); got != 77 {
		t.Errorf("a refused mute changed the store: %d", got)
	}
	if n, _ := muteEvents(h, otherChatID); n != 0 {
		t.Errorf("a refused mute sent %d events", n)
	}

	// A Session that does not mute answers unsupported.
	dir, fake := signedIn(t)
	plain := start(t, dir, fake)
	defer plain.svc.Close()
	must(t, plain.svc.slotFor("fake", fakeAccount).st.EnsureChat(fakeOtherChat, "", "dm"))
	if _, code := plain.call("chats.mute", map[string]any{"chat": otherChatID, "key": "U1", "until": -1}); code != protocol.CodeUnsupported {
		t.Errorf("a Session that does not mute answered %q", code)
	}
}

// A mute the Network surely refused answers not_done, and one whose answer
// was lost answers unsure. Neither changes the store or sends an event.
func TestMuteTheNetworkDidNotTakeStoresNothing(t *testing.T) {
	h, st, muteErr := muteHarness(t)
	must(t, st.SetChatMuted(fakeOtherChat, 0))
	for key, c := range map[string]struct {
		err  error
		want string
	}{
		"N1": {NotSent(errors.New("refused")), StatusNotDone},
		"N2": {errors.New("the answer was lost"), StatusUnsure},
	} {
		*muteErr = c.err
		if res := h.ok("chats.mute", map[string]any{"chat": otherChatID, "key": key, "until": -1}); res["status"] != c.want {
			t.Errorf("%v answered %v, want %s", c.err, res, c.want)
		}
	}
	if got := mutedUntil(t, st, fakeOtherChat); got != 0 {
		t.Errorf("a mute the Network did not take was stored: %d", got)
	}
	if n, _ := muteEvents(h, otherChatID); n != 0 {
		t.Errorf("a mute the Network did not take sent %d events", n)
	}
}

// A mute the Network took that the store then fails to record answers
// unsure, and sends no event: the caller can't count on the row.
func TestMuteTheStoreFailedIsUnsure(t *testing.T) {
	h, _, _ := muteHarness(t)
	h.fake.failStore = true
	if res := h.ok("chats.mute", map[string]any{"chat": otherChatID, "key": "S1", "until": -1}); res["status"] != StatusUnsure {
		t.Errorf("a mute the store could not record: %v", res)
	}
	if n, _ := muteEvents(h, otherChatID); n != 0 {
		t.Errorf("a mute the store could not record sent %d events", n)
	}
}
