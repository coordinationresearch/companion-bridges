package core

import (
	"strings"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

const windowText = "fixture window 6620"

// arriveBeforeTheAccount delivers a message to a sign-in that the Network
// has completed and the program has not yet settled: its account is not
// known.
func arriveBeforeTheAccount(t *testing.T, h *harness) {
	t.Helper()
	login := h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})["login"].(string)
	sl, err := h.svc.loginSlot(login)
	must(t, err)
	m := store.Message{Chat: fakeOtherChat, ID: "w1", Sender: fakeOther, TS: 5000, Kind: "text", Text: windowText}
	must(t, sl.st.EnsureChat(fakeOtherChat, "", "dm"))
	_, err = sl.st.InsertMessages([]store.Message{m}, false)
	must(t, err)
	sl.ChatChanged(fakeOtherChat, "message")
	sl.MessageNew(m)
	h.fake.steps <- &Step{Type: StepComplete, Account: fakeAccount}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		h.svc.mu.Lock()
		n := len(h.svc.logins)
		h.svc.mu.Unlock()
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the sign-in did not end")
		}
	}
}

func journalText(t *testing.T, h *harness) string {
	t.Helper()
	return fmtJSON(h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"])
}

// An event the Network sends after it completes a sign-in and before the
// program has its account carries that account, so history.delete removes
// it with the rest.
func TestEventsFromTheSignInWindowCarryTheAccount(t *testing.T) {
	h := keptHarness(t)
	defer h.svc.Close()
	arriveBeforeTheAccount(t, h)
	var found bool
	for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
		ev := item.(map[string]any)
		if !strings.Contains(fmtJSON(ev), windowText) {
			continue
		}
		if ev["account"] != accountKey || !strings.Contains(fmtJSON(ev["data"]), otherChatID) {
			t.Errorf("an event from the sign-in window: %v", ev)
		}
		found = found || ev["event"] == "message.new"
	}
	if !found {
		t.Fatal("the message from the sign-in window was never sent")
	}
	h.ok("logout", map[string]any{"account": accountKey})
	h.ok("history.delete", map[string]any{"network": "fake", "account": fakeAccount})
	if strings.Contains(journalText(t, h), windowText) {
		t.Error("events.since replays the text after history.delete")
	}
}

// A sign-in refused with folder_did_not_open leaves no event of what its
// Network sent meanwhile.
func TestRefusedSignInLeavesNoEvents(t *testing.T) {
	dir, fake := signedIn(t)
	newerFolder(t, dir)
	h := start(t, dir, fake)
	defer h.svc.Close()
	arriveBeforeTheAccount(t, h)
	if strings.Contains(journalText(t, h), windowText) {
		t.Error("the refused sign-in left its text in the journal")
	}
}
