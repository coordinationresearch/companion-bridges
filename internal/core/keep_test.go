package core

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// seedThree stores three messages in the fixture account's other Chat, in a
// folder whose store is not open.
func seedThree(t *testing.T, folder string) {
	t.Helper()
	must(t, store.EnsureDir(folder))
	st, err := store.Open(filepath.Join(folder, "messages.db"))
	must(t, err)
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	_, err = st.InsertMessages([]store.Message{
		{Chat: fakeOtherChat, ID: "m1", Sender: fakeOther, TS: 1000, Kind: "text", Text: "fixture one"},
		{Chat: fakeOtherChat, ID: "m2", Sender: fakeOther, TS: 2000, Kind: "text", Text: "fixture two"},
		{Chat: fakeOtherChat, ID: "m3", Sender: fakeOther, TS: 3000, Kind: "text", Text: "fixture three"},
	}, false)
	must(t, err)
	must(t, st.Close())
}

// hiddenFolders lists the folders under the fake Network whose names start
// with a dot: sign-ins and folders set aside.
func hiddenFolders(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	for _, name := range folderNames(t, filepath.Join(dir, "fake")) {
		if strings.HasPrefix(name, ".") {
			out = append(out, name)
		}
	}
	return out
}

// Signing in again as the same account joins whatever its folder holds,
// whether the account was signed in, or signed out by the Network. Only the
// sign-in's keys go.
func TestSignInAgainJoinsTheAccountsHistory(t *testing.T) {
	for _, state := range []string{StateConnected, StateSignedOutByNetwork} {
		dir, fake := signedIn(t)
		seedThree(t, filepath.Join(dir, "fake", fakeAccount))
		h := start(t, dir, fake)
		h.svc.slotFor("fake", fakeAccount).State(state, "")
		signInAs(t, h, fakeAccount, nil)
		if got := pageTexts(t, h, otherChatID); len(got) != 3 || got["m2"] != "fixture two" {
			t.Errorf("%s: messages after signing in again: %v", state, got)
		}
		if rows := accountRows(t, h); len(rows) != 1 || rows[0]["history"] != nil {
			t.Errorf("%s: accounts: %v", state, rows)
		}
		h.svc.Close()
		again := start(t, dir, newFake())
		if got := pageTexts(t, again, otherChatID); len(got) != 3 {
			t.Errorf("%s: messages after a restart: %v", state, got)
		}
		if names := folderNames(t, filepath.Join(dir, "fake")); len(names) != 1 || names[0] != fakeAccount {
			t.Errorf("%s: folders: %v", state, names)
		}
		again.svc.Close()
	}
}

// A sign-out cut off before its folder was marked kept leaves a folder that
// looks signed in. A finished sign-in beside it at the next start joins it.
func TestStartJoinsAnUnmarkedFolderToAFinishedSignIn(t *testing.T) {
	dir, fake := signedIn(t)
	seedThree(t, filepath.Join(dir, "fake", fakeAccount))
	markedPending(t, dir, "abc")
	h := start(t, dir, fake)
	defer h.svc.Close()
	if got := pageTexts(t, h, otherChatID); len(got) != 3 {
		t.Errorf("messages after the start: %v", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "fake", fakeAccount, "new")); err != nil {
		t.Errorf("the account folder is not the new sign-in's: %v", err)
	}
	if hidden := hiddenFolders(t, dir); len(hidden) != 0 {
		t.Errorf("folders left: %v", hidden)
	}
}

// Of two finished sign-ins for one account, the older one's history joins
// the newer one before the older folder goes.
func TestStartJoinsTheOlderOfTwoFinishedSignIns(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	older := markedPending(t, dir, "zzz")
	seedThree(t, older)
	newer := markedPending(t, dir, "aaa")
	info, err := os.Stat(filepath.Join(newer, markerFile))
	must(t, err)
	before := info.ModTime().Add(-10 * time.Second)
	must(t, os.Chtimes(filepath.Join(older, markerFile), before, before))
	h := start(t, dir, newFake())
	defer h.svc.Close()
	if got := pageTexts(t, h, otherChatID); len(got) != 3 {
		t.Errorf("messages after the start: %v", got)
	}
	if names := folderNames(t, filepath.Join(dir, "fake")); len(names) != 1 || names[0] != fakeAccount {
		t.Errorf("folders: %v", names)
	}
}

// newerFolder makes the fixture account's folder hold a messages.db from a
// newer layout, with a table this binary does not know, and returns what
// every file in the folder holds.
func newerFolder(t *testing.T, dir string) map[string]string {
	t.Helper()
	folder := filepath.Join(dir, "fake", fakeAccount)
	seedThree(t, folder)
	db, err := store.OpenDB(filepath.Join(folder, "messages.db"))
	must(t, err)
	_, err = db.Exec(`CREATE TABLE later (id TEXT); PRAGMA user_version = 99`)
	must(t, err)
	must(t, db.Close())
	return folderBytes(t, folder)
}

func folderBytes(t *testing.T, folder string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, name := range folderNames(t, folder) {
		b, err := os.ReadFile(filepath.Join(folder, name))
		must(t, err)
		out[name] = string(b)
	}
	return out
}

// A folder that did not open is never removed or changed by a sign-in. The
// sign-in for that account is refused with folder_did_not_open, its new
// device is signed out, and the folder stays as it was.
func TestSignInAgainLeavesAFolderThatDidNotOpen(t *testing.T) {
	dir, fake := signedIn(t)
	before := newerFolder(t, dir)
	h := start(t, dir, fake)
	defer h.svc.Close()
	if rows := accountRows(t, h); len(rows) != 1 || rows[0]["code"] != StateCodeFolderDidNotOpen {
		t.Fatalf("accounts: %v", rows)
	}
	logouts := fake.called("logout")
	signInAs(t, h, fakeAccount, nil)
	// The event is sent just after the sign-in leaves the list, so the
	// journal is read until it is there.
	var refused bool
	for deadline := time.Now().Add(5 * time.Second); !refused && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
			ev := item.(map[string]any)
			data := fmtJSON(ev["data"])
			if ev["event"] == "login.step" && strings.Contains(data, `"code":"folder_did_not_open"`) && strings.Contains(data, `"type":"failed"`) {
				refused = true
			}
		}
	}
	if !refused {
		t.Error("no login.step says the sign-in was refused with folder_did_not_open")
	}
	if fake.called("logout") != logouts+1 {
		t.Error("the refused sign-in's device was not signed out")
	}
	after := folderBytes(t, filepath.Join(dir, "fake", fakeAccount))
	if len(after) != len(before) {
		t.Errorf("the folder changed: %d files, was %d", len(after), len(before))
	}
	for name, b := range before {
		if after[name] != b {
			t.Errorf("%s changed", name)
		}
	}
	if names := folderNames(t, filepath.Join(dir, "fake")); len(names) != 1 {
		t.Errorf("folders: %v", names)
	}
	if rows := accountRows(t, h); len(rows) != 1 || rows[0]["code"] != StateCodeFolderDidNotOpen {
		t.Errorf("accounts after the refusal: %v", rows)
	}
}

// history.delete removes the account's events from events.db, so their text
// cannot be replayed, and a reader that held any of them is told to read
// state afresh.
func TestHistoryDeleteRemovesTheAccountsEvents(t *testing.T) {
	const text = "fixture text 4471"
	h, _ := readsHarness(t)
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "K", "text": text}); st["status"] != StatusDone {
		t.Fatalf("send: %v", st)
	}
	h.ok("logout", map[string]any{"account": accountKey, "keep_history": true})
	before := h.ok("events.since", map[string]any{"seq": 0})
	latest := before["latest"].(float64)
	if !strings.Contains(fmtJSON(before["events"]), text) {
		t.Fatal("the send's event is not in the journal")
	}
	h.ok("history.delete", map[string]any{"network": "fake", "account": fakeAccount})

	all := h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})
	for _, item := range all["events"].([]any) {
		ev := item.(map[string]any)
		if ev["account"] == accountKey && ev["event"] != "history.deleted" {
			t.Errorf("an event of the deleted account is still there: %v", ev["event"])
		}
	}
	if all["gap"] != true {
		t.Error("a reader from before the delete is not told to read afresh")
	}
	caughtUp := h.ok("events.since", map[string]any{"seq": latest})
	evs := caughtUp["events"].([]any)
	if caughtUp["gap"] != false || len(evs) != 1 || evs[0].(map[string]any)["event"] != "history.deleted" {
		t.Errorf("a reader that held every event: %v", caughtUp)
	}
	h.svc.Close()
	for _, name := range []string{"events.db", "events.db-wal"} {
		b, err := os.ReadFile(filepath.Join(h.dir, name))
		if err == nil && strings.Contains(string(b), text) {
			t.Errorf("%s still holds the text", name)
		}
	}
}

func fmtJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// A logout and a sign-in to the same account that run at once take turns:
// the sign-in waits for the sign-out to keep the history and then joins it.
// Run together, the sign-in moved the folder away under the sign-out, which
// then listed the account as a folder that did not open.
func TestLogoutAndSignInToOneAccountTakeTurns(t *testing.T) {
	dir, fake := signedIn(t)
	seedThree(t, filepath.Join(dir, "fake", fakeAccount))
	h := start(t, dir, fake)
	defer h.svc.Close()
	gate, entered := make(chan struct{}), make(chan struct{}, 1)
	fake.mu.Lock()
	fake.logoutGate, fake.logoutEntered = gate, entered
	fake.mu.Unlock()
	loggedOut := make(chan string, 1)
	go func() {
		_, code := h.call("logout", map[string]any{"account": accountKey})
		loggedOut <- code
	}()
	<-entered
	h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})
	fake.steps <- &Step{Type: StepComplete, Account: fakeAccount}
	time.Sleep(300 * time.Millisecond)
	close(gate)
	if code := <-loggedOut; code != "" {
		t.Errorf("logout: %q", code)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		h.svc.mu.Lock()
		n := len(h.svc.logins)
		h.svc.mu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the sign-in did not complete")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if h.svc.failedAt("fake", fakeAccount) != nil {
		t.Error("the account is listed as a folder that did not open")
	}
	if rows := accountRows(t, h); len(rows) != 1 || rows[0]["history"] != nil {
		t.Errorf("accounts: %v", rows)
	}
	if got := pageTexts(t, h, otherChatID); len(got) != 3 {
		t.Errorf("messages: %v", got)
	}
	if k := keptFolders(t, dir); len(k) != 0 {
		t.Errorf("kept folders: %v", k)
	}
}

// Two logouts of one account at once: the second waits for the first and is
// refused, and the account is listed once, signed out with its history.
func TestTwoLogoutsOfOneAccountTakeTurns(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	gate, entered := make(chan struct{}), make(chan struct{}, 1)
	fake.mu.Lock()
	fake.logoutGate, fake.logoutEntered = gate, entered
	fake.mu.Unlock()
	first := make(chan string, 1)
	go func() {
		_, code := h.call("logout", map[string]any{"account": accountKey})
		first <- code
	}()
	<-entered
	second := make(chan string, 1)
	go func() {
		_, code := h.call("logout", map[string]any{"account": accountKey})
		second <- code
	}()
	time.Sleep(300 * time.Millisecond)
	close(gate)
	codes := []string{<-first, <-second}
	if codes[0] != "" || codes[1] != protocol.CodeBadRequest {
		t.Errorf("logout codes: %v", codes)
	}
	if h.svc.failedAt("fake", fakeAccount) != nil {
		t.Error("the account is listed as a folder that did not open")
	}
	if rows := accountRows(t, h); len(rows) != 1 || rows[0]["history"] != true {
		t.Errorf("accounts: %v", rows)
	}
}

// A folder set aside by an earlier binary, which removed it without a join,
// is joined to the account at the next start and then goes.
func TestStartJoinsAFolderSetAside(t *testing.T) {
	dir, fake := signedIn(t)
	aside := filepath.Join(dir, "fake", legacyAsidePrefix+fakeAccount+"-1700000000")
	seedThree(t, aside)
	must(t, os.WriteFile(filepath.Join(aside, "bridge.db"), []byte(fakeAccount), 0o600))
	h := start(t, dir, fake)
	defer h.svc.Close()
	if got := pageTexts(t, h, otherChatID); len(got) != 3 {
		t.Errorf("messages after the start: %v", got)
	}
	if hidden := hiddenFolders(t, dir); len(hidden) != 0 {
		t.Errorf("folders left: %v", hidden)
	}
	checkModes(t, dir)
}
