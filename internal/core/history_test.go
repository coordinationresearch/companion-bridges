package core

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// sentEvents reads every event the harness wrote to stdout.
func sentEvents(t *testing.T, h *harness) []protocol.Event {
	t.Helper()
	var out []protocol.Event
	sc := bufio.NewScanner(bytes.NewReader(h.out.Bytes()))
	for sc.Scan() {
		var ev protocol.Event
		must(t, json.Unmarshal(sc.Bytes(), &ev))
		out = append(out, ev)
	}
	return out
}

func accountRows(t *testing.T, h *harness) []map[string]any {
	t.Helper()
	var rows []map[string]any
	for _, item := range h.ok("accounts", nil)["accounts"].([]any) {
		rows = append(rows, item.(map[string]any))
	}
	return rows
}

// seedHistory stores two Chats with messages, members and a name, and a file
// fetched for one message, in the signed-in fixture account.
func seedHistory(t *testing.T, h *harness, st *store.Store) {
	t.Helper()
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	must(t, st.EnsureChat(fakeOwnChat, "", "dm"))
	_, err := st.SetMembers(fakeOtherChat, []store.Member{{ID: fakeOther}, {ID: fakeAccount, Self: true}})
	must(t, err)
	must(t, st.SetContact(fakeOther, "Fixture Person"))
	_, err = st.InsertMessages([]store.Message{
		{Chat: fakeOtherChat, ID: "m1", Sender: fakeOther, TS: 1000, Kind: "text", Text: "fixture one"},
		{Chat: fakeOtherChat, ID: "m2", Sender: fakeOther, TS: 2000, Kind: "image", File: &store.File{URI: "mxc://fixture/fetched", Name: "fetched.png"}},
		{Chat: fakeOtherChat, ID: "m3", Sender: fakeOther, TS: 3000, Kind: "image", File: &store.File{URI: "mxc://fixture/never", Name: "never.png"}},
	}, false)
	must(t, err)
	files := filepath.Join(h.dir, "fake", fakeAccount, "files")
	must(t, store.EnsureDir(files))
	must(t, os.WriteFile(filepath.Join(files, "m2"), []byte("fixture bytes"), 0o600))
	// A file a connector keeps beside bridge.db, such as a key store. It
	// must go with the sign-in, though the program never named it.
	must(t, os.WriteFile(filepath.Join(h.dir, "fake", fakeAccount, "device-keys"), []byte("fixture"), 0o600))
}

// keptHarness signs the fixture account out with its history kept.
func keptHarness(t *testing.T) *harness {
	t.Helper()
	h, st := readsHarness(t)
	seedHistory(t, h, st)
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "K", "text": "fixture"}); st["status"] != StatusDone {
		t.Fatalf("send: %v", st)
	}
	out := h.ok("logout", map[string]any{"account": accountKey, "keep_history": true})
	if out["network_told"] != true {
		t.Fatalf("logout: %v", out)
	}
	if h.fake.called("logout") != 1 {
		t.Fatal("the Network was not told")
	}
	return h
}

// checkKeptReads checks that a signed-out account answers every read from
// its store and refuses everything that needs the Network.
func checkKeptReads(t *testing.T, h *harness) {
	t.Helper()
	rows := accountRows(t, h)
	if len(rows) != 1 || rows[0]["id"] != accountKey || rows[0]["state"] != StateSignedOut || rows[0]["history"] != true || rows[0]["own_chat"] != nil {
		t.Fatalf("accounts: %v", rows)
	}
	row := listed(t, h, otherChatID)
	if row["name"] != "Fixture Person" || row["member_count"] != float64(2) || row["own_chat"] != false {
		t.Errorf("chats.list: %v", row)
	}
	chat := got(t, h, otherChatID)
	members := chat["members"].([]any)
	if len(members) != 2 || members[0].(map[string]any)["handle"].(map[string]any)["kind"] != HandlePhone {
		t.Errorf("chats.get members, with the Network's Handle rule: %v", members)
	}
	page := h.ok("messages.page", map[string]any{"chat": otherChatID})
	if msgs := page["messages"].([]any); len(msgs) != 3 || page["start"] != false {
		t.Errorf("messages.page: %v", page)
	}
	if m := h.ok("messages.get", map[string]any{"chat": otherChatID, "id": "m1"})["message"].(map[string]any); m["text"] != "fixture one" {
		t.Errorf("messages.get: %v", m)
	}
	if f := h.ok("file.get", map[string]any{"chat": otherChatID, "id": "m2"}); f["size"] != float64(len("fixture bytes")) {
		t.Errorf("file.get of a file fetched before the sign-out: %v", f)
	}
	sends := h.fake.called("send")
	for _, c := range []struct {
		method string
		params map[string]any
	}{
		{"file.get", map[string]any{"chat": otherChatID, "id": "m3"}},
		{"messages.page", map[string]any{"chat": otherChatID, "older": true}},
		{"send", map[string]any{"chat": ownChatID, "key": "K2", "text": "fixture"}},
		{"send", map[string]any{"chat": otherChatID, "key": "K3", "text": "fixture"}},
		{"react", map[string]any{"chat": ownChatID, "key": "K4", "message": "m1", "emoji": "👍"}},
		{"markRead", map[string]any{"chat": ownChatID, "key": "K5"}},
		{"logout", map[string]any{"account": accountKey}},
	} {
		want := protocol.CodeNotSignedIn
		if c.method == "logout" {
			want = protocol.CodeBadRequest
		}
		if _, code := h.call(c.method, c.params); code != want {
			t.Errorf("%s %v: got %q, want %s", c.method, c.params, code, want)
		}
	}
	if h.fake.called("send") != sends {
		t.Error("a write reached the Network")
	}
	if st := h.ok("send.status", map[string]any{"account": accountKey, "key": "K"}); st["status"] != StatusDone {
		t.Errorf("send.status of a key from before the sign-out: %v", st)
	}
	if st := h.ok("send.status", map[string]any{"account": accountKey, "key": "K2"}); st["status"] != StatusNeverStarted {
		t.Errorf("a refused write left a key: %v", st)
	}
	folder := filepath.Join(h.dir, "fake", fakeAccount)
	for _, gone := range []string{"bridge.db", "device-keys"} {
		if _, err := os.Stat(filepath.Join(folder, gone)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s is still there after the sign-out: %v", gone, err)
		}
	}
	checkModes(t, h.dir)
}

// Signing out with keep_history removes the sign-in and keeps the history,
// which still reads, and still reads after a restart.
func TestLogoutCanKeepHistory(t *testing.T) {
	h := keptHarness(t)
	var marked bool
	for _, ev := range sentEvents(t, h) {
		if ev.Event == "account.state" && ev.Account == accountKey && string(ev.Data) == `{"code":"","history":true,"state":"signed_out"}` {
			marked = true
		}
	}
	if !marked {
		t.Error("no account.state event says the history was kept")
	}
	checkKeptReads(t, h)

	h.svc.Close()
	again := start(t, h.dir, newFake())
	defer again.svc.Close()
	checkKeptReads(t, again)
	if again.fake.called("open kept") != 1 || again.fake.called("open") != 1 {
		t.Errorf("a folder with kept history must open with no bridge: %v", again.fake.calls)
	}
}

// A stop after the history was marked kept and before the sign-in was
// removed is finished at the next start, before anything opens.
func TestStartFinishesAnInterruptedSignOut(t *testing.T) {
	dir, fake := signedIn(t)
	folder := filepath.Join(dir, "fake", fakeAccount)
	must(t, os.WriteFile(filepath.Join(folder, keptFile), []byte(fakeAccount+"\n"), 0o600))
	h := start(t, dir, fake)
	defer h.svc.Close()
	if _, err := os.Stat(filepath.Join(folder, "bridge.db")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the sign-in is still there: %v", err)
	}
	if fake.called("open kept") != 1 || fake.called("open") != 1 {
		t.Errorf("the folder opened with a bridge: %v", fake.calls)
	}
	if rows := accountRows(t, h); len(rows) != 1 || rows[0]["history"] != true {
		t.Errorf("accounts: %v", rows)
	}
}

// history.delete removes kept history and nothing else.
func TestHistoryDelete(t *testing.T) {
	h, _ := readsHarness(t)
	for _, c := range []struct {
		params map[string]any
		code   string
	}{
		{map[string]any{"network": "fake", "account": fakeAccount}, protocol.CodeBadRequest}, // signed in
		{map[string]any{"network": "fake", "account": accountKey}, protocol.CodeBadRequest},  // signed in, by ID
		{map[string]any{"network": "fake", "account": "15555550199"}, protocol.CodeBadRequest},
		{map[string]any{"network": "fake", "account": "../" + fakeAccount}, protocol.CodeBadRequest},
		{map[string]any{"network": "telegraph", "account": fakeAccount}, protocol.CodeUnknownNetwork},
	} {
		if _, code := h.call("history.delete", c.params); code != c.code {
			t.Errorf("history.delete %v: got %q, want %s", c.params, code, c.code)
		}
	}
	if _, err := os.Stat(filepath.Join(h.dir, "fake", fakeAccount, "bridge.db")); err != nil {
		t.Fatalf("a refused history.delete touched the account: %v", err)
	}

	for _, name := range []string{fakeAccount, accountKey} {
		h := keptHarness(t)
		h.ok("history.delete", map[string]any{"network": "fake", "account": name})
		if _, err := os.Stat(filepath.Join(h.dir, "fake", fakeAccount)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the folder is still there: %v", err)
		}
		if rows := accountRows(t, h); len(rows) != 0 {
			t.Errorf("accounts after history.delete: %v", rows)
		}
		evs := sentEvents(t, h)
		if last := evs[len(evs)-1]; last.Event != "history.deleted" || last.Network != "fake" || last.Account != accountKey {
			t.Errorf("the last event: %+v", last)
		}
		if _, code := h.call("chats.list", map[string]any{"account": accountKey}); code != protocol.CodeUnknownAccount {
			t.Errorf("chats.list after history.delete: %q", code)
		}
		if _, code := h.call("history.delete", map[string]any{"network": "fake", "account": name}); code != protocol.CodeBadRequest {
			t.Errorf("a second history.delete: %q", code)
		}
		// The write keys stay, as they do after any sign-out.
		if st := h.ok("send.status", map[string]any{"account": accountKey, "key": "K"}); st["status"] != StatusDone {
			t.Errorf("send.status after history.delete: %v", st)
		}
	}
}

// signInAs runs a whole sign-in for account. before runs on the new
// sign-in's store while the sign-in waits, as history that reached it then.
func signInAs(t *testing.T, h *harness, account string, before func(*store.Store)) {
	t.Helper()
	login := h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})["login"].(string)
	sl, err := h.svc.loginSlot(login)
	must(t, err)
	if before != nil {
		before(sl.st)
	}
	h.fake.steps <- &Step{Type: StepComplete, Account: account}
	deadline := time.Now().Add(5 * time.Second)
	for {
		h.svc.mu.Lock()
		n := len(h.svc.logins)
		h.svc.mu.Unlock()
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the sign-in did not complete")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func pageTexts(t *testing.T, h *harness, chat string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, item := range h.ok("messages.page", map[string]any{"chat": chat})["messages"].([]any) {
		m := item.(map[string]any)
		out[m["id"].(string)], _ = m["text"].(string)
	}
	return out
}

// keptFolders lists the folders under the fake Network that hold kept history.
func keptFolders(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	entries, err := os.ReadDir(filepath.Join(dir, "fake"))
	must(t, err)
	for _, e := range entries {
		if isKept(filepath.Join(dir, "fake", e.Name())) {
			out = append(out, e.Name())
		}
	}
	return out
}

// Signing in again to the account whose history was kept joins the two: the
// account reads its old Chats and messages beside what the new sign-in
// brought, which wins where both hold a message. The kept folder goes, and
// a write key from before the sign-out still never sends twice.
func TestSignInAgainJoinsKeptHistory(t *testing.T) {
	h := keptHarness(t)
	signInAs(t, h, fakeAccount, func(st *store.Store) {
		must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
		_, err := st.InsertMessages([]store.Message{
			{Chat: fakeOtherChat, ID: "m1", Sender: fakeOther, TS: 1000, Kind: "text", Text: "fixture one, as the new sign-in has it"},
			{Chat: fakeOtherChat, ID: "m4", Sender: fakeOther, TS: 4000, Kind: "text", Text: "fixture four"},
		}, false)
		must(t, err)
	})
	check := func(h *harness) {
		t.Helper()
		rows := accountRows(t, h)
		if len(rows) != 1 || rows[0]["id"] != accountKey || rows[0]["history"] != nil {
			t.Fatalf("accounts: %v", rows)
		}
		want := map[string]string{"m1": "fixture one, as the new sign-in has it", "m2": "", "m3": "", "m4": "fixture four"}
		if got := pageTexts(t, h, otherChatID); len(got) != len(want) || got["m1"] != want["m1"] || got["m4"] != want["m4"] {
			t.Errorf("messages after the join: %v", got)
		}
		row := listed(t, h, otherChatID)
		if row["name"] != "Fixture Person" || row["member_count"] != float64(2) || row["last_ts"] != float64(4000) {
			t.Errorf("the joined Chat: %v", row)
		}
		if k := keptFolders(t, h.dir); len(k) != 0 {
			t.Errorf("folders still marked kept: %v", k)
		}
		sl := h.svc.slotFor("fake", fakeAccount)
		if _, err := os.Stat(filepath.Join(sl.dir, "files", "m2")); err != nil {
			t.Errorf("a file fetched before the sign-out was lost: %v", err)
		}
		checkModes(t, h.dir)
	}
	check(h)
	sends := h.fake.called("send")
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "K", "text": "fixture"}); st["status"] != StatusDone {
		t.Errorf("a key from before the sign-out: %v", st)
	}
	if h.fake.called("send") != sends {
		t.Error("a key from before the sign-out sent again")
	}
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "K6", "text": "fixture"}); st["status"] != StatusDone || h.fake.called("send") != sends+1 {
		t.Errorf("a new key after the join: %v", st)
	}

	h.svc.Close()
	again := start(t, h.dir, newFake())
	defer again.svc.Close()
	check(again)
}

// A sign-in to another account never reads the kept history: both are
// listed, each with its own Chats.
func TestSignInToAnotherAccountKeepsHistoriesApart(t *testing.T) {
	const second = "15555550111"
	h := keptHarness(t)
	signInAs(t, h, second, nil)
	rows := accountRows(t, h)
	if len(rows) != 2 {
		t.Fatalf("accounts: %v", rows)
	}
	for _, row := range rows {
		kept := row["id"] == accountKey
		if (row["history"] == true) != kept {
			t.Errorf("account row: %v", row)
		}
	}
	if chats := h.ok("chats.list", map[string]any{"account": "fake:" + second})["chats"].([]any); len(chats) != 0 {
		t.Errorf("the second account reads the first one's Chats: %v", chats)
	}
	if len(pageTexts(t, h, otherChatID)) != 3 {
		t.Error("the kept history changed")
	}
	if k := keptFolders(t, h.dir); len(k) != 1 || k[0] != fakeAccount {
		t.Errorf("kept folders: %v", k)
	}
}

// A stop after a sign-in to the same account was marked complete and before
// the join leaves both folders. The next start joins them.
func TestStartJoinsKeptHistoryToAFinishedSignIn(t *testing.T) {
	h := keptHarness(t)
	h.svc.Close()
	pending := markedPending(t, h.dir, "fixture")
	st, err := store.Open(filepath.Join(pending, "messages.db"))
	must(t, err)
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	_, err = st.InsertMessages([]store.Message{{Chat: fakeOtherChat, ID: "m4", Sender: fakeOther, TS: 4000, Kind: "text", Text: "fixture four"}}, false)
	must(t, err)
	must(t, st.Close())

	again := start(t, h.dir, newFake())
	defer again.svc.Close()
	rows := accountRows(t, again)
	if len(rows) != 1 || rows[0]["history"] != nil || rows[0]["state"] != StateConnected {
		t.Fatalf("accounts: %v", rows)
	}
	if got := pageTexts(t, again, otherChatID); len(got) != 4 {
		t.Errorf("messages after the join at start: %v", got)
	}
	if k := keptFolders(t, again.dir); len(k) != 0 {
		t.Errorf("folders still marked kept: %v", k)
	}
	if _, err := os.Stat(filepath.Join(again.dir, "fake", fakeAccount, "files", "m2")); err != nil {
		t.Errorf("a file fetched before the sign-out was lost: %v", err)
	}
}
