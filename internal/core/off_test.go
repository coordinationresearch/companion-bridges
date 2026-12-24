package core

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

const (
	untoldMark = fakeAccount + "\nuntold\n"
	toldMark   = fakeAccount + "\n"
	// peerWrote is the mark Companion wrote in account folders before it
	// named the Networks that are off to the program.
	peerWrote = fakeAccount + "\npeer: network not told\n"
)

// startOff is start with the Networks named off, as serve --off names them.
func startOff(t *testing.T, dir string, fake *fakeNet, off ...string) *harness {
	t.Helper()
	h := newOff(t, dir, fake, off...)
	must(t, h.svc.Start(context.Background()))
	return h
}

// newOff is startOff before its Start.
func newOff(t *testing.T, dir string, fake *fakeNet, off ...string) *harness {
	t.Helper()
	out := &bytes.Buffer{}
	svc, err := New(dir, Build{}, protocol.NewWriter(out), nil, fake)
	must(t, err)
	svc.SetOff(0, off)
	t.Cleanup(svc.Close)
	return &harness{t: t, dir: dir, fake: fake, svc: svc, out: out}
}

// accountDir is the fixture account's folder.
func accountDir(dir string) string { return filepath.Join(dir, "fake", fakeAccount) }

// withKeys gives the fixture account's folder three messages and a key file
// beside bridge.db.
func withKeys(t *testing.T) (string, *fakeNet) {
	t.Helper()
	dir, fake := signedIn(t)
	seedThree(t, accountDir(dir))
	must(t, os.WriteFile(filepath.Join(accountDir(dir), "device-keys"), []byte("fixture"), 0o600))
	return dir, fake
}

func putMark(t *testing.T, dir, text string) {
	t.Helper()
	must(t, os.WriteFile(filepath.Join(accountDir(dir), keptFile), []byte(text), 0o600))
}

func markText(t *testing.T, dir string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(accountDir(dir), keptFile))
	if errors.Is(err, fs.ErrNotExist) {
		return "no mark"
	}
	must(t, err)
	return string(b)
}

func has(dir, name string) bool {
	_, err := os.Stat(filepath.Join(accountDir(dir), name))
	return err == nil
}

// wait polls until ok holds.
func wait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen", what)
		}
	}
}

// states is the data of every account.state event of the fixture account.
func states(t *testing.T, h *harness) []string {
	t.Helper()
	var out []string
	for _, item := range h.ok("events.since", map[string]any{"seq": 0, "limit": 5000})["events"].([]any) {
		ev := item.(map[string]any)
		if ev["event"] == "account.state" && ev["account"] == accountKey {
			out = append(out, fmtJSON(ev["data"]))
		}
	}
	return out
}

const (
	untoldState = `{"code":"","history":true,"state":"signed_out","untold":true}`
	toldState   = `{"code":"","history":true,"state":"signed_out"}`
)

// checkKept checks that the fixture account is listed once, signed out with
// its history readable, and says whether its Network was told.
func checkKept(t *testing.T, h *harness, untold bool) {
	t.Helper()
	rows := accountRows(t, h)
	if len(rows) != 1 || rows[0]["id"] != accountKey || rows[0]["state"] != StateSignedOut || rows[0]["history"] != true {
		t.Fatalf("accounts: %v", rows)
	}
	if got := rows[0]["untold"] == true; got != untold {
		t.Errorf("the row's untold is %v, want %v", got, untold)
	}
	if got := pageTexts(t, h, otherChatID); len(got) != 3 {
		t.Errorf("messages: %v", got)
	}
}

func checkSignedIn(t *testing.T, h *harness) {
	t.Helper()
	rows := accountRows(t, h)
	if len(rows) != 1 || rows[0]["state"] != StateConnected || rows[0]["history"] != nil || rows[0]["untold"] != nil {
		t.Fatalf("accounts: %v", rows)
	}
	for _, name := range []string{"bridge.db", "device-keys"} {
		if !has(h.dir, name) {
			t.Errorf("%s is gone", name)
		}
	}
}

// ---------- at start ----------

// An account whose Network is off at start never connects. Its keys go, its
// history reads, and the record that the Network was not told outlives the
// notice.
func TestServeOffNeverOpensTheSession(t *testing.T) {
	dir, fake := withKeys(t)
	h := startOff(t, dir, fake, "fake")
	if fake.called("open kept") != 1 || fake.called("open") != 1 || fake.called("logout") != 0 {
		t.Errorf("calls: %v", fake.calls)
	}
	checkKept(t, h, true)
	if has(dir, "bridge.db") || has(dir, "device-keys") || has(dir, markTemp) {
		t.Errorf("the folder holds %v", folderNames(t, accountDir(dir)))
	}
	if got := markText(t, dir); got != untoldMark {
		t.Errorf("the mark is %q", got)
	}
	if got := states(t, h); !slices.Equal(got, []string{untoldState}) {
		t.Errorf("account.state events: %v", got)
	}
	checkModes(t, dir)
	h.svc.Close()

	// Back on, nothing signs in, and nothing is told a second time.
	again := startOff(t, dir, newFake())
	checkKept(t, again, true)
	if again.fake.called("open kept") != 1 || again.fake.called("open") != 1 {
		t.Errorf("calls once the Network is back on: %v", again.fake.calls)
	}
	if got := states(t, again); len(got) != 1 {
		t.Errorf("account.state events after a restart: %v", got)
	}
}

// A finished sign-in still in its pending folder, which could not be
// renamed, is kept under the account its marker names.
func TestServeOffKeepsAnAccountInItsPendingFolder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	pending := markedPending(t, dir, "abc")
	seedThree(t, pending)
	rename := renameDir
	renameDir = func(from, to string) error { return errors.New("fixture") }
	defer func() { renameDir = rename }()
	fake := newFake()
	h := startOff(t, dir, fake, "fake")
	checkKept(t, h, true)
	if fake.called("open kept") != 1 || fake.called("open") != 1 {
		t.Errorf("calls: %v", fake.calls)
	}
	if b, err := os.ReadFile(filepath.Join(pending, keptFile)); err != nil || string(b) != untoldMark {
		t.Errorf("the mark is %q, %v", b, err)
	}
}

// With no mark on the drive the keys stay, and the account still does not
// connect. The next start tries again.
func TestOffMarkWriteFailsClosed(t *testing.T) {
	dir, fake := withKeys(t)
	block := filepath.Join(accountDir(dir), markTemp)
	must(t, os.Mkdir(block, 0o700))
	h := startOff(t, dir, fake, "fake")
	checkKept(t, h, true)
	if fake.called("open kept") != 1 || fake.called("open") != 1 {
		t.Errorf("calls: %v", fake.calls)
	}
	if markText(t, dir) != "no mark" || !has(dir, "bridge.db") || !has(dir, "device-keys") {
		t.Errorf("the folder holds %v", folderNames(t, accountDir(dir)))
	}
	h.svc.Close()

	must(t, os.RemoveAll(block))
	again := startOff(t, dir, newFake(), "fake")
	checkKept(t, again, true)
	if markText(t, dir) != untoldMark || has(dir, "bridge.db") || has(dir, "device-keys") {
		t.Errorf("after the next start: mark %q, %v", markText(t, dir), folderNames(t, accountDir(dir)))
	}
}

// history.delete takes an account kept with no mark on the drive, its keys
// included.
func TestHistoryDeleteOfAnUnmarkedOffAccount(t *testing.T) {
	dir, fake := withKeys(t)
	must(t, os.Mkdir(filepath.Join(accountDir(dir), markTemp), 0o700))
	h := startOff(t, dir, fake, "fake")
	h.ok("history.delete", map[string]any{"network": "fake", "account": fakeAccount})
	if has(dir, "") || len(accountRows(t, h)) != 0 {
		t.Errorf("the account is still there: %v", accountRows(t, h))
	}
}

// The program's own mark finishes a removal that a stop cut short, though
// the Network is on.
func TestCommittedMarkFinishesRemovalWhenTheNetworkIsOn(t *testing.T) {
	for text, untold := range map[string]bool{untoldMark: true, toldMark: false, "": false, "something else\nentirely\n": false} {
		dir, fake := withKeys(t)
		putMark(t, dir, text)
		must(t, os.Remove(filepath.Join(accountDir(dir), "bridge.db")))
		h := startOff(t, dir, fake)
		checkKept(t, h, untold)
		if has(dir, "device-keys") || markText(t, dir) != text {
			t.Errorf("mark %q: now %q, %v", text, markText(t, dir), folderNames(t, accountDir(dir)))
		}
		if len(states(t, h)) != 0 {
			t.Errorf("mark %q: an account signed out earlier was told again", text)
		}
	}
}

// A removal of the keys that stopped part way for a Network that was off is
// finished once the Network is back on, and never signs in again.
func TestOffRemovalStoppedPartWayStaysKeptAfterLift(t *testing.T) {
	dir, fake := withKeys(t)
	removed := 0
	removeKey = func(path string) error {
		if removed++; removed > 1 {
			return errors.New("fixture")
		}
		return os.RemoveAll(path)
	}
	defer func() { removeKey = os.RemoveAll }()
	h := startOff(t, dir, fake, "fake")
	if fake.called("open") != 0 {
		t.Errorf("calls: %v", fake.calls)
	}
	if has(dir, "bridge.db") || !has(dir, "device-keys") || markText(t, dir) != untoldMark {
		t.Fatalf("mark %q, %v", markText(t, dir), folderNames(t, accountDir(dir)))
	}
	h.svc.Close()

	removeKey = os.RemoveAll
	again := startOff(t, dir, newFake())
	checkKept(t, again, true)
	if has(dir, "device-keys") || again.fake.called("open") != 1 {
		t.Errorf("%v, calls %v", folderNames(t, accountDir(dir)), again.fake.calls)
	}
}

// ---------- marks Companion wrote ----------

// Companion's mark on a Network that is still off is acted on and becomes
// the program's.
func TestLegacyPeerMarkOnANetworkThatIsOff(t *testing.T) {
	dir, fake := withKeys(t)
	putMark(t, dir, peerWrote)
	h := startOff(t, dir, fake, "fake")
	checkKept(t, h, true)
	if fake.called("open") != 1 || has(dir, "bridge.db") || has(dir, "device-keys") || markText(t, dir) != untoldMark {
		t.Errorf("mark %q, %v, calls %v", markText(t, dir), folderNames(t, accountDir(dir)), fake.calls)
	}
}

// Companion's mark that no program acted on goes once the Network is back
// on, and the account connects.
func TestLegacyPeerMarkIsTakenBackWithTheSignIn(t *testing.T) {
	dir, fake := withKeys(t)
	putMark(t, dir, peerWrote)
	h := startOff(t, dir, fake)
	checkSignedIn(t, h)
	if fake.called("open kept") != 0 || markText(t, dir) != "no mark" {
		t.Errorf("mark %q, calls %v", markText(t, dir), fake.calls)
	}
}

// One that cannot be removed never signs out an account whose Network is on.
func TestLegacyPeerMarkThatCannotBeRemovedKeepsTheSignIn(t *testing.T) {
	removeMark = func(string) error { return errors.New("fixture") }
	defer func() { removeMark = os.Remove }()
	dir, _ := withKeys(t)
	putMark(t, dir, peerWrote)
	for range 2 {
		fake := newFake()
		h := startOff(t, dir, fake)
		checkSignedIn(t, h)
		if fake.called("open kept") != 0 || fake.called("open") != 1 {
			t.Errorf("calls: %v", fake.calls)
		}
		if _, code := h.call("history.delete", map[string]any{"network": "fake", "account": fakeAccount}); code != protocol.CodeBadRequest {
			t.Errorf("history.delete of the signed-in account: %q", code)
		}
		h.svc.Close()
	}
}

// A mark an older program acted on, in part, is finished and recorded.
func TestLegacyMarkWithoutSignInFinishes(t *testing.T) {
	dir, fake := withKeys(t)
	putMark(t, dir, peerWrote)
	must(t, os.Remove(filepath.Join(accountDir(dir), "bridge.db")))
	h := startOff(t, dir, fake)
	checkKept(t, h, true)
	if has(dir, "device-keys") || markText(t, dir) != untoldMark || fake.called("open") != 1 {
		t.Errorf("mark %q, %v, calls %v", markText(t, dir), folderNames(t, accountDir(dir)), fake.calls)
	}
}

// Finder's files beside a mark that was acted on are no sign-in.
func TestLegacyMarkActedOnStaysHistoryBesideFinderFiles(t *testing.T) {
	dir, fake := withKeys(t)
	putMark(t, dir, peerWrote)
	for _, name := range []string{"bridge.db", "device-keys"} {
		must(t, os.Remove(filepath.Join(accountDir(dir), name)))
	}
	for _, name := range []string{".localized", ".DS_Store"} {
		must(t, os.WriteFile(filepath.Join(accountDir(dir), name), nil, 0o600))
	}
	h := startOff(t, dir, fake)
	checkKept(t, h, true)
	if markText(t, dir) != untoldMark || fake.called("open") != 1 {
		t.Errorf("mark %q, calls %v", markText(t, dir), fake.calls)
	}
}

// A mark replaces an older one whole. One that could not be written is an
// error and leaves nothing half written.
func TestMarkIsWrittenWhole(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, keptFile)
	must(t, os.WriteFile(path, []byte(peerWrote), 0o600))
	must(t, writeMark(dir, fakeAccount, true))
	if b, _ := os.ReadFile(path); string(b) != untoldMark {
		t.Errorf("the mark is %q", b)
	}
	// A folder where the mark goes refuses the rename and the write alike.
	must(t, os.Remove(path))
	must(t, os.MkdirAll(filepath.Join(path, "in the way"), 0o700))
	if writeMark(dir, fakeAccount, true) == nil {
		t.Error("a mark that was not written reads as written")
	}
	if names := folderNames(t, dir); !slices.Equal(names, []string{keptFile}) {
		t.Errorf("the folder holds %v", names)
	}
}

// ---------- while the program runs ----------

func networksOff(h *harness, gen int, names ...string) {
	h.t.Helper()
	if out := h.ok("networks.off", map[string]any{"networks": append([]string{}, names...), "gen": gen}); len(out) != 0 {
		h.t.Errorf("networks.off answered %v", out)
	}
}

// Turning a Network off signs its account out. The record says whether the
// Network was told, and a restart reads the same.
func TestNetworksOffSignsOutMidRun(t *testing.T) {
	for name, c := range map[string]struct {
		set    func(*fakeNet)
		untold bool
	}{
		"told":                 {func(*fakeNet) {}, false},
		"the Network failed":   {func(f *fakeNet) { f.logoutErr = errors.New("fixture") }, true},
		"the sign-out panicks": {func(f *fakeNet) { f.logoutPanics = true }, true},
	} {
		t.Run(name, func(t *testing.T) {
			dir, fake := withKeys(t)
			c.set(fake)
			h := startOff(t, dir, fake)
			checkSignedIn(t, h)
			networksOff(h, 1, "fake", "telegraph")
			want, text := toldState, toldMark
			if c.untold {
				want, text = untoldState, untoldMark
			}
			wait(t, "the sign-out", func() bool { return slices.Contains(states(t, h), want) })
			checkKept(t, h, c.untold)
			if has(dir, "bridge.db") || has(dir, "device-keys") || markText(t, dir) != text {
				t.Errorf("mark %q, %v", markText(t, dir), folderNames(t, accountDir(dir)))
			}
			// The same list again, and a lift, sign nothing out or in.
			networksOff(h, 2, "fake")
			networksOff(h, 3)
			networksOff(h, 4, "fake")
			h.svc.Close()
			if n := fake.called("logout"); n != 1 {
				t.Errorf("the Network was told %d times", n)
			}
			again := startOff(t, dir, newFake())
			checkKept(t, again, c.untold)
		})
	}
}

// An ordinary logout never records untold, though the Network was not told.
func TestLogoutNeverRecordsUntold(t *testing.T) {
	dir, fake := withKeys(t)
	fake.logoutErr = errors.New("fixture")
	h := startOff(t, dir, fake)
	if out := h.ok("logout", map[string]any{"account": accountKey}); out["network_told"] != false {
		t.Errorf("logout: %v", out)
	}
	checkKept(t, h, false)
	if got := markText(t, dir); got != toldMark {
		t.Errorf("the mark is %q", got)
	}
}

// shortWaits makes a sign-out give up on its Network, and then on the close
// of the connection, after a moment. Called before the harness is made, it
// puts the limits back after the harness closes.
func shortWaits(t *testing.T) {
	t.Helper()
	if signOutWait != 30*time.Second || signOutCloseWait != 15*time.Second {
		t.Errorf("the limits are %v and %v, and the README says 30 and 15 seconds", signOutWait, signOutCloseWait)
	}
	wait, closing := signOutWait, signOutCloseWait
	signOutWait, signOutCloseWait = 50*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { signOutWait, signOutCloseWait = wait, closing })
}

// stallLogout makes the next Logout go on past the end of its context, until
// the test ends. entered gets a value when that Logout begins.
func stallLogout(t *testing.T, fake *fakeNet) (entered chan struct{}) {
	t.Helper()
	gate, entered := make(chan struct{}), make(chan struct{}, 1)
	fake.mu.Lock()
	fake.logoutGate, fake.logoutEntered = gate, entered
	fake.mu.Unlock()
	t.Cleanup(func() { close(gate) })
	return entered
}

// Finding 01133b32: a connector stuck in its sign-out, which ignores the end
// of its context, does not keep the account open. At the limit the account is
// signed out here as untold and its turn is free. A connection that then does
// not close either is left closing.
func TestFinding01133b32StalledSignOutEndsAtTheLimit(t *testing.T) {
	for name, closes := range map[string]bool{"the connection closes": true, "the connection does not close": false} {
		t.Run(name, func(t *testing.T) {
			shortWaits(t)
			dir, fake := withKeys(t)
			if !closes {
				must(t, os.WriteFile(filepath.Join(accountDir(dir), "hangs"), nil, 0o600))
				fake.closeGate = make(chan struct{})
				defer close(fake.closeGate)
			}
			h := startOff(t, dir, fake)
			stallLogout(t, fake)
			old := h.svc.slotFor("fake", fakeAccount)
			networksOff(h, 1, "fake")
			wait(t, "the sign-out", func() bool { return slices.Contains(states(t, h), untoldState) })
			checkKept(t, h, true)
			if has(dir, "bridge.db") || has(dir, "device-keys") || markText(t, dir) != untoldMark {
				t.Errorf("mark %q, %v", markText(t, dir), folderNames(t, accountDir(dir)))
			}
			// The connector's late word on the account changes nothing.
			before := len(states(t, h))
			old.State(StateSignedOut, "")
			old.State(StateConnected, "")
			if got := states(t, h); len(got) != before {
				t.Errorf("account.state events: %v", got)
			}
			// What needs the account's turn goes on.
			h.ok("history.delete", map[string]any{"network": "fake", "account": fakeAccount})
		})
	}
}

// A logout holds the same turn, so it gives up at the same limit. Else a
// logout that never ends would hold up the sign-out of a Network that is off.
func TestFinding01133b32StalledLogoutEndsAtTheLimit(t *testing.T) {
	shortWaits(t)
	dir, fake := withKeys(t)
	h := startOff(t, dir, fake)
	stallLogout(t, fake)
	if out := h.ok("logout", map[string]any{"account": accountKey}); out["network_told"] != false {
		t.Errorf("logout: %v", out)
	}
	checkKept(t, h, false)
	if has(dir, "bridge.db") || markText(t, dir) != toldMark {
		t.Errorf("mark %q, %v", markText(t, dir), folderNames(t, accountDir(dir)))
	}
}

// networkRequests is every request that would reach the account's Network.
func networkRequests() map[string]map[string]any {
	return map[string]map[string]any{
		"send":           {"chat": ownChatID, "key": "k-send", "text": "an invented line"},
		"react":          {"chat": ownChatID, "key": "k-react", "message": "m1", "emoji": "👍"},
		"unreact":        {"chat": ownChatID, "key": "k-unreact", "message": "m1"},
		"edit":           {"chat": ownChatID, "key": "k-edit", "message": "m1", "text": "another invented line"},
		"delete":         {"chat": ownChatID, "key": "k-delete", "message": "m1"},
		"markRead":       {"chat": ownChatID, "key": "k-read"},
		"chats.leave":    {"chat": ownChatID, "key": "k-leave"},
		"chats.mute":     {"chat": ownChatID, "key": "k-mute", "until": -1},
		"chats.tag":      {"chat": ownChatID, "key": "k-tag", "tag": store.TagPinned},
		"chats.create":   {"account": accountKey, "key": "k-create", "members": []string{"+15555550123"}},
		"contacts.check": {"account": accountKey, "phones": []string{"+15555550123"}},
		"network.read":   {"account": accountKey, "path": "/invented"},
		"messages.page":  {"chat": ownChatID, "older": true},
	}
}

// Finding bf6d9cd1: once networks.off has answered, nothing asked reaches the
// Network, though the account's sign-out still waits for its turn. A refused
// write leaves no key.
func TestFindingBf6d9cd1NothingReachesANetworkThatWentOff(t *testing.T) {
	dir, fake := withKeys(t)
	h := startOff(t, dir, fake)
	release := h.svc.takeTurn("fake", fakeAccount)
	networksOff(h, 1, "fake")
	before := len(fake.calls)
	for method, params := range networkRequests() {
		if _, code := h.call(method, params); code != protocol.CodeNotSignedIn {
			t.Errorf("%s: %q", method, code)
		}
		if key, ok := params["key"]; ok {
			if out := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); out["status"] != StatusNeverStarted {
				t.Errorf("%s left its key: %v", method, out)
			}
		}
	}
	if len(fake.calls) != before {
		t.Errorf("the Network got %v", fake.calls[before:])
	}
	// What is stored still reads.
	if got := pageTexts(t, h, otherChatID); len(got) != 3 {
		t.Errorf("messages: %v", got)
	}
	// Back on before the sign-out began, the account keeps its sign-in.
	networksOff(h, 2)
	release()
	h.svc.bg.Wait()
	if out := h.ok("send", networkRequests()["send"]); out["status"] != StatusDone {
		t.Errorf("a send once the Network is back on: %v", out)
	}
}

// A sign-out that has begun goes on though the Network comes back on, so a
// write is refused until it ends, too.
func TestFindingBf6d9cd1NoWriteDuringASignOutThatBegan(t *testing.T) {
	dir, fake := withKeys(t)
	gate, entered := make(chan struct{}), make(chan struct{}, 1)
	fake.logoutGate, fake.logoutEntered = gate, entered
	h := startOff(t, dir, fake)
	networksOff(h, 1, "fake")
	<-entered
	networksOff(h, 2)
	if _, code := h.call("send", networkRequests()["send"]); code != protocol.CodeNotSignedIn {
		t.Errorf("send: %q", code)
	}
	close(gate)
	h.svc.bg.Wait()
	checkKept(t, h, false)
	if fake.called("send") != 0 {
		t.Errorf("calls: %v", fake.calls)
	}
}

// A write that was past its gate as the Network went off is refused before
// its key is used.
func TestFindingBf6d9cd1NetworkGoesOffDuringAWritesCheck(t *testing.T) {
	dir, fake := withKeys(t)
	h := startOff(t, dir, fake)
	release := h.svc.takeTurn("fake", fakeAccount)
	defer release()
	_, err := h.svc.write("send", ownChatID, "k", func(*slot, string) error {
		h.svc.SetOff(1, []string{"fake"})
		return nil
	}, func(*slot, string) (any, error) {
		t.Error("the write reached the Network")
		return nil, nil
	})
	if code := protocol.CodeOf(err); code != protocol.CodeNotSignedIn {
		t.Errorf("the write: %q", code)
	}
	if out := h.ok("send.status", map[string]any{"account": accountKey, "key": "k"}); out["status"] != StatusNeverStarted {
		t.Errorf("the write left its key: %v", out)
	}
}

// A file fetched before still answers while the sign-out waits, and one that
// was not is not fetched.
func TestFindingBf6d9cd1FileOnANetworkThatWentOff(t *testing.T) {
	dir, fake := withKeys(t)
	h := startOff(t, dir, fake)
	sl := h.svc.slotFor("fake", fakeAccount)
	must(t, sl.st.EnsureChat(fakeOwnChat, "", ""))
	for _, id := range []string{"f1", "f2"} {
		m := store.Message{Chat: fakeOwnChat, ID: id, Sender: fakeAccount, TS: 1, Kind: "image", File: &store.File{URI: "fixture:" + id}}
		_, err := sl.st.InsertMessages([]store.Message{m}, false)
		must(t, err)
	}
	must(t, store.EnsureDir(filepath.Join(sl.dir, "files")))
	must(t, os.WriteFile(filepath.Join(sl.dir, "files", "f1"), []byte("fixture"), 0o600))
	defer h.svc.takeTurn("fake", fakeAccount)()
	networksOff(h, 1, "fake")
	h.ok("file.get", map[string]any{"chat": ownChatID, "id": "f1"})
	if _, code := h.call("file.get", map[string]any{"chat": ownChatID, "id": "f2"}); code != protocol.CodeNotSignedIn {
		t.Errorf("a file that was not fetched: %q", code)
	}
}

// Requests run side by side, so an older list can arrive last. It changes
// nothing. A request that names no list or no gen is refused, since an empty
// list turns every Network back on.
func TestNetworksOffOlderGenIgnored(t *testing.T) {
	dir, fake := withKeys(t)
	h := startOff(t, dir, fake)
	networksOff(h, 5)
	networksOff(h, 4, "fake")
	if h.svc.isOff("fake") {
		t.Error("an older list turned the Network off")
	}
	networksOff(h, 6, "fake")
	networksOff(h, 5)
	for _, params := range []any{nil, map[string]any{"gen": 7}, map[string]any{"networks": []string{}}, map[string]any{"networks": []string{}, "gen": -1}, map[string]any{"networks": "fake", "gen": 7}} {
		if _, code := h.call("networks.off", params); code != protocol.CodeBadRequest {
			t.Errorf("networks.off %v: %q", params, code)
		}
	}
	if !h.svc.isOff("fake") {
		t.Error("the Network is back on")
	}
	if turned := h.svc.SetOff(7, []string{"fake", "telegraph", "fake"}); len(turned) != 0 {
		t.Errorf("a list that changes nothing turned off %v", turned)
	}
}

// A folder still opening when its Network goes off is signed out once open.
func TestNetworksOffCatchesAFolderStillOpening(t *testing.T) {
	dir, fake := withKeys(t)
	fake.openGate = make(chan struct{})
	h := newOff(t, dir, fake)
	started := make(chan error, 1)
	go func() { started <- h.svc.Start(context.Background()) }()
	wait(t, "the open", func() bool { return fake.called("open") == 1 })
	networksOff(h, 1, "fake")
	close(fake.openGate)
	must(t, <-started)
	wait(t, "the sign-out", func() bool { return slices.Contains(states(t, h), toldState) })
	checkKept(t, h, false)
	if fake.called("logout") != 1 {
		t.Errorf("calls: %v", fake.calls)
	}
}

// A Network that comes back on before a queued sign-out has its turn keeps
// its account.
func TestNetworksOffLiftedBeforeTheSignOut(t *testing.T) {
	dir, fake := withKeys(t)
	h := startOff(t, dir, fake)
	release := h.svc.takeTurn("fake", fakeAccount)
	networksOff(h, 1, "fake")
	networksOff(h, 2)
	release()
	h.svc.bg.Wait()
	checkSignedIn(t, h)
	if fake.called("logout") != 0 {
		t.Errorf("calls: %v", fake.calls)
	}
}

// ---------- sign-ins ----------

func TestLoginStartRefusedOnOffNetwork(t *testing.T) {
	fake := newFake()
	h := startOff(t, filepath.Join(t.TempDir(), "data"), fake, "fake")
	if _, code := h.call("login.start", map[string]any{"network": "fake", "flow": "qr"}); code != protocol.CodeUnknownNetwork {
		t.Errorf("login.start: %q", code)
	}
	if len(fake.calls) != 0 || len(hiddenFolders(t, h.dir)) != 0 {
		t.Errorf("calls %v, folders %v", fake.calls, hiddenFolders(t, h.dir))
	}
	networksOff(h, 1)
	h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})
}

// A sign-in whose folder is still opening when its Network goes off is
// refused, and leaves no folder and no running sign-in.
func TestLoginStartStillOpeningWhenTheNetworkGoesOff(t *testing.T) {
	fake := newFake()
	fake.openGate = make(chan struct{})
	h := startOff(t, filepath.Join(t.TempDir(), "data"), fake)
	answered := make(chan string, 1)
	go func() {
		_, code := h.call("login.start", map[string]any{"network": "fake", "flow": "qr"})
		answered <- code
	}()
	wait(t, "the open", func() bool { return fake.called("open") == 1 })
	networksOff(h, 1, "fake")
	close(fake.openGate)
	if code := <-answered; code != protocol.CodeUnknownNetwork {
		t.Errorf("login.start: %q", code)
	}
	if len(hiddenFolders(t, h.dir)) != 0 {
		t.Errorf("folders %v", hiddenFolders(t, h.dir))
	}
	networksOff(h, 2)
	h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})
}

// A sign-in that is waiting ends, with an event that says why.
func TestNetworksOffCancelsARunningSignIn(t *testing.T) {
	fake := newFake()
	h := startOff(t, filepath.Join(t.TempDir(), "data"), fake)
	login := h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})["login"].(string)
	networksOff(h, 1, "fake")
	h.svc.bg.Wait()
	if fake.called("cancel") != 1 || len(hiddenFolders(t, h.dir)) != 0 {
		t.Errorf("calls %v, folders %v", fake.calls, hiddenFolders(t, h.dir))
	}
	evs := fmtJSON(h.ok("events.since", map[string]any{"seq": 0})["events"])
	if !strings.Contains(evs, `"code":"unknown_network"`) || !strings.Contains(evs, login) {
		t.Errorf("events: %s", evs)
	}
	if _, code := h.call("login.submit", map[string]any{"login": login}); code != protocol.CodeUnknownLogin {
		t.Errorf("login.submit of the ended sign-in: %q", code)
	}
}

// A submit the Network has not answered yet keeps its sign-in until it does.
// Then the sign-in ends, and a second submit meanwhile is refused.
func TestLoginSubmitOnANetworkThatWentOff(t *testing.T) {
	fake := newFake()
	h := startOff(t, filepath.Join(t.TempDir(), "data"), fake)
	login := h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})["login"].(string)
	sl, err := h.svc.useLogin(login)
	must(t, err)
	networksOff(h, 1, "fake")
	if _, code := h.call("login.submit", map[string]any{"login": login}); code != protocol.CodeUnknownNetwork {
		t.Errorf("a second submit: %q", code)
	}
	if fake.called("cancel") != 0 {
		t.Error("the sign-in was closed under its submit")
	}
	if code := protocol.CodeOf(h.svc.doneLogin(sl)); code != protocol.CodeUnknownNetwork {
		t.Errorf("the first submit: %q", code)
	}
	h.svc.bg.Wait() // the wait for a scan, which SetOff cut short, ends beside it
	if _, err := h.svc.useLogin(login); protocol.CodeOf(err) != protocol.CodeUnknownLogin || len(hiddenFolders(t, h.dir)) != 0 {
		t.Errorf("the sign-in is still there: %v, %v", err, hiddenFolders(t, h.dir))
	}
}

// A sign-in the Network completes as it goes off is settled first, with the
// account's history, and then signed out.
func TestSignInCompletingOnOffNetworkSignsOut(t *testing.T) {
	dir, fake := withKeys(t)
	fake.logoutErr = errors.New("fixture")
	fake.closeGate = make(chan struct{})
	h := startOff(t, dir, fake)
	must(t, os.WriteFile(filepath.Join(accountDir(dir), "hangs"), nil, 0o600))
	h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})
	fake.steps <- &Step{Type: StepComplete, Account: fakeAccount}
	// The completing sign-in closes the account's old folder first, and is
	// held there as the notice comes.
	wait(t, "the close of the old folder", func() bool { return h.svc.slotFor("fake", fakeAccount) == nil })
	networksOff(h, 1, "fake")
	if fake.called("cancel") != 0 {
		t.Error("the completing sign-in was cancelled")
	}
	close(fake.closeGate)
	wait(t, "the sign-out", func() bool { return slices.Contains(states(t, h), untoldState) })
	checkKept(t, h, true)
	if fake.called("logout") != 1 || has(dir, "bridge.db") {
		t.Errorf("calls %v, %v", fake.calls, folderNames(t, filepath.Join(dir, "fake")))
	}
	h.svc.Close()
	again := startOff(t, dir, newFake())
	checkKept(t, again, true)
	if len(hiddenFolders(t, dir)) != 0 || markText(t, dir) != untoldMark {
		t.Errorf("mark %q, folders %v", markText(t, dir), hiddenFolders(t, dir))
	}
}

// checkSignInRefused checks that a sign-in the Network completed after it
// went off was signed out there once, left nothing here, and ended with an
// event that says why.
func checkSignInRefused(t *testing.T, h *harness, login string) {
	t.Helper()
	wait(t, "the end of the sign-in", func() bool {
		evs := fmtJSON(h.ok("events.since", map[string]any{"seq": 0})["events"])
		return strings.Contains(evs, `"code":"unknown_network"`) && strings.Contains(evs, login)
	})
	if n := h.fake.called("logout"); n != 1 {
		t.Errorf("the new device was signed out %d times", n)
	}
	if folders := hiddenFolders(t, h.dir); len(folders) != 0 {
		t.Errorf("folders %v", folders)
	}
	if _, code := h.call("login.submit", map[string]any{"login": login}); code != protocol.CodeUnknownLogin {
		t.Errorf("the sign-in is still listed: %q", code)
	}
}

// Finding 46eff2f2: a QR sign-in the Network has completed waits for the
// account's turn as its Network goes off. Its device is signed out at the
// Network, and nothing of it stays.
func TestFinding46eff2f2AuthorizedSignInIsSignedOut(t *testing.T) {
	fake := newFake()
	h := startOff(t, filepath.Join(t.TempDir(), "data"), fake)
	release := h.svc.takeTurn("fake", fakeAccount)
	login := h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})["login"].(string)
	sl, err := h.svc.loginSlot(login)
	must(t, err)
	fake.steps <- &Step{Type: StepComplete, Account: fakeAccount}
	wait(t, "the complete step", func() bool { return h.fake.HoldsSignIn(sl.dir) })
	time.Sleep(100 * time.Millisecond) // the waiter has the step and waits for the turn
	networksOff(h, 1, "fake")
	// Neither a cancel nor a Network back on takes the end of it away.
	h.ok("login.cancel", map[string]any{"login": login})
	networksOff(h, 2)
	time.Sleep(50 * time.Millisecond)
	if fake.called("cancel") != 0 || fake.called("close") != 0 {
		t.Errorf("the sign-in was closed under its completion: %v", fake.calls)
	}
	release()
	checkSignInRefused(t, h, login)
	if rows := accountRows(t, h); len(rows) != 0 {
		t.Errorf("accounts: %v", rows)
	}
	// A new sign-in may start.
	h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})
}

// A sign-in the Network has authorized, whose wait has not given the account
// yet, is not cut short: the wait gives the account, and the device is signed
// out. The account signed in there before is signed out on its own.
func TestFinding46eff2f2AuthorizedWaitIsNotCutShort(t *testing.T) {
	dir, fake := withKeys(t)
	fake.authorized = true
	h := startOff(t, dir, fake)
	release := h.svc.takeTurn("fake", fakeAccount)
	login := h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})["login"].(string)
	networksOff(h, 1, "fake")
	time.Sleep(50 * time.Millisecond)
	if fake.called("cancel") != 0 {
		t.Error("the wait was cut short")
	}
	// A code that comes meanwhile is shown to nobody.
	fake.steps <- &Step{Type: StepQR, QR: "fake-code-2", Waits: true}
	fake.steps <- &Step{Type: StepComplete, Account: fakeAccount}
	checkSignInRefused(t, h, login)
	if evs := fmtJSON(h.ok("events.since", map[string]any{"seq": 0})["events"]); strings.Contains(evs, "fake-code-2") {
		t.Errorf("events: %s", evs)
	}
	release()
	h.svc.bg.Wait()
	checkKept(t, h, false)
	if n := fake.called("logout"); n != 2 {
		t.Errorf("%d devices were signed out, want the new one and the old one", n)
	}
}

// Finding 323e7e90: a mark that cannot be replaced stays as it was, whole. The
// next start with the Network on finds Companion's request, not a sign-out,
// and the account connects.
func TestFinding323e7e90MarkThatCannotBeReplacedStaysWhole(t *testing.T) {
	replaceMark = func(string, string) error { return errors.New("fixture") }
	t.Cleanup(func() { replaceMark = os.Rename })
	dir, fake := withKeys(t)
	putMark(t, dir, peerWrote)
	h := startOff(t, dir, fake, "fake")
	checkKept(t, h, true)
	if fake.called("open") != 1 || fake.called("open kept") != 1 {
		t.Errorf("calls: %v", fake.calls)
	}
	if markText(t, dir) != peerWrote || !has(dir, "bridge.db") || !has(dir, "device-keys") || has(dir, markTemp) {
		t.Errorf("mark %q, %v", markText(t, dir), folderNames(t, accountDir(dir)))
	}
	h.svc.Close()
	checkSignedIn(t, startOff(t, dir, newFake()))
}

// The same while the program runs: the keys stay, the account is history only,
// and the next start with the Network still off tries again.
func TestFinding323e7e90MarkThatCannotBeWrittenMidRun(t *testing.T) {
	dir, fake := withKeys(t)
	h := startOff(t, dir, fake)
	replaceMark = func(string, string) error { return errors.New("fixture") }
	t.Cleanup(func() { replaceMark = os.Rename })
	networksOff(h, 1, "fake")
	h.svc.bg.Wait()
	checkKept(t, h, true)
	if got := states(t, h); got[len(got)-1] != untoldState {
		t.Errorf("account.state events: %v", got)
	}
	if markText(t, dir) != "no mark" || !has(dir, "bridge.db") || !has(dir, "device-keys") {
		t.Errorf("mark %q, %v", markText(t, dir), folderNames(t, accountDir(dir)))
	}
	h.svc.Close()
	replaceMark = os.Rename
	checkKept(t, startOff(t, dir, newFake(), "fake"), true)
	if markText(t, dir) != untoldMark || has(dir, "bridge.db") || has(dir, "device-keys") {
		t.Errorf("after the next start: mark %q, %v", markText(t, dir), folderNames(t, accountDir(dir)))
	}
}

// Finding 71775554: an account signed out by serve --off keeps its write keys
// and their status, and nothing of what they answered. So does one whose mark
// a stop left before the answers went.
func TestFinding71775554StartForgetsWriteResults(t *testing.T) {
	for name, c := range map[string]struct {
		mark string
		off  []string
	}{
		"serve --off":           {"", []string{"fake"}},
		"signed out by a start": {untoldMark, nil},
	} {
		t.Run(name, func(t *testing.T) {
			dir, fake := withKeys(t)
			h := startOff(t, dir, fake)
			if out := h.ok("send", networkRequests()["send"]); out["result"] == nil {
				t.Fatalf("send: %v", out)
			}
			h.svc.Close()
			if c.mark != "" {
				putMark(t, dir, c.mark)
			}
			again := startOff(t, dir, newFake(), c.off...)
			out := again.ok("send.status", map[string]any{"account": accountKey, "key": "k-send"})
			if out["status"] != StatusDone || out["method"] != "send" || out["result"] != nil {
				t.Errorf("send.status: %v", out)
			}
		})
	}
}

// A folder set aside keeps the record its mark held.
func TestAsideKeepsUntold(t *testing.T) {
	dir, fake := signedIn(t)
	must(t, os.RemoveAll(accountDir(dir)))
	aside := filepath.Join(dir, "fake", asidePrefix+fakeAccount+"-1700000000")
	seedThree(t, aside)
	must(t, os.WriteFile(filepath.Join(aside, keptFile), []byte(untoldMark), 0o600))
	h := startOff(t, dir, fake)
	checkKept(t, h, true)
	must(t, store.EnsureDir(dir))
}

// Finding 6fcccd74: a write running when its Network goes off, and finishing
// after the sign-out cleared the answers, doesn't put its answer back.
func TestFinding6fcccd74LateWriteKeepsNoAnswer(t *testing.T) {
	dir, fake := withKeys(t)
	h := startOff(t, dir, fake)
	_, err := h.svc.write("send", ownChatID, "k-late", nil, func(*slot, string) (any, error) {
		networksOff(h, 1, "fake")
		h.svc.bg.Wait()
		return map[string]any{"message": "m-late"}, nil
	})
	if err != nil {
		t.Fatalf("the write: %v", err)
	}
	checkKept(t, h, false)
	out := h.ok("send.status", map[string]any{"account": accountKey, "key": "k-late"})
	if out["status"] != StatusDone || out["result"] != nil {
		t.Errorf("send.status: %v", out)
	}
}

// Finding d8d08fcf: the mark's rename is synced before a key goes. When the
// folder can't be synced the mark counts as not written: the keys stay.
func TestFindingD8d08fcfMarkIsSyncedBeforeTheKeysGo(t *testing.T) {
	var synced []string
	orig := syncDir
	t.Cleanup(func() { syncDir = orig })
	syncDir = func(dir string) error {
		synced = append(synced, filepath.Base(dir))
		return errors.New("fixture")
	}
	dir, fake := withKeys(t)
	h := startOff(t, dir, fake, "fake")
	checkKept(t, h, true)
	if len(synced) == 0 || !has(dir, "bridge.db") || !has(dir, "device-keys") {
		t.Errorf("synced %v, %v", synced, folderNames(t, accountDir(dir)))
	}
}

// Finding 526d04ef: a sign-out whose mark could not be written keeps the
// account history only, even when the Network is turned back on before the
// history opens, until a mark commits.
func TestFinding526d04efUnmarkedSignOutStaysHistoryWhenTheNetworkComesBack(t *testing.T) {
	dir, fake := withKeys(t)
	gate, entered := make(chan struct{}), make(chan struct{}, 1)
	fake.logoutGate, fake.logoutEntered = gate, entered
	h := startOff(t, dir, fake)
	replaceMark = func(string, string) error { return errors.New("fixture") }
	t.Cleanup(func() { replaceMark = os.Rename })
	networksOff(h, 1, "fake")
	<-entered
	networksOff(h, 2)
	close(gate)
	h.svc.bg.Wait()
	checkKept(t, h, true)
	// One live open, at the start, and then the history: "open" counts both.
	if fake.called("open") != 2 || fake.called("open kept") != 1 {
		t.Errorf("calls: %v", fake.calls)
	}
	if markText(t, dir) != "no mark" || !has(dir, "bridge.db") {
		t.Errorf("mark %q, %v", markText(t, dir), folderNames(t, accountDir(dir)))
	}
}
