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

// A sign-out that waits on a Network that never answers ends at the limit.
func TestNetworksOffBoundsTheSignOut(t *testing.T) {
	if offLogoutWait != 30*time.Second {
		t.Errorf("the limit is %v, and the README says 30 seconds", offLogoutWait)
	}
	old := offLogoutWait
	offLogoutWait = 50 * time.Millisecond
	defer func() { offLogoutWait = old }()
	told := tellWithin(t, offLogoutWait)
	if told {
		t.Error("a Network that never answered counts as told")
	}
}

type deafSession struct{ KeptSession }

func (deafSession) Logout(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func tellWithin(t *testing.T, limit time.Duration) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	return tellNetwork(ctx, &deafSession{})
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
