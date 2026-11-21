package core

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// markedPending adds a finished sign-in's folder for the fixture account
// beside whatever the data folder already holds.
func markedPending(t *testing.T, dir, id string) string {
	t.Helper()
	pending := filepath.Join(dir, "fake", pendingPrefix+id)
	if err := os.MkdirAll(pending, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{"bridge.db": fakeAccount, markerFile: fakeAccount + "\n", "new": ""} {
		if err := os.WriteFile(filepath.Join(pending, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return pending
}

func slotDirs(s *Service) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var dirs []string
	for _, sl := range s.slots {
		dirs = append(dirs, sl.dir)
	}
	return dirs
}

func folderNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// A stop between the marker write of a second sign-in and the move of the old
// folder leaves a marked pending folder beside the account's folder. The
// next start must open that account once, from the new sign-in's folder.
func TestMarkedPendingBesideTheOldFolderOpensOnce(t *testing.T) {
	dir, fake := signedIn(t)
	markedPending(t, dir, "abc")
	h := start(t, dir, fake)
	defer h.svc.Close()
	if n := fake.called("open"); n != 1 {
		t.Errorf("the Network opened %d folders for one account, want 1", n)
	}
	account := filepath.Join(dir, "fake", fakeAccount)
	if dirs := slotDirs(h.svc); len(dirs) != 1 || dirs[0] != account {
		t.Fatalf("slots: %v, want the one account folder", dirs)
	}
	if accounts := h.ok("accounts", nil)["accounts"].([]any); len(accounts) != 1 {
		t.Errorf("accounts: %v", accounts)
	}
	if names := folderNames(t, filepath.Join(dir, "fake")); len(names) != 1 || names[0] != fakeAccount {
		t.Errorf("the Network's folder holds %v, want only the account", names)
	}
	if _, err := os.Stat(filepath.Join(account, "new")); err != nil {
		t.Errorf("the account folder is not the new sign-in's: %v", err)
	}
}

// The second guard: whatever start and sign-in do, one folder has one slot
// and one account has one slot.
func TestOpenSlotRefusesASecondSlot(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	account := filepath.Join(dir, "fake", fakeAccount)
	opened := fake.called("open")
	if _, err := h.svc.openSlot(context.Background(), "fake", account+string(filepath.Separator)); !errors.Is(err, errOpenTwice) {
		t.Errorf("a second slot for an open folder: got %v", err)
	}
	if n := fake.called("open") - opened; n != 0 {
		t.Errorf("the refused folder reached the Network %d times", n)
	}
	// Another folder that holds the same account's sign-in.
	twin := filepath.Join(dir, "fake", "twin")
	if err := os.MkdirAll(twin, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(twin, "bridge.db"), []byte(fakeAccount), 0o600); err != nil {
		t.Fatal(err)
	}
	closed := fake.called("close")
	if _, err := h.svc.openSlot(context.Background(), "fake", twin); !errors.Is(err, errOpenTwice) {
		t.Errorf("a second slot for an open account: got %v", err)
	}
	if n := fake.called("close") - closed; n != 1 {
		t.Errorf("the refused Session was closed %d times, want 1", n)
	}
	if dirs := slotDirs(h.svc); len(dirs) != 1 || dirs[0] != account {
		t.Errorf("slots: %v", dirs)
	}
}

// When the old folder cannot be moved aside at start, the finished sign-in
// opens where it is and the old folder is not opened as the account too.
func TestOldFolderThatCannotMoveAsideIsNotTheAccount(t *testing.T) {
	dir, fake := signedIn(t)
	pending := markedPending(t, dir, "abc")
	renameDir = func(from, to string) error { return errors.New("the folder does not move") }
	defer func() { renameDir = os.Rename }()
	h := start(t, dir, fake)
	defer h.svc.Close()
	if n := fake.called("open"); n != 1 {
		t.Errorf("the Network opened %d folders for one account, want 1", n)
	}
	if dirs := slotDirs(h.svc); len(dirs) != 1 || dirs[0] != pending {
		t.Fatalf("slots: %v, want only the new sign-in's folder", dirs)
	}
	accounts := h.ok("accounts", nil)["accounts"].([]any)
	if len(accounts) != 1 || accounts[0].(map[string]any)["state"] != StateConnected {
		t.Errorf("accounts: %v", accounts)
	}
}

// Two finished sign-ins for one account: the one marked last is the account.
func TestTheNewestOfTwoFinishedSignInsWins(t *testing.T) {
	dir, fake := signedIn(t)
	older := markedPending(t, dir, "zzz")
	newer := markedPending(t, dir, "aaa")
	if err := os.WriteFile(filepath.Join(newer, "newest"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(newer, markerFile))
	if err != nil {
		t.Fatal(err)
	}
	before := info.ModTime().Add(-10 * time.Second)
	if err := os.Chtimes(filepath.Join(older, markerFile), before, before); err != nil {
		t.Fatal(err)
	}
	h := start(t, dir, fake)
	defer h.svc.Close()
	if n := fake.called("open"); n != 1 {
		t.Errorf("the Network opened %d folders for one account, want 1", n)
	}
	if names := folderNames(t, filepath.Join(dir, "fake")); len(names) != 1 || names[0] != fakeAccount {
		t.Errorf("the Network's folder holds %v, want only the account", names)
	}
	if _, err := os.Stat(filepath.Join(dir, "fake", fakeAccount, "newest")); err != nil {
		t.Errorf("the account folder is not the newest sign-in's: %v", err)
	}
}

// An old folder that did not open at start has no slot. Signing in again
// removes it all the same, and a failed move leaves one account, not two.
func TestSignInAgainRemovesAnOldFolderThatDidNotOpen(t *testing.T) {
	for _, moves := range []bool{true, false} {
		dir, fake := signedIn(t)
		old := filepath.Join(dir, "fake", fakeAccount)
		if err := os.WriteFile(filepath.Join(old, "broken"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		h := start(t, dir, fake)
		if !moves {
			renameDir = func(from, to string) error { return errors.New("the folder does not move") }
		}
		h.signInAgain()
		_, err := os.Stat(old)
		if moves && err == nil {
			t.Errorf("the old folder that did not open is still there")
		}
		if dirs := slotDirs(h.svc); len(dirs) != 1 || !strings.HasPrefix(filepath.Base(dirs[0]), pendingPrefix) {
			t.Errorf("moves=%v: slots: %v", moves, dirs)
		}
		h.svc.Close()
		opened := fake.called("open")
		h2 := start(t, dir, fake)
		renameDir = os.Rename
		if n := fake.called("open") - opened; n != 1 {
			t.Errorf("moves=%v: the next start opened %d folders, want 1", moves, n)
		}
		accounts := h2.ok("accounts", nil)["accounts"].([]any)
		if len(accounts) != 1 || accounts[0].(map[string]any)["state"] != StateConnected {
			t.Errorf("moves=%v: accounts after a restart: %v", moves, accounts)
		}
		h2.svc.Close()
	}
}
