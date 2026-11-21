package core

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// A start whose join or move failed leaves the account open from its new
// sign-in's folder and the old folder unopened. A later sign-in to the
// account tries that join again, and is not refused for a folder this
// binary can read.
func TestSignInRetriesAJoinThatFailedAtStart(t *testing.T) {
	dir, fake := signedIn(t)
	seedThree(t, filepath.Join(dir, "fake", fakeAccount))
	pending := markedPending(t, dir, "abc")
	renameDir = func(from, to string) error { return errors.New("the folder does not move") }
	h := start(t, dir, fake)
	renameDir = os.Rename
	defer h.svc.Close()
	if dirs := slotDirs(h.svc); len(dirs) != 1 || dirs[0] != pending {
		t.Fatalf("slots after the start: %v", dirs)
	}
	h.signInAgain()
	if n := fake.called("logout"); n != 0 {
		t.Errorf("the sign-in was refused and its device signed out (%d)", n)
	}
	if sl := h.svc.slotFor("fake", fakeAccount); sl == nil || sl.dir == pending {
		t.Fatal("the new sign-in is not the account")
	}
	if hidden := hiddenFolders(t, dir); len(hidden) != 1 {
		t.Errorf("folders beside the new sign-in: %v", hidden)
	}
	if _, err := os.Stat(filepath.Join(dir, "fake", fakeAccount)); err == nil {
		t.Error("the old folder was not joined and removed")
	}
	rows := accountRows(t, h)
	if len(rows) != 1 || rows[0]["state"] == StateError || rows[0]["history"] != nil {
		t.Fatalf("accounts after signing in again: %v", rows)
	}
	if got := pageTexts(t, h, otherChatID); len(got) != 3 {
		t.Errorf("messages after signing in again: %v", got)
	}
	h.svc.Close()
	again := start(t, dir, newFake())
	defer again.svc.Close()
	if names := folderNames(t, filepath.Join(dir, "fake")); len(names) != 1 || names[0] != fakeAccount {
		t.Errorf("folders after a restart: %v", names)
	}
	if got := pageTexts(t, again, otherChatID); len(got) != 3 {
		t.Errorf("messages after a restart: %v", got)
	}
}

// When a join fails the new sign-in is undone. Its marker goes before its
// device is signed out: a stop between the two would otherwise leave a
// finished sign-in whose device no longer works, and the next start would
// make it the account in place of the sign-in that still works.
func TestUndoneSignInLosesItsMarkerBeforeItsDeviceSignsOut(t *testing.T) {
	dir, fake := signedIn(t)
	// A file where the account's files folder goes makes the join fail.
	must(t, os.WriteFile(filepath.Join(dir, "fake", fakeAccount, "files"), nil, 0o600))
	h := start(t, dir, fake)
	defer h.svc.Close()
	h.signInAgain()
	if fake.called("logout") != 1 {
		t.Fatalf("the undone sign-in's device was signed out %d times", fake.called("logout"))
	}
	if fake.called("marked sign-in signed out") != 0 {
		t.Error("the undone sign-in was still marked complete when its device signed out")
	}
	if names := folderNames(t, filepath.Join(dir, "fake")); len(names) != 1 || names[0] != fakeAccount {
		t.Errorf("folders: %v", names)
	}
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "after", "text": "x"}); st["status"] != StatusDone {
		t.Errorf("the account that stayed signed in: %v", st)
	}
}
