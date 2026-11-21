package core

import (
	"os"
	"path/filepath"
	"testing"
)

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
