package core

import (
	"os"
	"path/filepath"
	"testing"
)

// history.delete removes every folder of the account: a folder set aside
// whose join failed and a finished sign-in's folder that never settled
// included. What it deleted does not come back at the next start.
func TestHistoryDeleteRemovesEveryFolderOfTheAccount(t *testing.T) {
	h := keptHarness(t)
	aside := filepath.Join(h.dir, "fake", asidePrefix+fakeAccount+"-1700000000")
	seedThree(t, aside)
	pending := markedPending(t, h.dir, "left")
	seedThree(t, pending)
	other := filepath.Join(h.dir, "fake", asidePrefix+"15555550111-1700000000")
	seedThree(t, other)
	h.ok("history.delete", map[string]any{"network": "fake", "account": fakeAccount})
	for _, gone := range []string{aside, pending} {
		if _, err := os.Stat(gone); err == nil {
			t.Errorf("%s is still there", filepath.Base(gone))
		}
	}
	if _, err := os.Stat(other); err != nil {
		t.Errorf("another account's folder set aside was removed: %v", err)
	}
	h.svc.Close()
	// A delete stopped part way leaves a folder only the next start removes.
	seedThree(t, filepath.Join(h.dir, "fake", gonePrefix+"stopped"))
	again := start(t, h.dir, newFake())
	defer again.svc.Close()
	for _, row := range accountRows(t, again) {
		if row["id"] == accountKey {
			t.Errorf("the deleted account came back: %v", row)
		}
	}
	for _, name := range hiddenFolders(t, h.dir) {
		if name != filepath.Base(other) {
			t.Errorf("a folder is left: %s", name)
		}
	}
}
