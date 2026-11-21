package core

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A folder the head keeps because its join failed must not carry a name an
// older binary takes for its own leftover: binaries 74985f1, 1ea3add, 44f9be3
// and 3c93111 remove every folder named ".old-..." at start, and settle every
// ".pending-..." one. The head renames such a folder, from an older binary
// too, before it tries the join.
func TestAFolderKeptAfterAFailedJoinHasANameOlderBinariesLeave(t *testing.T) {
	for _, old := range []string{".old-", ".pending-"} {
		if strings.HasPrefix(asidePrefix, old) {
			t.Fatalf("the head names folders set aside %q, which older binaries match as %q", asidePrefix, old)
		}
	}
	dir, fake := signedIn(t)
	newerFolder(t, dir) // no join can write into a newer layout
	legacy := filepath.Join(dir, "fake", ".old-"+fakeAccount+"-1700000000")
	seedThree(t, legacy)
	h := start(t, dir, fake)
	h.svc.Close()
	var kept []string
	for _, name := range hiddenFolders(t, dir) {
		if strings.HasPrefix(name, ".old-") {
			t.Errorf("a folder the head kept is still named for older binaries: %s", name)
		}
		if strings.HasPrefix(name, asidePrefix) {
			kept = append(kept, name)
		}
	}
	if len(kept) != 1 {
		t.Fatalf("folders set aside: %v", kept)
	}
	// The next start still finds it as the account's.
	if asideAccount(kept[0]) != fakeAccount {
		t.Errorf("the folder set aside names %q", asideAccount(kept[0]))
	}
}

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
