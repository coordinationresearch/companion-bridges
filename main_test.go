package main

import (
	"path/filepath"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// A second serve or pair on a held data folder leaves at once with its own
// exit code, before it opens a database or reads a request.
func TestSecondProcessOnOneDataFolderExits(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	held, err := store.LockDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	if code := serve([]string{"--data", dir}); code != exitInUse {
		t.Errorf("serve on a held folder: exit %d, want %d", code, exitInUse)
	}
	if code := pair([]string{"--data", dir}); code != exitInUse {
		t.Errorf("pair on a held folder: exit %d, want %d", code, exitInUse)
	}
	if matches, _ := filepath.Glob(filepath.Join(dir, "*.db")); len(matches) != 0 {
		t.Errorf("the second process opened a database: %v", matches)
	}
}
