package store

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestOnlyOneHolderPerDataFolder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	first, err := LockDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LockDir(dir); !errors.Is(err, ErrLocked) {
		t.Fatalf("a second open of a held folder: want ErrLocked, got %v", err)
	}
	info, err := os.Stat(filepath.Join(dir, LockFile))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("the lock file: %v, mode %v", err, info.Mode().Perm())
	}
	first.Release()
	again, err := LockDir(dir)
	if err != nil {
		t.Fatalf("after the holder let go: %v", err)
	}
	again.Release()
}
