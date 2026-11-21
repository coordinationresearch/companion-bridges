package store

import (
	"path/filepath"
	"testing"
)

// A file from a newer layout is refused before anything is written to it,
// even one that lacks a table this layout has.
func TestOpenWritesNothingToANewerFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "messages.db")
	db, err := OpenDB(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE later (id TEXT); PRAGMA user_version = 99`); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if s, err := Open(path); err == nil {
		s.Close()
		t.Fatal("a newer file opened")
	}
	db, err = OpenDB(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'`).Scan(&n); err != nil || n != 1 {
		t.Errorf("tables in the newer file: %d, %v", n, err)
	}
}
