package store

import (
	"path/filepath"
	"testing"
)

// JoinHistory reads the other file through one attach and never opens it as
// a store of its own, which would write to it: it joins while another
// connection holds a write on that file, and refuses a file that is not at
// this layout, which Upgrade brings up first.
func TestJoinHistoryOpensTheOtherFileOnce(t *testing.T) {
	dir := t.TempDir()
	keptPath := filepath.Join(dir, "kept.db")
	kept, err := Open(keptPath)
	if err != nil {
		t.Fatal(err)
	}
	defer kept.Close()
	if err := kept.EnsureChat("c1", "", "dm"); err != nil {
		t.Fatal(err)
	}
	if _, err := kept.InsertMessages([]Message{{Chat: "c1", ID: "m1", TS: 1, Kind: "text", Text: "fixture"}}, false); err != nil {
		t.Fatal(err)
	}
	tx, err := kept.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO contacts (id, name) VALUES ('p1', 'fixture')`); err != nil {
		t.Fatal(err)
	}

	to, err := Open(filepath.Join(dir, "new.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer to.Close()
	if err := to.JoinHistory(keptPath); err != nil {
		t.Fatalf("join while the other file holds a write: %v", err)
	}
	if m, err := to.GetMessage("c1", "m1", ""); err != nil || m == nil {
		t.Errorf("the joined message: %v, %v", m, err)
	}

	old := filepath.Join(dir, "old.db")
	db, err := OpenDB(old)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if err := to.JoinHistory(old); err == nil {
		t.Error("a file at an older layout was joined without Upgrade")
	}
	if err := Upgrade(old); err != nil {
		t.Fatal(err)
	}
	if err := to.JoinHistory(old); err != nil {
		t.Errorf("a file after Upgrade: %v", err)
	}
}
