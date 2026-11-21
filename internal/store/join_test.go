package store

import (
	"database/sql"
	"path/filepath"
	"testing"
)

// The join's commit is written through to the drive, as writes.db's are,
// because the old folder goes right after it: a power cut must not keep the
// removal and lose the join. The store's other commits stay as they were.
func TestJoinHistoryCommitsThroughToTheDrive(t *testing.T) {
	dir := t.TempDir()
	kept, err := Open(filepath.Join(dir, "kept.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := kept.EnsureChat("c1", "", "dm"); err != nil {
		t.Fatal(err)
	}
	kept.Close()
	to, err := Open(filepath.Join(dir, "new.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer to.Close()
	read := func(q interface {
		QueryRow(string, ...any) *sql.Row
	}) (sync, full, ckpt int) {
		q.QueryRow(`PRAGMA synchronous`).Scan(&sync)
		q.QueryRow(`PRAGMA fullfsync`).Scan(&full)
		q.QueryRow(`PRAGMA checkpoint_fullfsync`).Scan(&ckpt)
		return
	}
	before := [3]int{}
	before[0], before[1], before[2] = read(to.db)
	var at [3]int
	joinCommitting = func(tx *sql.Tx) { at[0], at[1], at[2] = read(tx) }
	defer func() { joinCommitting = nil }()
	if err := to.JoinHistory(filepath.Join(dir, "kept.db")); err != nil {
		t.Fatal(err)
	}
	if at != [3]int{2, 1, 1} {
		t.Errorf("synchronous, fullfsync and checkpoint_fullfsync at the join's commit: %v, want [2 1 1]", at)
	}
	after := [3]int{}
	after[0], after[1], after[2] = read(to.db)
	if after != before {
		t.Errorf("the store's settings after the join: %v, were %v", after, before)
	}
}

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
