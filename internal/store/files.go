package store

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"

	_ "modernc.org/sqlite"
)

// EnsureDir makes dir and every missing parent readable by the owner only.
// A folder that already exists is tightened to mode 700.
func EnsureDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return os.Chmod(dir, 0o700)
}

// EnsureFile makes an empty file with mode 600, or tightens one that exists.
func EnsureFile(path string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Chmod(path, 0o600)
}

// OpenDB opens a SQLite file that only the owner can read. SQLite gives its
// WAL and shared-memory files the mode of the main file. secure_delete is on,
// so a row that is removed, or text that is overwritten, is zeroed in the
// file and not left in a free page.
func OpenDB(path string) (*sql.DB, error) {
	return openDB(path, "")
}

// OpenDurableDB opens a SQLite file whose commits survive a power cut. On
// macOS a plain fsync leaves data in the drive's own cache, so every commit
// and every checkpoint here asks the drive to write it out (F_FULLFSYNC).
// It costs a few milliseconds a commit, so it is for the small store whose
// rows must not be lost: a write key recorded as started before its send.
func OpenDurableDB(path string) (*sql.DB, error) {
	return openDB(path, "&_pragma=synchronous(FULL)&_pragma=fullfsync(1)&_pragma=checkpoint_fullfsync(1)")
}

func openDB(path, pragmas string) (*sql.DB, error) {
	if err := EnsureFile(path); err != nil {
		return nil, err
	}
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "_pragma=foreign_keys(1)&_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=secure_delete(1)" + pragmas}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("open database: %w", err)
	}
	return db, nil
}
