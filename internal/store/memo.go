package store

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"sync"
)

// The small reads a chats.list row makes, kept in memory until the next
// write to this messages.db.
//
// One row asks for the Chat, its leave mark, its members and its newest
// message, and each write guard the row reports asks for some of them again,
// about 25 statements a Chat. An app that lists every account's Chats on each
// change asked for the same rows thousands of times an hour.
//
// An answer is right for as long as nothing is written, and every write to
// the file goes through this process: the data folder has one holder
// (LockDir), and the store reaches its database only through handle, which
// counts every Exec, Commit and onConn, and every query that isn't a SELECT.
// So an answer is kept under the count it was read at, and the first read
// after a write drops them all.

// handle is the store's database. Only this file uses db, so a write added
// to the store can't miss the count.
type handle struct {
	db   *sql.DB
	mu   sync.Mutex
	gen  uint64
	kept map[memoKey]any
}

// maxKept bounds the answers held for one account. A list of 200 Chats keeps
// about 1,800.
const maxKept = 20_000

func (h *handle) wrote() {
	h.mu.Lock()
	h.gen++
	h.kept = nil
	h.mu.Unlock()
}

// Close drops the kept answers, so a closed store fails every read, as a
// write's gate expects.
func (h *handle) Close() error {
	defer h.wrote()
	return h.db.Close()
}

// Query counts a write too when q is not a SELECT, as an UPDATE that returns
// its rows is (MarkGoneByID). The count moves while the rows are still open,
// and they hold the store's one connection until the write is committed, so
// a read under the new count waits for it.
func (h *handle) Query(q string, args ...any) (*sql.Rows, error) {
	if !selects(q) {
		defer h.wrote()
	}
	return h.db.Query(q, args...)
}

// QueryRow counts a write as Query does.
func (h *handle) QueryRow(q string, args ...any) *sql.Row {
	if !selects(q) {
		defer h.wrote()
	}
	return h.db.QueryRow(q, args...)
}

func selects(q string) bool {
	q = strings.TrimSpace(q)
	return len(q) > 6 && strings.EqualFold(q[:6], "SELECT")
}

// Exec counts a write even when it fails, since what a failed statement left
// is not worth reasoning about.
func (h *handle) Exec(q string, args ...any) (sql.Result, error) {
	defer h.wrote()
	return h.db.Exec(q, args...)
}

func (h *handle) Begin() (*writeTx, error) {
	tx, err := h.db.Begin()
	if err != nil {
		return nil, err
	}
	return &writeTx{Tx: tx, h: h}, nil
}

// onConn runs fn on the store's one connection, for a join that attaches
// another file, and counts a write after it.
func (h *handle) onConn(ctx context.Context, fn func(*sql.Conn) error) error {
	conn, err := h.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer h.wrote()
	defer conn.Close()
	return fn(conn)
}

// writeTx is a transaction whose commit counts as a write. Until then no
// other read sees what it did, so nothing kept is wrong.
type writeTx struct {
	*sql.Tx
	h *handle
}

func (t *writeTx) Commit() error {
	defer t.h.wrote()
	return t.Tx.Commit()
}

type memoKind uint8

const (
	memoChat memoKind = iota
	memoCreated
	memoLeave
	memoNewest
	memoMentions
	memoMembers
	memoMemberNames
	memoMemberCount
	memoContact
)

type memoKey struct {
	kind memoKind
	id   string
	n    int
}

// kept answers key from memory, or runs read and keeps its answer unless it
// failed or something was written meanwhile. The answer is shared: a caller
// that gives out a pointer or a slice gives a copy.
func kept[T any](h *handle, key memoKey, read func() (T, error)) (T, error) {
	h.mu.Lock()
	if v, ok := h.kept[key]; ok {
		h.mu.Unlock()
		return v.(T), nil
	}
	gen := h.gen
	h.mu.Unlock()
	v, err := read()
	if err != nil {
		return v, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.gen == gen {
		if h.kept == nil || len(h.kept) >= maxKept {
			h.kept = map[memoKey]any{}
		}
		h.kept[key] = v
	}
	return v, nil
}

// copied gives a caller its own Chat, or nil for none.
func (c *Chat) copied() *Chat {
	if c == nil {
		return nil
	}
	out := *c
	return &out
}

// copied gives a caller its own Message, or nil for none.
func (m *Message) copied() *Message {
	if m == nil {
		return nil
	}
	out := *m
	if m.File != nil {
		f := *m.File
		out.File = &f
	}
	out.Reactions = slices.Clone(m.Reactions)
	return &out
}
