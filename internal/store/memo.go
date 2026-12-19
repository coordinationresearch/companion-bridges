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
// marks every Exec, transaction, join and query that isn't a SELECT as a
// write. A write drops every kept answer before it starts, and nothing is
// served from memory or kept until it has ended: a commit makes the write
// seen by the next read of the file, so a kept answer from before it must
// already be gone by then.

// handle is the store's database. Only this file uses db, so a write added
// to the store can't miss being marked.
type handle struct {
	db *sql.DB
	mu sync.Mutex
	// gen moves at each write's start and end, so an answer read across
	// either is never kept.
	gen uint64
	// writing counts the writes started and not ended.
	writing int
	kept    map[memoKey]any
}

// maxKept bounds the answers held for one account. A list of 200 Chats keeps
// about 1,800.
const maxKept = 20_000

// begin marks a write as started, before anything of it reaches the file.
func (h *handle) begin() {
	h.mu.Lock()
	h.gen++
	h.writing++
	h.kept = nil
	h.mu.Unlock()
}

// end marks a write begin started as ended, once it is committed or undone.
func (h *handle) end() {
	h.mu.Lock()
	h.gen++
	h.writing--
	h.kept = nil
	h.mu.Unlock()
}

// Close drops the kept answers, so a closed store fails every read, as a
// write's gate expects.
func (h *handle) Close() error {
	h.begin()
	defer h.end()
	return h.db.Close()
}

// Query marks a write when q is not a SELECT, as an UPDATE that returns its
// rows is (MarkGoneByID). The write ends while the rows are still open, but
// they hold the store's one connection until the statement is done, and with
// nothing kept any read after it waits for that connection.
func (h *handle) Query(q string, args ...any) (*sql.Rows, error) {
	if !selects(q) {
		h.begin()
		defer h.end()
	}
	return h.db.Query(q, args...)
}

// QueryRow marks a write as Query does.
func (h *handle) QueryRow(q string, args ...any) *sql.Row {
	if !selects(q) {
		h.begin()
		defer h.end()
	}
	return h.db.QueryRow(q, args...)
}

func selects(q string) bool {
	q = strings.TrimSpace(q)
	return len(q) > 6 && strings.EqualFold(q[:6], "SELECT")
}

// Exec marks a write, failed or not, since what a failed statement left is
// not worth reasoning about.
func (h *handle) Exec(q string, args ...any) (sql.Result, error) {
	h.begin()
	defer h.end()
	return h.db.Exec(q, args...)
}

// Begin starts a transaction, marked as a write until its Commit or Rollback.
func (h *handle) Begin() (*writeTx, error) {
	h.begin()
	tx, err := h.db.Begin()
	if err != nil {
		h.end()
		return nil, err
	}
	return &writeTx{Tx: tx, h: h}, nil
}

// onConn runs fn on the store's one connection, for a join that attaches
// another file, marked as a write throughout.
func (h *handle) onConn(ctx context.Context, fn func(*sql.Conn) error) error {
	h.begin()
	defer h.end()
	conn, err := h.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return fn(conn)
}

// writeTx is a transaction marked as a write from its start until the first
// Commit or Rollback returns. Each store write defers a Rollback after its
// Commit, so the mark ends once.
type writeTx struct {
	*sql.Tx
	h    *handle
	done sync.Once
}

func (t *writeTx) Commit() error {
	defer t.done.Do(t.h.end)
	return t.Tx.Commit()
}

func (t *writeTx) Rollback() error {
	defer t.done.Do(t.h.end)
	return t.Tx.Rollback()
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
// failed, a write was open, or one started or ended meanwhile. The answer is shared: a caller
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
	if h.gen == gen && h.writing == 0 {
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
