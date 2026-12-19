package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// joinSteps copy one account's kept history into its new store. Every step
// keeps what the new store already holds, so a run of history the new
// sign-in brought is never replaced by an older copy, and running them twice
// adds nothing.
var joinSteps = []string{
	// A Chat the account left stays left, unless the new sign-in brought it
	// again, which means the Network put the account back. This step runs
	// first, so main.chats holds only what the new sign-in brought.
	`INSERT INTO main.left_chats (chat, state, ts) SELECT k.chat, k.state, k.ts FROM kept.left_chats k
		WHERE NOT EXISTS (SELECT 1 FROM main.chats c WHERE c.id = k.chat)
		ON CONFLICT DO NOTHING`,
	// A Chat in both keeps the new row and takes from the kept one only what
	// the new row lacks.
	`INSERT INTO main.chats (` + chatCols + `) SELECT ` + chatCols + ` FROM kept.chats WHERE true
		ON CONFLICT (id) DO UPDATE SET
			last_ts = MAX(last_ts, excluded.last_ts),
			name = CASE WHEN name = '' THEN excluded.name ELSE name END,
			kind = CASE WHEN kind = '' THEN excluded.kind ELSE kind END,
			receiver = CASE WHEN receiver = '' THEN excluded.receiver ELSE receiver END,
			avatar = CASE WHEN avatar = '' THEN excluded.avatar ELSE avatar END,
			read_id = CASE WHEN excluded.read_ts > read_ts THEN excluded.read_id ELSE read_id END,
			read_ts = MAX(read_ts, excluded.read_ts)`,
	`INSERT INTO main.messages (` + msgCols + `) SELECT ` + msgCols + ` FROM kept.messages WHERE true
		ON CONFLICT DO NOTHING`,
	`INSERT INTO main.reactions (chat, message, part, sender, emoji, ref, from_me, ts)
		SELECT chat, message, part, sender, emoji, ref, from_me, ts FROM kept.reactions WHERE true
		ON CONFLICT DO NOTHING`,
	// A Chat holds the account itself once, so the kept row for it is left out
	// when the new store already has one under another of its IDs.
	`INSERT INTO main.members (chat, member, is_self) SELECT k.chat, k.member, k.is_self FROM kept.members k
		WHERE NOT (k.is_self = 1 AND EXISTS (SELECT 1 FROM main.members m WHERE m.chat = k.chat AND m.is_self = 1))
		ON CONFLICT DO NOTHING`,
	`INSERT INTO main.channels (chat) SELECT chat FROM kept.channels WHERE true ON CONFLICT DO NOTHING`,
	`INSERT INTO main.mentions (chat, message) SELECT chat, message FROM kept.mentions WHERE true ON CONFLICT DO NOTHING`,
	`INSERT INTO main.thread_replies (chat, message) SELECT chat, message FROM kept.thread_replies WHERE true ON CONFLICT DO NOTHING`,
	`INSERT INTO main.contacts (id, name) SELECT id, name FROM kept.contacts WHERE true
		ON CONFLICT (id) DO UPDATE SET name = CASE WHEN name = '' THEN excluded.name ELSE name END`,
}

// JoinHistory copies the history in another messages.db into this one, in
// one transaction. The caller must have made sure both are the same account's.
//
// The other file is opened once, by the attach, and only read. It must be at
// this layout, so its columns match: a store that was open is, and Upgrade
// brings up one that was not. A file at any other layout is refused.
func (s *Store) JoinHistory(path string) error {
	if _, err := os.Stat(path); err != nil {
		return err
	}
	ctx := context.Background()
	// ATTACH holds for one connection only, so every step runs on this one.
	return s.db.onConn(ctx, func(conn *sql.Conn) error { return joinOn(ctx, conn, path) })
}

// joinOn is JoinHistory's steps, on the store's connection.
func joinOn(ctx context.Context, conn *sql.Conn, path string) error {
	if _, err := conn.ExecContext(ctx, `ATTACH DATABASE ? AS kept`, path); err != nil {
		return err
	}
	defer conn.ExecContext(ctx, `DETACH DATABASE kept`)
	var version int
	if err := conn.QueryRowContext(ctx, `PRAGMA kept.user_version`).Scan(&version); err != nil {
		return err
	}
	if version != len(migrations) {
		return errors.New("the other messages.db is not at this layout")
	}
	// The old folder is removed right after the join, so the join's commit
	// is written through to the drive (F_FULLFSYNC), as writes.db's are: a
	// power cut must not keep the removal and lose the join. The store's own
	// settings come back after, so its other commits cost what they did.
	var sync, full, ckpt int
	if err := conn.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&sync); err != nil {
		return err
	}
	if err := conn.QueryRowContext(ctx, `PRAGMA fullfsync`).Scan(&full); err != nil {
		return err
	}
	if err := conn.QueryRowContext(ctx, `PRAGMA checkpoint_fullfsync`).Scan(&ckpt); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, `PRAGMA synchronous = FULL; PRAGMA fullfsync = 1; PRAGMA checkpoint_fullfsync = 1`); err != nil {
		return err
	}
	defer conn.ExecContext(ctx, fmt.Sprintf(`PRAGMA synchronous = %d; PRAGMA fullfsync = %d; PRAGMA checkpoint_fullfsync = %d`, sync, full, ckpt))
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, q := range joinSteps {
		if _, err := tx.Exec(q); err != nil {
			return err
		}
	}
	if joinCommitting != nil {
		joinCommitting(tx)
	}
	return tx.Commit()
}

// joinCommitting, when a test sets it, runs just before the join commits.
var joinCommitting func(*sql.Tx)

// Upgrade brings the messages.db at path to this layout. Nothing else may
// have the file open: JoinHistory needs it at this layout, and a store open
// elsewhere was brought up when it opened.
func Upgrade(path string) error {
	s, err := Open(path)
	if err != nil {
		return err
	}
	return s.Close()
}

// JoinFiles links the files in one account folder's files/ into another's.
// A file the new folder already holds stays as it is. The files are linked
// and not moved, so a failure part way leaves the old folder whole; they
// leave it when it is removed.
func JoinFiles(from, to string) error {
	entries, err := os.ReadDir(filepath.Join(from, "files"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	dest := filepath.Join(to, "files")
	if err := EnsureDir(dest); err != nil {
		return err
	}
	for _, e := range entries {
		target := filepath.Join(dest, e.Name())
		if _, err := os.Stat(target); err == nil {
			continue
		}
		if !e.Type().IsRegular() {
			continue
		}
		if err := os.Link(filepath.Join(from, "files", e.Name()), target); err != nil {
			return err
		}
	}
	return nil
}
