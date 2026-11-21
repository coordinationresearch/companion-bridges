// Package store is the program's own record of one account's Chats and
// messages (messages.db) and of the events it has sent (events.db).
package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

const schema = `
CREATE TABLE IF NOT EXISTS chats (
	id TEXT PRIMARY KEY,
	receiver TEXT NOT NULL DEFAULT '',
	name TEXT NOT NULL DEFAULT '',
	kind TEXT NOT NULL DEFAULT '',
	unread INTEGER NOT NULL DEFAULT 0,
	last_ts INTEGER NOT NULL DEFAULT 0,
	muted_until INTEGER NOT NULL DEFAULT 0,
	tag TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS messages (
	chat TEXT NOT NULL,
	id TEXT NOT NULL,
	part TEXT NOT NULL DEFAULT '',
	ref TEXT NOT NULL DEFAULT '',
	sender TEXT NOT NULL DEFAULT '',
	from_me INTEGER NOT NULL DEFAULT 0,
	ts INTEGER NOT NULL DEFAULT 0,
	kind TEXT NOT NULL DEFAULT '',
	text TEXT NOT NULL DEFAULT '',
	reply_to TEXT NOT NULL DEFAULT '',
	file TEXT NOT NULL DEFAULT '',
	edited_ts INTEGER NOT NULL DEFAULT 0,
	gone INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (chat, id, part)
);
CREATE INDEX IF NOT EXISTS messages_page ON messages (chat, ts DESC, id DESC);
CREATE INDEX IF NOT EXISTS messages_ref ON messages (ref);
CREATE TABLE IF NOT EXISTS reactions (
	chat TEXT NOT NULL,
	message TEXT NOT NULL,
	sender TEXT NOT NULL,
	emoji TEXT NOT NULL,
	ref TEXT NOT NULL DEFAULT '',
	from_me INTEGER NOT NULL DEFAULT 0,
	ts INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (chat, message, sender, emoji)
);
CREATE INDEX IF NOT EXISTS reactions_ref ON reactions (ref);
CREATE TABLE IF NOT EXISTS contacts (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS writes (
	key TEXT PRIMARY KEY,
	method TEXT NOT NULL,
	chat TEXT NOT NULL,
	state TEXT NOT NULL,
	result TEXT NOT NULL DEFAULT '',
	started_ts INTEGER NOT NULL,
	finished_ts INTEGER NOT NULL DEFAULT 0
);
`

// Chat is one conversation. ID is the Network's own Chat ID.
type Chat struct {
	ID         string `json:"-"`
	Receiver   string `json:"-"`
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Unread     int    `json:"unread"`
	LastTS     int64  `json:"last_ts"`
	MutedUntil int64  `json:"muted_until,omitempty"`
	Tag        string `json:"tag,omitempty"`
}

// File describes a message's attachment. URI is the program's own pointer
// to the bytes and never leaves it.
type File struct {
	URI      string `json:"-"`
	Name     string `json:"name,omitempty"`
	Mime     string `json:"mime,omitempty"`
	Size     int64  `json:"size,omitempty"`
	Width    int    `json:"width,omitempty"`
	Height   int    `json:"height,omitempty"`
	Duration int    `json:"duration_ms,omitempty"`
}

type fileRow struct {
	File
	URI string `json:"uri"`
}

// Reaction is one emoji on one message.
type Reaction struct {
	Sender string `json:"sender"`
	Emoji  string `json:"emoji"`
	FromMe bool   `json:"from_me"`
	TS     int64  `json:"ts"`
	Ref    string `json:"-"`
}

// Message is one message part. Ref is the bridge's handle for it, which
// later edits, removals and reactions name.
type Message struct {
	Chat      string     `json:"-"`
	ID        string     `json:"id"`
	Part      string     `json:"part,omitempty"`
	Ref       string     `json:"-"`
	Sender    string     `json:"sender"`
	FromMe    bool       `json:"from_me"`
	TS        int64      `json:"ts"`
	Kind      string     `json:"kind"`
	Text      string     `json:"text"`
	ReplyTo   string     `json:"reply_to,omitempty"`
	File      *File      `json:"file,omitempty"`
	EditedTS  int64      `json:"edited_ts,omitempty"`
	Gone      bool       `json:"gone,omitempty"`
	Reactions []Reaction `json:"reactions,omitempty"`
}

// Write states.
const (
	WriteStarted = "started"
	WriteDone    = "done"
	WriteNotDone = "not_done"
)

// Write is the record of one write request key.
type Write struct {
	Key, Method, Chat, State string
	Result                   json.RawMessage
	StartedTS, FinishedTS    int64
}

// Store is one account's messages.db.
type Store struct{ db *sql.DB }

// Open opens or creates messages.db at path with mode 600.
func Open(path string) (*Store, error) {
	db, err := OpenDB(path)
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// EnsureChat adds a Chat row if it is missing.
func (s *Store) EnsureChat(id, receiver, kind string) error {
	_, err := s.db.Exec(`INSERT INTO chats (id, receiver, kind) VALUES (?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			receiver = CASE WHEN excluded.receiver != '' THEN excluded.receiver ELSE receiver END,
			kind = CASE WHEN excluded.kind != '' THEN excluded.kind ELSE kind END`, id, receiver, kind)
	return err
}

// SetChatName names a Chat.
func (s *Store) SetChatName(id, name string) error {
	_, err := s.db.Exec(`UPDATE chats SET name = ? WHERE id = ?`, name, id)
	return err
}

// SetChatUnread sets a Chat's unread count.
func (s *Store) SetChatUnread(id string, unread int) error {
	_, err := s.db.Exec(`UPDATE chats SET unread = ? WHERE id = ?`, unread, id)
	return err
}

// SetChatMuted records until when a Chat is muted, in Unix milliseconds.
func (s *Store) SetChatMuted(id string, until int64) error {
	_, err := s.db.Exec(`UPDATE chats SET muted_until = ? WHERE id = ?`, until, id)
	return err
}

// SetChatTag records a Chat's tag, such as pinned or archived.
func (s *Store) SetChatTag(id, tag string) error {
	_, err := s.db.Exec(`UPDATE chats SET tag = ? WHERE id = ?`, tag, id)
	return err
}

// DeleteChat removes a Chat and everything in it.
func (s *Store) DeleteChat(id string) error {
	for _, q := range []string{`DELETE FROM reactions WHERE chat = ?`, `DELETE FROM messages WHERE chat = ?`, `DELETE FROM chats WHERE id = ?`} {
		if _, err := s.db.Exec(q, id); err != nil {
			return err
		}
	}
	return nil
}

const chatCols = `id, receiver, name, kind, unread, last_ts, muted_until, tag`

func scanChat(row interface{ Scan(...any) error }) (*Chat, error) {
	var c Chat
	err := row.Scan(&c.ID, &c.Receiver, &c.Name, &c.Kind, &c.Unread, &c.LastTS, &c.MutedUntil, &c.Tag)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &c, err
}

// GetChat returns a Chat, or nil when there is none.
func (s *Store) GetChat(id string) (*Chat, error) {
	return scanChat(s.db.QueryRow(`SELECT `+chatCols+` FROM chats WHERE id = ?`, id))
}

// ChatCursor names the last Chat of a page. The next page starts after it.
type ChatCursor struct {
	TS int64  `json:"t"`
	ID string `json:"i"`
}

// ListChats returns Chats, newest first and by ID among Chats with the same
// last_ts, which is 0 for every Chat with no message yet. after is the last
// Chat of the page before, or nil to start at the newest.
func (s *Store) ListChats(after *ChatCursor, limit int) ([]Chat, error) {
	var rows *sql.Rows
	var err error
	if after == nil {
		rows, err = s.db.Query(`SELECT `+chatCols+` FROM chats ORDER BY last_ts DESC, id LIMIT ?`, limit)
	} else {
		rows, err = s.db.Query(`SELECT `+chatCols+` FROM chats WHERE last_ts < ? OR (last_ts = ? AND id > ?)
			ORDER BY last_ts DESC, id LIMIT ?`, after.TS, after.TS, after.ID, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Chat
	for rows.Next() {
		c, err := scanChat(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *c)
	}
	return out, rows.Err()
}

func encodeFile(f *File) string {
	if f == nil {
		return ""
	}
	b, _ := json.Marshal(fileRow{File: *f, URI: f.URI})
	return string(b)
}

func decodeFile(s string) *File {
	if s == "" {
		return nil
	}
	var r fileRow
	if json.Unmarshal([]byte(s), &r) != nil {
		return nil
	}
	f := r.File
	f.URI = r.URI
	return &f
}

// InsertMessages adds messages that are not stored yet and returns how many
// were new. unreadDelta is added to the Chat's unread count per new message.
func (s *Store) InsertMessages(msgs []Message, countUnread bool) (int, error) {
	if len(msgs) == 0 {
		return 0, nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	added := 0
	for _, m := range msgs {
		res, err := tx.Exec(`INSERT INTO messages (chat, id, part, ref, sender, from_me, ts, kind, text, reply_to, file)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
			m.Chat, m.ID, m.Part, m.Ref, m.Sender, b2i(m.FromMe), m.TS, m.Kind, m.Text, m.ReplyTo, encodeFile(m.File))
		if err != nil {
			return 0, err
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			continue
		}
		added++
		unread := 0
		if countUnread && !m.FromMe {
			unread = 1
		}
		if _, err := tx.Exec(`UPDATE chats SET last_ts = MAX(last_ts, ?), unread = unread + ? WHERE id = ?`, m.TS, unread, m.Chat); err != nil {
			return 0, err
		}
	}
	return added, tx.Commit()
}

const msgCols = `chat, id, part, ref, sender, from_me, ts, kind, text, reply_to, file, edited_ts, gone`

func scanMessage(row interface{ Scan(...any) error }) (*Message, error) {
	var m Message
	var fromMe, gone int
	var file string
	err := row.Scan(&m.Chat, &m.ID, &m.Part, &m.Ref, &m.Sender, &fromMe, &m.TS, &m.Kind, &m.Text, &m.ReplyTo, &file, &m.EditedTS, &gone)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	m.FromMe, m.Gone, m.File = fromMe != 0, gone != 0, decodeFile(file)
	return &m, nil
}

func (s *Store) withReactions(m *Message) (*Message, error) {
	if m == nil {
		return nil, nil
	}
	rows, err := s.db.Query(`SELECT sender, emoji, from_me, ts, ref FROM reactions WHERE chat = ? AND message = ? ORDER BY ts`, m.Chat, m.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var r Reaction
		var fromMe int
		if err := rows.Scan(&r.Sender, &r.Emoji, &fromMe, &r.TS, &r.Ref); err != nil {
			return nil, err
		}
		r.FromMe = fromMe != 0
		m.Reactions = append(m.Reactions, r)
	}
	return m, rows.Err()
}

// GetMessage returns one message part, or nil.
func (s *Store) GetMessage(chat, id, part string) (*Message, error) {
	m, err := scanMessage(s.db.QueryRow(`SELECT `+msgCols+` FROM messages WHERE chat = ? AND id = ? AND part = ?`, chat, id, part))
	if err != nil {
		return nil, err
	}
	return s.withReactions(m)
}

// MessageByRef returns the message with a bridge handle, or nil.
func (s *Store) MessageByRef(ref string) (*Message, error) {
	if ref == "" {
		return nil, nil
	}
	m, err := scanMessage(s.db.QueryRow(`SELECT `+msgCols+` FROM messages WHERE ref = ? LIMIT 1`, ref))
	if err != nil {
		return nil, err
	}
	return s.withReactions(m)
}

// LatestMessage returns a Chat's newest message, or nil.
func (s *Store) LatestMessage(chat string) (*Message, error) {
	return scanMessage(s.db.QueryRow(`SELECT `+msgCols+` FROM messages WHERE chat = ? ORDER BY ts DESC, id DESC LIMIT 1`, chat))
}

// UnreadAfter counts a Chat's messages from other people that are newer
// than ts and not removed.
func (s *Store) UnreadAfter(chat string, ts int64) (int, error) {
	var n int
	err := s.db.QueryRow(`SELECT COUNT(DISTINCT id) FROM messages WHERE chat = ? AND ts > ? AND from_me = 0 AND gone = 0`, chat, ts).Scan(&n)
	return n, err
}

// MessageCursor names the last message part of a page. The next page starts
// after it.
type MessageCursor struct {
	TS   int64  `json:"t"`
	ID   string `json:"i"`
	Part string `json:"p"`
}

// Page returns up to limit message parts of a Chat, newest first, with the
// parts of one message in part order. after is the last part of the page
// before, or nil to start at the newest. The part is in the cursor so that
// a message split across two pages loses none of its parts.
func (s *Store) Page(chat string, after *MessageCursor, limit int) ([]Message, error) {
	var rows *sql.Rows
	var err error
	if after == nil {
		rows, err = s.db.Query(`SELECT `+msgCols+` FROM messages WHERE chat = ?
			ORDER BY ts DESC, id DESC, part LIMIT ?`, chat, limit)
	} else {
		rows, err = s.db.Query(`SELECT `+msgCols+` FROM messages
			WHERE chat = ? AND (ts < ? OR (ts = ? AND id < ?) OR (ts = ? AND id = ? AND part > ?))
			ORDER BY ts DESC, id DESC, part LIMIT ?`, chat, after.TS, after.TS, after.ID, after.TS, after.ID, after.Part, limit)
	}
	if err != nil {
		return nil, err
	}
	var out []Message
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, *m)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		if _, err := s.withReactions(&out[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// EditMessage replaces the text of the message with a bridge handle.
func (s *Store) EditMessage(ref, text string, ts int64) error {
	_, err := s.db.Exec(`UPDATE messages SET text = ?, edited_ts = ? WHERE ref = ?`, text, ts, ref)
	return err
}

// MarkGone marks the message with a bridge handle as removed and drops its
// text and file.
func (s *Store) MarkGone(ref string) error {
	_, err := s.db.Exec(`UPDATE messages SET gone = 1, text = '', file = '' WHERE ref = ?`, ref)
	return err
}

// PutReaction stores a reaction, replacing the sender's earlier ones on the
// same message when single is set.
func (s *Store) PutReaction(chat, message string, r Reaction, single bool) error {
	if single {
		if _, err := s.db.Exec(`DELETE FROM reactions WHERE chat = ? AND message = ? AND sender = ?`, chat, message, r.Sender); err != nil {
			return err
		}
	}
	_, err := s.db.Exec(`INSERT OR REPLACE INTO reactions (chat, message, sender, emoji, ref, from_me, ts) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		chat, message, r.Sender, r.Emoji, r.Ref, b2i(r.FromMe), r.TS)
	return err
}

// RemoveReactionByRef removes a reaction by its bridge handle and returns
// the Chat and message it was on, or empty strings when there was none.
func (s *Store) RemoveReactionByRef(ref string) (chat, message string, err error) {
	if ref == "" {
		return "", "", nil
	}
	err = s.db.QueryRow(`SELECT chat, message FROM reactions WHERE ref = ? LIMIT 1`, ref).Scan(&chat, &message)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	_, err = s.db.Exec(`DELETE FROM reactions WHERE ref = ?`, ref)
	return chat, message, err
}

// SetContact records a person's name.
func (s *Store) SetContact(id, name string) error {
	_, err := s.db.Exec(`INSERT INTO contacts (id, name) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET name = excluded.name`, id, name)
	return err
}

// ContactName returns a person's name, or "".
func (s *Store) ContactName(id string) string {
	var name string
	s.db.QueryRow(`SELECT name FROM contacts WHERE id = ?`, id).Scan(&name)
	return name
}

// Counts returns how many Chats and messages are stored.
func (s *Store) Counts() (chats, messages int, err error) {
	if err = s.db.QueryRow(`SELECT COUNT(*) FROM chats`).Scan(&chats); err != nil {
		return
	}
	err = s.db.QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&messages)
	return
}

func scanWrite(row interface{ Scan(...any) error }) (*Write, error) {
	var w Write
	var result string
	err := row.Scan(&w.Key, &w.Method, &w.Chat, &w.State, &result, &w.StartedTS, &w.FinishedTS)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if result != "" {
		w.Result = json.RawMessage(result)
	}
	return &w, nil
}

// GetWrite returns the record of a request key, or nil when the key never started.
func (s *Store) GetWrite(key string) (*Write, error) {
	return scanWrite(s.db.QueryRow(`SELECT key, method, chat, state, result, started_ts, finished_ts FROM writes WHERE key = ?`, key))
}

// BeginWrite records a key as started. started is false when the key was
// already there, and the earlier record comes back.
func (s *Store) BeginWrite(key, method, chat string) (w *Write, started bool, err error) {
	now := time.Now().UnixMilli()
	res, err := s.db.Exec(`INSERT INTO writes (key, method, chat, state, started_ts) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
		key, method, chat, WriteStarted, now)
	if err != nil {
		return nil, false, err
	}
	n, _ := res.RowsAffected()
	w, err = s.GetWrite(key)
	if err != nil {
		return nil, false, err
	}
	if w == nil {
		return nil, false, errors.New("write record missing after insert")
	}
	return w, n == 1, nil
}

// FinishWrite records a started key's outcome.
func (s *Store) FinishWrite(key, state string, result any) error {
	var encoded string
	if result != nil {
		b, err := json.Marshal(result)
		if err != nil {
			return err
		}
		encoded = string(b)
	}
	res, err := s.db.Exec(`UPDATE writes SET state = ?, result = ?, finished_ts = ? WHERE key = ? AND state = ?`,
		state, encoded, time.Now().UnixMilli(), key, WriteStarted)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return errors.New("write was not in the started state")
	}
	return nil
}
