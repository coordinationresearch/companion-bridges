// Package store is the program's own record of one account's Chats and
// messages (messages.db), of the events it has sent (events.db) and of the
// write keys it has seen (writes.db).
package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// schema is the first layout of messages.db, as head 1ea3add made it. It
// never changes: a later layout is a step in migrations, so a folder made by
// any earlier version opens and keeps what it holds.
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
`

// migrations holds each change to the layout after the first one. Step n
// runs once, in one transaction, on a database whose user_version is n, and
// leaves it at n+1.
var migrations = []string{
	// 1: a Chat's members, and the part of a message a reaction is on. The
	// reactions table is rebuilt because the part joins its primary key. A
	// reaction from before has part '', which reads as "the Network did not
	// say", and so shows on the message's first part.
	`
CREATE TABLE members (
	chat TEXT NOT NULL,
	member TEXT NOT NULL,
	is_self INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (chat, member)
);
ALTER TABLE reactions RENAME TO reactions_before_parts;
CREATE TABLE reactions (
	chat TEXT NOT NULL,
	message TEXT NOT NULL,
	part TEXT NOT NULL DEFAULT '',
	sender TEXT NOT NULL,
	emoji TEXT NOT NULL,
	ref TEXT NOT NULL DEFAULT '',
	from_me INTEGER NOT NULL DEFAULT 0,
	ts INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (chat, message, part, sender, emoji)
);
INSERT INTO reactions (chat, message, sender, emoji, ref, from_me, ts)
	SELECT chat, message, sender, emoji, ref, from_me, ts FROM reactions_before_parts;
DROP TABLE reactions_before_parts;
CREATE INDEX reactions_ref ON reactions (ref);
`,
	// 2: a Chat's avatar, as the content URI the Network gave, and how far the
	// account has read it, from any of its devices. Added columns with
	// defaults keep the writes of binaries from before c4fa4f7 working, since
	// they name every column they write, and later binaries refuse the file.
	`
ALTER TABLE chats ADD COLUMN avatar TEXT NOT NULL DEFAULT '';
ALTER TABLE chats ADD COLUMN read_id TEXT NOT NULL DEFAULT '';
ALTER TABLE chats ADD COLUMN read_ts INTEGER NOT NULL DEFAULT 0;
`,
}

var errNewer = errors.New("messages.db was made by a newer version of the program")

// migrate brings a database made by any earlier version up to this one.
func migrate(db *sql.DB) error {
	var version int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	if version > len(migrations) {
		return errNewer
	}
	for ; version < len(migrations); version++ {
		tx, err := db.Begin()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(migrations[version]); err != nil {
			tx.Rollback()
			return err
		}
		if _, err := tx.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, version+1)); err != nil {
			tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return nil
}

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
	// Avatar is the Chat's picture as the Network's content URI. It never
	// leaves the program: file.get fetches it.
	Avatar string `json:"-"`
	// ReadID and ReadTS are the newest message the account has read, on any
	// of its devices, and that message's time.
	ReadID string `json:"-"`
	ReadTS int64  `json:"-"`
	// Channel is true for a channel, public or private, on a Network that
	// has channels besides groups (Slack). Elsewhere it is false and absent.
	Channel bool `json:"channel,omitempty"`
	// Left is true for a Chat the account left, read with the row by
	// ListChats with withLeft. Every other read leaves it false.
	Left bool `json:"-"`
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

// Reaction is one emoji on one message part. Part is the part the Network
// named. A part that is not stored, which is what a reaction from before
// parts were kept has, puts the reaction on the message's first part.
type Reaction struct {
	Sender string `json:"sender"`
	Emoji  string `json:"emoji"`
	FromMe bool   `json:"from_me"`
	TS     int64  `json:"ts"`
	Ref    string `json:"-"`
	Part   string `json:"-"`
}

// Member is one person in a Chat. ID is the Network's own user ID. Self
// marks the signed-in account, and a Chat holds at most one such member.
type Member struct {
	ID   string
	Self bool
}

// Message is one message part. Ref is the bridge's handle for it, which
// later edits, removals and reactions name.
type Message struct {
	Chat   string `json:"-"`
	ID     string `json:"id"`
	Part   string `json:"part,omitempty"`
	Ref    string `json:"-"`
	Sender string `json:"sender"`
	FromMe bool   `json:"from_me"`
	TS     int64  `json:"ts"`
	Kind   string `json:"kind"`
	Text   string `json:"text"`
	// HTML is the message's formatted text as the Network's connector
	// rendered it, beside Text, which stays the plain form. It is empty when
	// the connector gave no formatting, and for a removed message.
	HTML      string     `json:"html,omitempty"`
	ReplyTo   string     `json:"reply_to,omitempty"`
	File      *File      `json:"file,omitempty"`
	EditedTS  int64      `json:"edited_ts,omitempty"`
	Gone      bool       `json:"gone,omitempty"`
	Reactions []Reaction `json:"reactions,omitempty"`
	// MentionsMe is true for a message from someone else that mentions the
	// account, on a Network whose messages say so (Slack). It is kept for
	// the message, so every part of it carries it.
	MentionsMe bool `json:"mentions_me,omitempty"`
	// ThreadOnly is true for a reply in a thread that was not also sent to
	// the Chat itself, on a Network that has threads (Slack). Such a reply
	// counts toward neither the Chat's unread nor its unread mentions, as on
	// the Network. It is written with the message and never read back.
	ThreadOnly bool `json:"-"`
}

// Store is one account's messages.db.
type Store struct{ db *handle }

// Open opens or creates messages.db at path with mode 600.
func Open(path string) (*Store, error) {
	db, err := OpenDB(path)
	if err != nil {
		return nil, err
	}
	// A file from a newer layout is refused before anything is written to it.
	var version int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil || version > len(migrations) {
		db.Close()
		if err == nil {
			err = errNewer
		}
		return nil, err
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	if err := migrate(db); err != nil {
		db.Close()
		return nil, err
	}
	// Head c4fa4f7 could store members for a Chat with no row. They are
	// removed here and not in a migration step, so the layout's version stays
	// the same and that head still opens the folder.
	if _, err := db.Exec(`DELETE FROM members WHERE chat NOT IN (SELECT id FROM chats)`); err != nil {
		db.Close()
		return nil, err
	}
	// RenameContact finds a person's Chats by member. The index is made here
	// and not in a migration step for the same reason as above.
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS members_member ON members (member, chat)`); err != nil {
		db.Close()
		return nil, err
	}
	// created_chats holds the Chats a chats.create on the account gave
	// (MarkCreated). It is made here and not in a migration step for the same
	// reason: an earlier head opens the folder and never reads the table.
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS created_chats (chat TEXT PRIMARY KEY, ts INTEGER NOT NULL)`); err != nil {
		db.Close()
		return nil, err
	}
	// channels holds the Chats that are channels on a Network that has them
	// besides groups (Slack), mentions the messages that mention the account
	// and thread_replies the replies kept in their thread (MarkChannel,
	// Message.MentionsMe, Message.ThreadOnly). They are made here for the
	// same reason as created_chats.
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS channels (chat TEXT PRIMARY KEY);
		CREATE TABLE IF NOT EXISTS mentions (chat TEXT NOT NULL, message TEXT NOT NULL, PRIMARY KEY (chat, message));
		CREATE TABLE IF NOT EXISTS thread_replies (chat TEXT NOT NULL, message TEXT NOT NULL, PRIMARY KEY (chat, message))`); err != nil {
		db.Close()
		return nil, err
	}
	// left_chats holds the Chats the account left, or began to leave, through
	// chats.leave (MarkLeaving, MarkLeft). It is made here for the same
	// reason as created_chats: an earlier head opens the folder, never reads
	// the table, and lists a left Chat again, which is all it loses.
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS left_chats (chat TEXT PRIMARY KEY, state TEXT NOT NULL, ts INTEGER NOT NULL)`); err != nil {
		db.Close()
		return nil, err
	}
	// messages.html holds a message's formatted text (Message.HTML). It is
	// added here and not in a migration step for the same reason: an earlier
	// head names every column it writes, so it opens the file and leaves the
	// column at its default. That head's removals leave the column as it
	// was, so a removed part's is dropped here.
	if err := addHTMLColumn(db); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: &handle{db: db}}, nil
}

// addHTMLColumn adds messages.html when the file lacks it, and drops the
// formatted text of every removed part.
func addHTMLColumn(db *sql.DB) error {
	var has bool
	if err := db.QueryRow(`SELECT EXISTS (SELECT 1 FROM pragma_table_info('messages') WHERE name = 'html')`).Scan(&has); err != nil {
		return err
	}
	if !has {
		if _, err := db.Exec(`ALTER TABLE messages ADD COLUMN html TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	_, err := db.Exec(`UPDATE messages SET html = '' WHERE gone = 1 AND html != ''`)
	return err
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

// RenameChat names a Chat that is stored and reports whether it is. It never
// makes a Chat.
func (s *Store) RenameChat(id, name string) (bool, error) {
	return changed(s.db.Exec(`UPDATE chats SET name = ? WHERE id = ?`, name, id))
}

// SetChatAvatar records a stored Chat's picture and reports whether the
// Chat is stored. It never makes a Chat.
func (s *Store) SetChatAvatar(id, uri string) (bool, error) {
	return changed(s.db.Exec(`UPDATE chats SET avatar = ? WHERE id = ?`, uri, id))
}

// SetChatRead records that the account has read a Chat up to a message. A
// mark older than the one stored is ignored, so a late receipt never moves
// it back. It reports whether the mark moved.
func (s *Store) SetChatRead(id, message string, ts int64) (bool, error) {
	return changed(s.db.Exec(`UPDATE chats SET read_id = ?, read_ts = ? WHERE id = ? AND read_ts <= ? AND NOT (read_id = ? AND read_ts = ?)`,
		message, ts, id, ts, message, ts))
}

// SetChatUnread sets a Chat's unread count.
func (s *Store) SetChatUnread(id string, unread int) error {
	_, err := s.db.Exec(`UPDATE chats SET unread = ? WHERE id = ?`, unread, id)
	return err
}

// MutedForever is muted_until for a mute with no end: bridgev2's
// event.MutedForever in Unix milliseconds, which the stand-in stores when
// the Network reports such a mute.
const MutedForever int64 = 253402300799999

// SetChatMuted records until when a Chat is muted, in Unix milliseconds. A
// Chat the store doesn't hold is an error, so a mute is never taken with no
// row to hold it.
func (s *Store) SetChatMuted(id string, until int64) error {
	res, err := s.db.Exec(`UPDATE chats SET muted_until = ? WHERE id = ?`, until, id)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return errors.New("the Chat is not stored")
	}
	return nil
}

// TagPinned is the tag of a pinned Chat: bridgev2's favourite room tag,
// which each connector reads as its own pin, or its star where the Network
// has no pin.
const TagPinned = "m.favourite"

// SetChatTag records a Chat's one tag, such as TagPinned, or none when tag
// is empty. A Chat the store doesn't hold is an error, so a tag is never
// taken with no row to hold it.
func (s *Store) SetChatTag(id, tag string) error {
	res, err := s.db.Exec(`UPDATE chats SET tag = ? WHERE id = ?`, tag, id)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return errors.New("the Chat is not stored")
	}
	return nil
}

// DeleteChat removes a Chat and everything in it, its members included, in
// one transaction. The Chat's row goes with its members, so no member change
// can land between the two and leave members with no Chat.
func (s *Store) DeleteChat(id string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, q := range []string{`DELETE FROM chats WHERE id = ?`, `DELETE FROM members WHERE chat = ?`, `DELETE FROM reactions WHERE chat = ?`, `DELETE FROM messages WHERE chat = ?`, `DELETE FROM created_chats WHERE chat = ?`, `DELETE FROM channels WHERE chat = ?`, `DELETE FROM mentions WHERE chat = ?`, `DELETE FROM thread_replies WHERE chat = ?`, `DELETE FROM left_chats WHERE chat = ?`} {
		if _, err := tx.Exec(q, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// MarkCreated records that a chats.create on the account gave chat. Only
// the Session's CreateChat calls it, once the Network has made or found the
// Chat and the store holds it. Signing out removes the folder and the
// record with it, and DeleteChat, when the Network deletes the Chat, removes
// the record.
func (s *Store) MarkCreated(chat string, ts int64) error {
	_, err := s.db.Exec(`INSERT INTO created_chats (chat, ts) VALUES (?, ?) ON CONFLICT (chat) DO NOTHING`, chat, ts)
	return err
}

// IsCreated reports whether a chats.create on the account gave chat. A
// failed read answers false.
func (s *Store) IsCreated(chat string) bool {
	created, err := kept(s.db, memoKey{kind: memoCreated, id: chat}, func() (bool, error) {
		var n int
		err := s.db.QueryRow(`SELECT COUNT(*) FROM created_chats WHERE chat = ?`, chat).Scan(&n)
		return n > 0, err
	})
	return err == nil && created
}

// What a Chat's leave mark says (LeaveMark). The mark's whole life runs in
// the Chat's turn of the Session's queue, under its leave gate: made just
// before the Network is asked, confirmed, cleared or timed after its
// answer there, and dropped only by evidence from the Network newer than
// the mark's time (Return).
const (
	// LeaveNone: the account has not left the Chat through chats.leave.
	LeaveNone = ""
	// Leaving: a chats.leave reached the Network and its outcome is not
	// known. The Chat is still listed and takes writes, and a delete the
	// Network reports keeps its history.
	Leaving = "leaving"
	// Left: the Network took the leave, or reported the account out after
	// one began. The Chat is no longer listed, takes no write, and keeps its
	// history.
	Left = "left"
)

// MarkLeaving records that a chats.leave of chat is about to reach the
// Network, at ts in milliseconds, and reports whether this call made the
// mark. A Chat already marked, by an earlier leave whose answer was lost,
// keeps its mark, and only the leave that made a mark clears it
// (ClearLeaving).
func (s *Store) MarkLeaving(chat string, ts int64) (bool, error) {
	return changed(s.db.Exec(`INSERT INTO left_chats (chat, state, ts) VALUES (?, ?, ?) ON CONFLICT (chat) DO NOTHING`, chat, Leaving, ts))
}

// TouchLeaving moves a Leaving mark's time to ts, after a leave whose
// answer was lost: only evidence newer than the last try brings the Chat
// back (Return).
func (s *Store) TouchLeaving(chat string, ts int64) error {
	_, err := s.db.Exec(`UPDATE left_chats SET ts = ? WHERE chat = ? AND state = ?`, ts, chat, Leaving)
	return err
}

// ConfirmLeave records that the account is out of chat, at ts in
// milliseconds, the Network having taken a leave or reported it, and drops
// the account from the Chat's members, in one transaction. It returns the
// mark it found; a Chat with no mark is left as it is.
func (s *Store) ConfirmLeave(chat string, ts int64) (string, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return LeaveNone, err
	}
	defer tx.Rollback()
	var was string
	if err := tx.QueryRow(`SELECT state FROM left_chats WHERE chat = ?`, chat).Scan(&was); err == sql.ErrNoRows {
		return LeaveNone, nil
	} else if err != nil {
		return LeaveNone, err
	}
	if _, err := tx.Exec(`UPDATE left_chats SET state = ?, ts = ? WHERE chat = ? AND state != ?`, Left, ts, chat, Left); err != nil {
		return LeaveNone, err
	}
	if _, err := tx.Exec(`DELETE FROM members WHERE chat = ? AND is_self = 1`, chat); err != nil {
		return LeaveNone, err
	}
	return was, tx.Commit()
}

// ClearLeaving drops a leave mark that is still Leaving, as when the
// Network surely refused the leave that made it. A Left mark stays.
func (s *Store) ClearLeaving(chat string) error {
	_, err := s.db.Exec(`DELETE FROM left_chats WHERE chat = ? AND state = ?`, chat, Leaving)
	return err
}

// Return drops chat's leave mark when ts, the time of evidence from the
// Network that the account is in the Chat, is newer than the mark, and
// puts self back among its members, in one transaction. A zero ts is never
// a return. It returns the mark it dropped, or LeaveNone when it dropped
// none. self with no ID drops the mark and adds no member.
func (s *Store) Return(chat string, self Member, ts int64) (string, error) {
	if ts <= 0 {
		return LeaveNone, nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return LeaveNone, err
	}
	defer tx.Rollback()
	var was string
	var at int64
	if err := tx.QueryRow(`SELECT state, ts FROM left_chats WHERE chat = ?`, chat).Scan(&was, &at); err == sql.ErrNoRows {
		return LeaveNone, nil
	} else if err != nil {
		return LeaveNone, err
	}
	if ts <= at {
		return LeaveNone, nil
	}
	if _, err := tx.Exec(`DELETE FROM left_chats WHERE chat = ?`, chat); err != nil {
		return LeaveNone, err
	}
	if self.ID != "" {
		if _, err := tx.Exec(`DELETE FROM members WHERE chat = ? AND is_self = 1 AND member != ?`, chat, self.ID); err != nil {
			return LeaveNone, err
		}
		if _, err := tx.Exec(`INSERT INTO members (chat, member, is_self) SELECT ?1, ?2, 1 WHERE `+chatExists+`
			ON CONFLICT (chat, member) DO UPDATE SET is_self = 1`, chat, self.ID); err != nil {
			return LeaveNone, err
		}
	}
	return was, tx.Commit()
}

type leaveMark struct {
	state string
	ts    int64
}

// LeaveMark is chat's leave mark, LeaveNone, Leaving or Left, and its time
// in milliseconds, or the error that kept it from being read.
func (s *Store) LeaveMark(chat string) (string, int64, error) {
	m, err := kept(s.db, memoKey{kind: memoLeave, id: chat}, func() (leaveMark, error) {
		var m leaveMark
		err := s.db.QueryRow(`SELECT state, ts FROM left_chats WHERE chat = ?`, chat).Scan(&m.state, &m.ts)
		if err == sql.ErrNoRows {
			return leaveMark{state: LeaveNone}, nil
		}
		return m, err
	})
	return m.state, m.ts, err
}

// LeaveState is LeaveMark's state for what only shows a Chat: a failed read
// answers LeaveNone. A check that refuses a write or keeps history uses
// MayHaveLeft or LeaveMark instead.
func (s *Store) LeaveState(chat string) string {
	state, _, err := s.LeaveMark(chat)
	if err != nil {
		return LeaveNone
	}
	return state
}

// MayHaveLeft reports whether chat is marked left, or its mark could not be
// read: a write's gate refuses either.
func (s *Store) MayHaveLeft(chat string) bool {
	state, _, err := s.LeaveMark(chat)
	return err != nil || state == Left
}

const chatCols = `id, receiver, name, kind, unread, last_ts, muted_until, tag, avatar, read_id, read_ts`

// chatRead is what a read of a Chat selects: its columns, and whether it is
// a channel.
const chatRead = chatCols + `, EXISTS (SELECT 1 FROM channels WHERE channels.chat = chats.id)`

func scanChat(row interface{ Scan(...any) error }) (*Chat, error) {
	var c Chat
	err := row.Scan(&c.ID, &c.Receiver, &c.Name, &c.Kind, &c.Unread, &c.LastTS, &c.MutedUntil, &c.Tag, &c.Avatar, &c.ReadID, &c.ReadTS, &c.Channel)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &c, err
}

// GetChat returns a Chat, or nil when there is none.
func (s *Store) GetChat(id string) (*Chat, error) {
	c, err := kept(s.db, memoKey{kind: memoChat, id: id}, func() (*Chat, error) {
		return scanChat(s.db.QueryRow(`SELECT `+chatRead+` FROM chats WHERE id = ?`, id))
	})
	return c.copied(), err
}

// ChatCursor names the last Chat of a page. The next page starts after it.
type ChatCursor struct {
	TS int64  `json:"t"`
	ID string `json:"i"`
}

// notLeft keeps a Chat the account left (Left) out of a list.
const notLeft = `NOT EXISTS (SELECT 1 FROM left_chats l WHERE l.chat = chats.id AND l.state = '` + Left + `')`

// ListChats returns Chats, newest first and by ID among Chats with the same
// last_ts, which is 0 for every Chat with no message yet. after is the last
// Chat of the page before, or nil to start at the newest. A Chat the account
// left is listed only with withLeft; one marked leaving always is.
func (s *Store) ListChats(after *ChatCursor, limit int, withLeft bool) ([]Chat, error) {
	// Each row reads its own mark, so a mark that can't be read fails the
	// list rather than giving a left Chat as one the account is in.
	cols, where := chatRead+`, NOT `+notLeft, notLeft
	if withLeft {
		where = "1"
	}
	var rows *sql.Rows
	var err error
	if after == nil {
		rows, err = s.db.Query(`SELECT `+cols+` FROM chats WHERE `+where+` ORDER BY last_ts DESC, id LIMIT ?`, limit)
	} else {
		rows, err = s.db.Query(`SELECT `+cols+` FROM chats WHERE (last_ts < ? OR (last_ts = ? AND id > ?)) AND `+where+`
			ORDER BY last_ts DESC, id LIMIT ?`, after.TS, after.TS, after.ID, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Chat
	for rows.Next() {
		var c Chat
		if err := rows.Scan(&c.ID, &c.Receiver, &c.Name, &c.Kind, &c.Unread, &c.LastTS, &c.MutedUntil, &c.Tag, &c.Avatar, &c.ReadID, &c.ReadTS, &c.Channel, &c.Left); err != nil {
			return nil, err
		}
		out = append(out, c)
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
// parts were new. With countUnread, each new message from someone else adds
// one to the Chat's unread count, once for all its parts, unless it is a
// reply kept in its thread.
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
		res, err := tx.Exec(`INSERT INTO messages (chat, id, part, ref, sender, from_me, ts, kind, text, reply_to, file, edited_ts, html)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
			m.Chat, m.ID, m.Part, m.Ref, m.Sender, b2i(m.FromMe), m.TS, m.Kind, m.Text, m.ReplyTo, encodeFile(m.File), m.EditedTS, m.HTML)
		if err != nil {
			return 0, err
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			continue
		}
		added++
		// A message's later part is not one more unread message: the
		// count agrees with UnreadAfter, which counts each message once.
		var parts int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM messages WHERE chat = ? AND id = ?`, m.Chat, m.ID).Scan(&parts); err != nil {
			return 0, err
		}
		if m.MentionsMe {
			if _, err := tx.Exec(`INSERT INTO mentions (chat, message) VALUES (?, ?) ON CONFLICT DO NOTHING`, m.Chat, m.ID); err != nil {
				return 0, err
			}
		}
		if m.ThreadOnly {
			if _, err := tx.Exec(`INSERT INTO thread_replies (chat, message) VALUES (?, ?) ON CONFLICT DO NOTHING`, m.Chat, m.ID); err != nil {
				return 0, err
			}
		}
		unread := 0
		if countUnread && !m.FromMe && !m.ThreadOnly && parts == 1 {
			unread = 1
		}
		if _, err := tx.Exec(`UPDATE chats SET last_ts = MAX(last_ts, ?), unread = unread + ? WHERE id = ?`, m.TS, unread, m.Chat); err != nil {
			return 0, err
		}
	}
	return added, tx.Commit()
}

const msgCols = `chat, id, part, ref, sender, from_me, ts, kind, text, reply_to, file, edited_ts, gone, html`

// msgRead is what a read of a message part selects: its columns, and
// whether the message mentions the account.
const msgRead = msgCols + `, EXISTS (SELECT 1 FROM mentions WHERE mentions.chat = messages.chat AND mentions.message = messages.id)`

func scanMessage(row interface{ Scan(...any) error }) (*Message, error) {
	var m Message
	var fromMe, gone int
	var file string
	err := row.Scan(&m.Chat, &m.ID, &m.Part, &m.Ref, &m.Sender, &fromMe, &m.TS, &m.Kind, &m.Text, &m.ReplyTo, &file, &m.EditedTS, &gone, &m.HTML, &m.MentionsMe)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	m.FromMe, m.Gone, m.File = fromMe != 0, gone != 0, decodeFile(file)
	return &m, nil
}

// firstPart is the part of a message that carries the reactions whose own
// part is not stored: the lowest part ID, which is the one bridgev2 picks
// when the Network names none.
const firstPart = `(SELECT MIN(part) FROM messages WHERE chat = ?1 AND id = ?2)`

// withReactions adds the reactions that are on this part of the message. A
// reaction whose part is not among the message's stored parts shows on the
// first part only, so a split message never shows one reaction twice.
func (s *Store) withReactions(m *Message) (*Message, error) {
	if m == nil {
		return nil, nil
	}
	rows, err := s.db.Query(`SELECT sender, emoji, from_me, ts, ref, part FROM reactions r WHERE chat = ?1 AND message = ?2
		AND (part = ?3 OR (?3 = `+firstPart+` AND NOT EXISTS
			(SELECT 1 FROM messages WHERE chat = ?1 AND id = ?2 AND part = r.part)))
		ORDER BY ts`, m.Chat, m.ID, m.Part)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var r Reaction
		var fromMe int
		if err := rows.Scan(&r.Sender, &r.Emoji, &fromMe, &r.TS, &r.Ref, &r.Part); err != nil {
			return nil, err
		}
		r.FromMe = fromMe != 0
		m.Reactions = append(m.Reactions, r)
	}
	return m, rows.Err()
}

// ReactionPart returns the part of a message that shows a reaction said to
// be on part: that part when it is stored, and the first part otherwise.
func (s *Store) ReactionPart(chat, message, part string) string {
	var out sql.NullString
	s.db.QueryRow(`SELECT CASE WHEN EXISTS (SELECT 1 FROM messages WHERE chat = ?1 AND id = ?2 AND part = ?3)
		THEN ?3 ELSE `+firstPart+` END`, chat, message, part).Scan(&out)
	return out.String
}

// GetMessage returns one message part, or nil.
func (s *Store) GetMessage(chat, id, part string) (*Message, error) {
	m, err := scanMessage(s.db.QueryRow(`SELECT `+msgRead+` FROM messages WHERE chat = ? AND id = ? AND part = ?`, chat, id, part))
	if err != nil {
		return nil, err
	}
	return s.withReactions(m)
}

// FirstPart returns the first part of a message, the one with the lowest
// part ID, or nil.
func (s *Store) FirstPart(chat, id string) (*Message, error) {
	m, err := scanMessage(s.db.QueryRow(`SELECT `+msgRead+` FROM messages WHERE chat = ? AND id = ? ORDER BY part LIMIT 1`, chat, id))
	if err != nil {
		return nil, err
	}
	return s.withReactions(m)
}

// RemoveOwnReactions removes the account's own reactions on a message.
func (s *Store) RemoveOwnReactions(chat, message string) error {
	_, err := s.db.Exec(`DELETE FROM reactions WHERE chat = ? AND message = ? AND from_me = 1`, chat, message)
	return err
}

// MessageByRef returns the message with a bridge handle, or nil.
func (s *Store) MessageByRef(ref string) (*Message, error) {
	if ref == "" {
		return nil, nil
	}
	m, err := scanMessage(s.db.QueryRow(`SELECT `+msgRead+` FROM messages WHERE ref = ? LIMIT 1`, ref))
	if err != nil {
		return nil, err
	}
	return s.withReactions(m)
}

// NewestMessage returns the first part of a Chat's newest message, the one
// Page lists first, or nil. A removed message still counts: it is the
// newest thing that happened in the Chat.
func (s *Store) NewestMessage(chat string) (*Message, error) {
	m, err := kept(s.db, memoKey{kind: memoNewest, id: chat}, func() (*Message, error) {
		return scanMessage(s.db.QueryRow(`SELECT `+msgRead+` FROM messages WHERE chat = ? ORDER BY ts DESC, id DESC, part LIMIT 1`, chat))
	})
	return m.copied(), err
}

// LatestMessage returns a Chat's newest message, or nil.
func (s *Store) LatestMessage(chat string) (*Message, error) {
	return scanMessage(s.db.QueryRow(`SELECT `+msgRead+` FROM messages WHERE chat = ? ORDER BY ts DESC, id DESC LIMIT 1`, chat))
}

// UnreadMentions counts a Chat's unread messages that mention the account:
// among its messages from other people newer than how far the account has
// read and not removed, the newest ones, as many as its unread count, that
// mention it. Each message counts once however many parts it has, as in
// UnreadAfter. The unread count bounds it because history can arrive read
// with no read point: those mentions are older than the unread messages.
// A reply kept in its thread is not unread, as in UnreadAfter. A Chat with
// nothing unread costs no read of its messages.
func (s *Store) UnreadMentions(chat string) (int, error) {
	return kept(s.db, memoKey{kind: memoMentions, id: chat}, func() (int, error) {
		var n int
		err := s.db.QueryRow(`SELECT COUNT(*) FROM (
			SELECT id, MAX(ts) AS ts FROM messages
			WHERE chat = ?1 AND from_me = 0 AND gone = 0
				AND (SELECT unread FROM chats WHERE id = ?1) > 0
				AND NOT EXISTS (SELECT 1 FROM thread_replies t WHERE t.chat = ?1 AND t.message = messages.id)
				AND ts > COALESCE((SELECT read_ts FROM chats WHERE id = ?1), 0)
			GROUP BY id ORDER BY ts DESC, id DESC LIMIT COALESCE((SELECT unread FROM chats WHERE id = ?1), 0)
		) u
		WHERE EXISTS (SELECT 1 FROM mentions WHERE chat = ?1 AND message = u.id)`, chat).Scan(&n)
		return n, err
	})
}

// MarkChannel records whether a stored Chat is a channel, on a Network that
// has channels besides groups. It never makes a Chat.
func (s *Store) MarkChannel(chat string, channel bool) error {
	if !channel {
		_, err := s.db.Exec(`DELETE FROM channels WHERE chat = ?`, chat)
		return err
	}
	_, err := s.db.Exec(`INSERT INTO channels (chat) SELECT id FROM chats WHERE id = ? ON CONFLICT DO NOTHING`, chat)
	return err
}

// UnreadAfter counts a Chat's messages from other people that are newer
// than ts and not removed. A reply kept in its thread is not counted: on
// Slack only a read of the thread reads it, and a thread read never moves
// the Chat's read point.
func (s *Store) UnreadAfter(chat string, ts int64) (int, error) {
	var n int
	err := s.db.QueryRow(`SELECT COUNT(DISTINCT id) FROM messages WHERE chat = ?1 AND ts > ?2 AND from_me = 0 AND gone = 0
		AND NOT EXISTS (SELECT 1 FROM thread_replies t WHERE t.chat = ?1 AND t.message = messages.id)`, chat, ts).Scan(&n)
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
		rows, err = s.db.Query(`SELECT `+msgRead+` FROM messages WHERE chat = ?
			ORDER BY ts DESC, id DESC, part LIMIT ?`, chat, limit)
	} else {
		rows, err = s.db.Query(`SELECT `+msgRead+` FROM messages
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

// SetMentionsMe records whether a stored message mentions the account, as
// an edit of it says.
func (s *Store) SetMentionsMe(chat, id string, mentions bool) error {
	if !mentions {
		_, err := s.db.Exec(`DELETE FROM mentions WHERE chat = ? AND message = ?`, chat, id)
		return err
	}
	_, err := s.db.Exec(`INSERT INTO mentions (chat, message) VALUES (?, ?) ON CONFLICT DO NOTHING`, chat, id)
	return err
}

// EditMessageByID replaces the text of one message part, which then has no
// formatted text.
func (s *Store) EditMessageByID(chat, id, part, text string, ts int64) error {
	_, err := s.db.Exec(`UPDATE messages SET text = ?, html = '', edited_ts = ? WHERE chat = ? AND id = ? AND part = ?`, text, ts, chat, id, part)
	return err
}

// EditLiveMessageByID replaces the text and the formatted text (html, empty
// when the edit has none) of a part that is not removed: a removed part
// keeps its dropped text. It reports whether a part changed.
func (s *Store) EditLiveMessageByID(chat, id, part, text, html string, ts int64) (bool, error) {
	res, err := s.db.Exec(`UPDATE messages SET text = ?, html = ?, edited_ts = ? WHERE chat = ? AND id = ? AND part = ? AND gone = 0`, text, html, ts, chat, id, part)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// RestorePart puts back a removed part of a message whose other parts are
// still there, as an edit that adds again a part an earlier edit took away
// does: the part takes m's handle, kind, text, formatted text and file, and
// the edit's time.
// A part of a message removed whole stays removed. It reports whether a
// part came back.
func (s *Store) RestorePart(m Message, editedTS int64) (bool, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	res, err := tx.Exec(`UPDATE messages SET ref = ?, kind = ?, text = ?, html = ?, file = ?, edited_ts = ?, gone = 0
		WHERE chat = ? AND id = ? AND part = ? AND gone = 1
		AND EXISTS (SELECT 1 FROM messages o WHERE o.chat = ? AND o.id = ? AND o.part <> ? AND o.gone = 0)`,
		m.Ref, m.Kind, m.Text, m.HTML, encodeFile(m.File), editedTS, m.Chat, m.ID, m.Part, m.Chat, m.ID, m.Part)
	if err != nil {
		return false, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return false, nil
	}
	if m.MentionsMe {
		if _, err := tx.Exec(`INSERT INTO mentions (chat, message) VALUES (?, ?) ON CONFLICT DO NOTHING`, m.Chat, m.ID); err != nil {
			return false, err
		}
	}
	return true, tx.Commit()
}

// MarkGone marks the message with a bridge handle as removed and drops its
// text, formatted text and file.
func (s *Store) MarkGone(ref string) error {
	_, err := s.db.Exec(`UPDATE messages SET gone = 1, text = '', html = '', file = '' WHERE ref = ?`, ref)
	return err
}

// MarkGoneByID marks every part of a message as removed and drops their
// text and files, as MarkGone does for one part, and returns the parts it
// marked, in order: those that were not removed already.
func (s *Store) MarkGoneByID(chat, id string) ([]string, error) {
	rows, err := s.db.Query(`UPDATE messages SET gone = 1, text = '', html = '', file = '' WHERE chat = ? AND id = ? AND gone = 0 RETURNING part`, chat, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var parts []string
	for rows.Next() {
		var part string
		if err := rows.Scan(&part); err != nil {
			return nil, err
		}
		parts = append(parts, part)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.Sort(parts)
	return parts, nil
}

// PutReaction stores a reaction on the part r.Part names, replacing the
// sender's earlier ones on the same message when single is set.
func (s *Store) PutReaction(chat, message string, r Reaction, single bool) error {
	if single {
		if _, err := s.db.Exec(`DELETE FROM reactions WHERE chat = ? AND message = ? AND sender = ?`, chat, message, r.Sender); err != nil {
			return err
		}
	}
	_, err := s.db.Exec(`INSERT OR REPLACE INTO reactions (chat, message, part, sender, emoji, ref, from_me, ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		chat, message, r.Part, r.Sender, r.Emoji, r.Ref, b2i(r.FromMe), r.TS)
	return err
}

// RemoveReactionByRef removes a reaction by its bridge handle and returns
// the Chat, message and part it was on, or empty strings when there was none.
func (s *Store) RemoveReactionByRef(ref string) (chat, message, part string, err error) {
	if ref == "" {
		return "", "", "", nil
	}
	err = s.db.QueryRow(`SELECT chat, message, part FROM reactions WHERE ref = ? LIMIT 1`, ref).Scan(&chat, &message, &part)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", "", nil
	}
	if err != nil {
		return "", "", "", err
	}
	_, err = s.db.Exec(`DELETE FROM reactions WHERE ref = ?`, ref)
	return chat, message, part, err
}

// OwnReactionsWithoutRef lists the account's own reactions on a message
// that the store kept with no bridge handle, as it did before it recorded
// them.
func (s *Store) OwnReactionsWithoutRef(chat, message string) ([]Reaction, error) {
	rows, err := s.db.Query(`SELECT sender, emoji, from_me, ts, ref, part FROM reactions
		WHERE chat = ? AND message = ? AND from_me = 1 AND ref = '' ORDER BY ts`, chat, message)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Reaction
	for rows.Next() {
		var r Reaction
		var fromMe int
		if err := rows.Scan(&r.Sender, &r.Emoji, &fromMe, &r.TS, &r.Ref, &r.Part); err != nil {
			return nil, err
		}
		r.FromMe = fromMe != 0
		out = append(out, r)
	}
	return out, rows.Err()
}

// SetReactionRef gives a stored reaction, named as OwnReactionsWithoutRef
// lists it, its bridge handle.
func (s *Store) SetReactionRef(chat, message string, r Reaction, ref string) error {
	_, err := s.db.Exec(`UPDATE reactions SET ref = ? WHERE chat = ? AND message = ? AND part = ? AND sender = ? AND emoji = ?`,
		ref, chat, message, r.Part, r.Sender, r.Emoji)
	return err
}

// ---------- members ----------

// Members lists a Chat's members by ID, with the account itself last.
func (s *Store) Members(chat string) ([]Member, error) {
	out, err := kept(s.db, memoKey{kind: memoMembers, id: chat}, func() ([]Member, error) { return s.readMembers(chat) })
	return slices.Clone(out), err
}

func (s *Store) readMembers(chat string) ([]Member, error) {
	rows, err := s.db.Query(`SELECT member, is_self FROM members WHERE chat = ? ORDER BY is_self, member`, chat)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Member
	for rows.Next() {
		var m Member
		var self int
		if err := rows.Scan(&m.ID, &self); err != nil {
			return nil, err
		}
		m.Self = self != 0
		out = append(out, m)
	}
	return out, rows.Err()
}

// MemberNames returns up to limit names of a Chat's members other than the
// account itself, in the order Members lists them. A member with no name is
// left out: a name is never made from an ID.
func (s *Store) MemberNames(chat string, limit int) ([]string, error) {
	out, err := kept(s.db, memoKey{kind: memoMemberNames, id: chat, n: limit}, func() ([]string, error) { return s.readMemberNames(chat, limit) })
	return slices.Clone(out), err
}

func (s *Store) readMemberNames(chat string, limit int) ([]string, error) {
	rows, err := s.db.Query(`SELECT c.name FROM members m JOIN contacts c ON c.id = m.member
		WHERE m.chat = ? AND m.is_self = 0 AND c.name != '' ORDER BY m.member LIMIT ?`, chat, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

// MemberCount returns how many members a Chat has stored.
func (s *Store) MemberCount(chat string) (int, error) {
	return kept(s.db, memoKey{kind: memoMemberCount, id: chat}, func() (int, error) {
		var n int
		err := s.db.QueryRow(`SELECT COUNT(*) FROM members WHERE chat = ?`, chat).Scan(&n)
		return n, err
	})
}

func putMember(tx *writeTx, chat string, m Member) error {
	if m.Self {
		// One row for the account itself, whichever of its IDs came last.
		if _, err := tx.Exec(`DELETE FROM members WHERE chat = ? AND is_self = 1 AND member != ?`, chat, m.ID); err != nil {
			return err
		}
	}
	_, err := tx.Exec(`INSERT INTO members (chat, member, is_self) VALUES (?, ?, ?)
		ON CONFLICT (chat, member) DO UPDATE SET is_self = excluded.is_self`, chat, m.ID, b2i(m.Self))
	return err
}

func sameMembers(a, b []Member) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// SetMembers replaces a Chat's member list and reports whether it changed.
// A Chat that is not stored gets no members. It reads the whole list twice, which is right for a list that arrives
// whole, once, with a new Chat. A single member goes through AddMember or
// RemoveMember.
func (s *Store) SetMembers(chat string, members []Member) (bool, error) {
	before, err := s.Members(chat)
	if err != nil {
		return false, err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var stored bool
	if err := tx.QueryRow(`SELECT `+chatExists, chat).Scan(&stored); err != nil || !stored {
		return false, err
	}
	if _, err := tx.Exec(`DELETE FROM members WHERE chat = ?`, chat); err != nil {
		return false, err
	}
	for _, m := range members {
		if err := putMember(tx, chat, m); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	after, err := s.Members(chat)
	return !sameMembers(before, after), err
}

// changed reports whether a statement wrote any row.
func changed(res sql.Result, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// chatExists is true when the Chat that parameter 1 names has a row. Members
// are only ever written for such a Chat: a member change that the Network
// reports for a Chat that was deleted, or never made, writes nothing.
const chatExists = `EXISTS (SELECT 1 FROM chats WHERE id = ?1)`

// AddMember adds one member to a Chat and reports whether the list changed.
// It never reads the list: one statement writes the row and its result says
// whether anything changed, so a group's members cost the same each however
// many there are. A member who is already there writes nothing, and so does
// a member of a Chat that is not stored.
//
// A person's ID that the Chat holds as the account itself stays the account.
func (s *Store) AddMember(chat string, m Member) (bool, error) {
	if !m.Self {
		return changed(s.db.Exec(`INSERT INTO members (chat, member, is_self) SELECT ?1, ?2, 0 WHERE `+chatExists+`
			ON CONFLICT (chat, member) DO NOTHING`, chat, m.ID))
	}
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	wrote, err := changed(tx.Exec(`INSERT INTO members (chat, member, is_self) SELECT ?1, ?2, 1 WHERE `+chatExists+`
		ON CONFLICT (chat, member) DO UPDATE SET is_self = 1 WHERE is_self = 0`, chat, m.ID))
	if err != nil || !wrote {
		// The account is already there under this ID, which a resync of the
		// Chat reports again and again.
		return false, err
	}
	// One row for the account itself, whichever of its IDs came last.
	if _, err := tx.Exec(`DELETE FROM members WHERE chat = ? AND is_self = 1 AND member != ?`, chat, m.ID); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// RemoveMember takes one member out of a Chat and reports whether the list
// changed, from the one statement's result. The account itself is found by
// its mark, not its ID, and another person only by an ID that is not the
// account's.
func (s *Store) RemoveMember(chat string, m Member) (bool, error) {
	if m.Self {
		return changed(s.db.Exec(`DELETE FROM members WHERE chat = ? AND is_self = 1`, chat))
	}
	return changed(s.db.Exec(`DELETE FROM members WHERE chat = ? AND member = ? AND is_self = 0`, chat, m.ID))
}

// ChatsWithoutMembers lists the Chats of one kind that have no member stored.
func (s *Store) ChatsWithoutMembers(kind string) ([]Chat, error) {
	rows, err := s.db.Query(`SELECT `+chatRead+` FROM chats WHERE kind = ? AND NOT EXISTS (SELECT 1 FROM members WHERE chat = chats.id)`, kind)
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

// SetContact records a person's name.
func (s *Store) SetContact(id, name string) error {
	_, err := s.db.Exec(`INSERT INTO contacts (id, name) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET name = excluded.name`, id, name)
	return err
}

// memberChats lists the Chats a person is a member of, through members_member.
const memberChats = `SELECT DISTINCT chat FROM members WHERE member = ? ORDER BY chat`

// IsMember reports whether user, a Network user ID, is a member other than
// the account itself of any stored Chat. It is one lookup through
// members_member, however many Chats the store holds.
func (s *Store) IsMember(user string) (bool, error) {
	var one int
	switch err := s.db.QueryRow(`SELECT 1 FROM members WHERE member = ? AND is_self = 0 LIMIT 1`, user).Scan(&one); {
	case err == sql.ErrNoRows:
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

// RenameContact records a person's name and, when it changed, returns the
// stored Chats the person is a member of, whose answers carry the name: a
// one-to-one Chat the Network did not name takes it as its own. A name that
// is the same as before returns none.
func (s *Store) RenameContact(id, name string) ([]string, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var before string
	switch err := tx.QueryRow(`SELECT name FROM contacts WHERE id = ?`, id).Scan(&before); {
	case err == sql.ErrNoRows:
	case err != nil:
		return nil, err
	case before == name:
		return nil, nil
	}
	if _, err := tx.Exec(`INSERT INTO contacts (id, name) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET name = excluded.name`, id, name); err != nil {
		return nil, err
	}
	// A person first stored with no name changes nothing an answer carries.
	if before == name {
		return nil, tx.Commit()
	}
	rows, err := tx.Query(memberChats, id)
	if err != nil {
		return nil, err
	}
	var chats []string
	for rows.Next() {
		var chat string
		if err := rows.Scan(&chat); err != nil {
			rows.Close()
			return nil, err
		}
		chats = append(chats, chat)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Chats are told only of a name that is stored.
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return chats, nil
}

// ContactName returns a person's name, or "".
func (s *Store) ContactName(id string) string {
	name, _ := kept(s.db, memoKey{kind: memoContact, id: id}, func() (string, error) {
		var name string
		err := s.db.QueryRow(`SELECT name FROM contacts WHERE id = ?`, id).Scan(&name)
		if errors.Is(err, sql.ErrNoRows) {
			err = nil
		}
		return name, err
	})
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

// IsSender reports whether user sent a message stored in the Chat, removed
// or not.
func (s *Store) IsSender(chat, user string) (bool, error) {
	var ok bool
	err := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM messages WHERE chat = ? AND sender = ?)`, chat, user).Scan(&ok)
	return ok, err
}

// HasReactionKey reports whether a reaction with this emoji key is stored on
// any message in the Chat.
func (s *Store) HasReactionKey(chat, emoji string) (bool, error) {
	var ok bool
	err := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM reactions WHERE chat = ? AND emoji = ?)`, chat, emoji).Scan(&ok)
	return ok, err
}
