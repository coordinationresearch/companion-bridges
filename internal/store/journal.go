package store

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// JournalKeep is how many events the journal holds for replay.
const JournalKeep = 20000

// Journal is events.db: every event the program has sent, numbered by a seq
// that only grows, across restarts too.
type Journal struct {
	mu       sync.Mutex
	db       *sql.DB
	appends  int
	instance string
}

// OpenJournal opens or creates events.db at path with mode 600.
func OpenJournal(path string) (*Journal, error) {
	db, err := OpenDB(path)
	if err != nil {
		return nil, err
	}
	// AUTOINCREMENT keeps a seq from ever being handed out twice, even after
	// old rows are trimmed.
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS events (
		seq INTEGER PRIMARY KEY AUTOINCREMENT,
		event TEXT NOT NULL,
		network TEXT NOT NULL,
		account TEXT NOT NULL,
		at INTEGER NOT NULL,
		data TEXT NOT NULL
	)`)
	if err != nil {
		db.Close()
		return nil, err
	}
	// The instance ID is made once, with the file. A reader that sees it
	// change knows events.db was made new, so every seq it holds is from
	// another journal and a low seq does not mean a quiet one.
	fresh := make([]byte, 16)
	if _, err := rand.Read(fresh); err != nil {
		db.Close()
		return nil, err
	}
	var instance string
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS journal (id INTEGER PRIMARY KEY CHECK (id = 1), instance TEXT NOT NULL)`)
	if err == nil {
		_, err = db.Exec(`INSERT INTO journal (id, instance) VALUES (1, ?) ON CONFLICT DO NOTHING`, hex.EncodeToString(fresh))
	}
	if err == nil {
		err = db.QueryRow(`SELECT instance FROM journal WHERE id = 1`).Scan(&instance)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	// cut is the newest seq that Forget removed. A reader behind it lost an
	// event, so Since tells it to read state afresh.
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS cut (id INTEGER PRIMARY KEY CHECK (id = 1), seq INTEGER NOT NULL)`); err != nil {
		db.Close()
		return nil, err
	}
	return &Journal{db: db, instance: instance}, nil
}

// Forget removes every event of one account, so what they held cannot be
// replayed, and records the newest seq it removed. The rows are zeroed as
// they go (secure_delete), the file is then rebuilt (VACUUM), which drops
// every free page, those an earlier binary's trims left holding text among
// them, and the write-ahead log is emptied. So the text leaves the files
// too. It runs under the journal's lock, between two events.
func (j *Journal) Forget(network, account string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.forget(network, account); err != nil {
		return err
	}
	if _, err := j.db.Exec(`VACUUM`); err != nil {
		return err
	}
	_, err := j.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
	return err
}

func (j *Journal) forget(network, account string) error {
	tx, err := j.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var newest sql.NullInt64
	if err := tx.QueryRow(`SELECT MAX(seq) FROM events WHERE network = ? AND account = ?`, network, account).Scan(&newest); err != nil {
		return err
	}
	if !newest.Valid {
		return nil
	}
	if _, err := tx.Exec(`DELETE FROM events WHERE network = ? AND account = ?`, network, account); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO cut (id, seq) VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET seq = MAX(seq, excluded.seq)`, newest.Int64); err != nil {
		return err
	}
	return tx.Commit()
}

// Instance names this events.db. It stays the same across restarts and
// changes only when the file is made new.
func (j *Journal) Instance() string { return j.instance }

// Close closes the database.
func (j *Journal) Close() error { return j.db.Close() }

// Append stores one event and calls deliver with it while holding the
// journal's lock, so events leave in seq order.
func (j *Journal) Append(event, network, account string, data any, deliver func(protocol.Event)) (protocol.Event, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return protocol.Event{}, err
	}
	if data == nil {
		raw = []byte("{}")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	ev := protocol.Event{Event: event, Network: network, Account: account, At: time.Now().UnixMilli(), Data: raw}
	res, err := j.db.Exec(`INSERT INTO events (event, network, account, at, data) VALUES (?, ?, ?, ?, ?)`, event, network, account, ev.At, string(raw))
	if err != nil {
		return protocol.Event{}, err
	}
	ev.Seq, _ = res.LastInsertId()
	j.appends++
	if j.appends%500 == 0 {
		j.db.Exec(`DELETE FROM events WHERE seq <= ?`, ev.Seq-JournalKeep)
	}
	if deliver != nil {
		deliver(ev)
	}
	return ev, nil
}

// Latest returns the newest seq, or 0. Every event up to it has been
// delivered, because Append delivers under the same lock.
func (j *Journal) Latest() (int64, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.latest()
}

func (j *Journal) latest() (int64, error) {
	var seq sql.NullInt64
	err := j.db.QueryRow(`SELECT seq FROM sqlite_sequence WHERE name = 'events'`).Scan(&seq)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return seq.Int64, err
}

// Since returns up to limit events after seq, oldest first, and the newest
// seq there is. gap is true when events after seq have been trimmed or
// removed by Forget, or seq is above the newest, so the caller must read
// state afresh.
//
// It reads under the journal's lock. The events, latest and gap are then
// one moment's view, and every event counted in latest has been delivered.
func (j *Journal) Since(seq int64, limit int) (events []protocol.Event, latest int64, gap bool, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	events, gap, err = j.since(seq, limit)
	if err != nil {
		return nil, 0, false, err
	}
	if latest, err = j.latest(); err != nil {
		return nil, 0, false, err
	}
	// A seq above the newest never came from this journal.
	gap = gap || seq > latest
	return events, latest, gap, nil
}

func (j *Journal) since(seq int64, limit int) (events []protocol.Event, gap bool, err error) {
	var oldest sql.NullInt64
	if err = j.db.QueryRow(`SELECT MIN(seq) FROM events`).Scan(&oldest); err != nil {
		return nil, false, err
	}
	latest, err := j.latest()
	if err != nil {
		return nil, false, err
	}
	if oldest.Valid {
		gap = seq < oldest.Int64-1
	} else {
		gap = seq < latest
	}
	// An event after seq was removed by Forget.
	var cut sql.NullInt64
	if err = j.db.QueryRow(`SELECT seq FROM cut WHERE id = 1`).Scan(&cut); err != nil && err != sql.ErrNoRows {
		return nil, false, err
	}
	err = nil
	gap = gap || (cut.Valid && seq < cut.Int64)
	rows, err := j.db.Query(`SELECT seq, event, network, account, at, data FROM events WHERE seq > ? ORDER BY seq LIMIT ?`, seq, limit)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var ev protocol.Event
		var data string
		if err = rows.Scan(&ev.Seq, &ev.Event, &ev.Network, &ev.Account, &ev.At, &data); err != nil {
			return nil, false, err
		}
		ev.Data = json.RawMessage(data)
		events = append(events, ev)
	}
	return events, gap, rows.Err()
}
