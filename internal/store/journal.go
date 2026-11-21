package store

import (
	"database/sql"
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
	mu      sync.Mutex
	db      *sql.DB
	appends int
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
	return &Journal{db: db}, nil
}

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

// Latest returns the newest seq, or 0.
func (j *Journal) Latest() (int64, error) {
	var seq sql.NullInt64
	err := j.db.QueryRow(`SELECT seq FROM sqlite_sequence WHERE name = 'events'`).Scan(&seq)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return seq.Int64, err
}

// Since returns up to limit events after seq, oldest first. gap is true when
// events after seq have been trimmed, so the caller must read state afresh.
func (j *Journal) Since(seq int64, limit int) (events []protocol.Event, gap bool, err error) {
	var oldest sql.NullInt64
	if err = j.db.QueryRow(`SELECT MIN(seq) FROM events`).Scan(&oldest); err != nil {
		return nil, false, err
	}
	latest, err := j.Latest()
	if err != nil {
		return nil, false, err
	}
	if oldest.Valid {
		gap = seq < oldest.Int64-1
	} else {
		gap = seq < latest
	}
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
