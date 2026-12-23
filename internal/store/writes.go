package store

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

// Write states.
const (
	WriteStarted = "started"
	WriteDone    = "done"
	WriteNotDone = "not_done"
)

// Write is the record of one write request key.
type Write struct {
	Key, Method, Chat, State string
	// Request names what the key asked for, where Chat alone does not: a
	// digest of a chats.create's members and name. Empty for other methods.
	Request               string
	Result                json.RawMessage
	StartedTS, FinishedTS int64
}

// Writes is writes.db: every write key the program has seen, by Network and
// account. It sits in the data folder and not in an account's folder, because
// signing in again replaces that folder and signing out removes it, and a key
// that was started must never read as new after either.
type Writes struct {
	db       *sql.DB
	instance string
}

// OpenWrites opens or creates writes.db at path with mode 600.
func OpenWrites(path string) (*Writes, error) {
	db, err := OpenDurableDB(path)
	if err != nil {
		return nil, err
	}
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS writes (
		network TEXT NOT NULL,
		account TEXT NOT NULL,
		key TEXT NOT NULL,
		method TEXT NOT NULL,
		chat TEXT NOT NULL,
		state TEXT NOT NULL,
		result TEXT NOT NULL DEFAULT '',
		started_ts INTEGER NOT NULL,
		finished_ts INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (network, account, key)
	)`)
	if err != nil {
		db.Close()
		return nil, err
	}
	// checks holds when an account sent numbers to its Network to ask which
	// have an account, and how many, so the hourly limit on that holds across
	// a restart or a crash. It holds no number and no user ID.
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS checks (
		network TEXT NOT NULL,
		account TEXT NOT NULL,
		ts INTEGER NOT NULL,
		n INTEGER NOT NULL
	)`)
	if err == nil {
		err = addColumn(db, "writes", "request", "TEXT NOT NULL DEFAULT ''")
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	// The instance ID is made once, with the file. A file that was lost and
	// made new answers never_started for every old key, and only a changed
	// ID tells a caller that this is a lost record and not a key that never
	// ran.
	fresh := make([]byte, 16)
	if _, err := rand.Read(fresh); err != nil {
		db.Close()
		return nil, err
	}
	var instance string
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS writes_file (id INTEGER PRIMARY KEY CHECK (id = 1), instance TEXT NOT NULL)`)
	if err == nil {
		_, err = db.Exec(`INSERT INTO writes_file (id, instance) VALUES (1, ?) ON CONFLICT DO NOTHING`, hex.EncodeToString(fresh))
	}
	if err == nil {
		err = db.QueryRow(`SELECT instance FROM writes_file WHERE id = 1`).Scan(&instance)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Writes{db: db, instance: instance}, nil
}

// addColumn adds a column to a table made before it, once. A binary from
// before the column names every column it writes, so the default keeps it
// working on the file.
func addColumn(db *sql.DB, table, column, decl string) error {
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?`, table, column).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	_, err := db.Exec(`ALTER TABLE ` + table + ` ADD COLUMN ` + column + ` ` + decl)
	return err
}

// ReserveChecks counts n numbers sent at now against an account, when the
// numbers it sent in the window before now and these n come to at most max.
// It reports false, counting nothing, when they would pass max. Times from
// before the window are dropped as it goes.
func (w *Writes) ReserveChecks(network, account string, n int, now time.Time, window time.Duration, max int) (bool, error) {
	tx, err := w.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	since := now.Add(-window).UnixMilli()
	if _, err := tx.Exec(`DELETE FROM checks WHERE ts <= ?`, since); err != nil {
		return false, err
	}
	var sent int
	if err := tx.QueryRow(`SELECT COALESCE(SUM(n), 0) FROM checks WHERE network = ? AND account = ?`, network, account).Scan(&sent); err != nil {
		return false, err
	}
	if sent+n > max {
		return false, nil
	}
	if _, err := tx.Exec(`INSERT INTO checks (network, account, ts, n) VALUES (?, ?, ?, ?)`, network, account, now.UnixMilli(), n); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// Instance names this writes.db. It stays the same across restarts and
// changes only when the file is made new.
func (w *Writes) Instance() string { return w.instance }

// Close closes the database.
func (w *Writes) Close() error { return w.db.Close() }

// Get returns the record of a request key, or nil when the key never started.
func (w *Writes) Get(network, account, key string) (*Write, error) {
	var out Write
	var result string
	err := w.db.QueryRow(`SELECT key, method, chat, request, state, result, started_ts, finished_ts FROM writes
		WHERE network = ? AND account = ? AND key = ?`, network, account, key).
		Scan(&out.Key, &out.Method, &out.Chat, &out.Request, &out.State, &result, &out.StartedTS, &out.FinishedTS)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if result != "" {
		out.Result = json.RawMessage(result)
	}
	return &out, nil
}

// Begin records a key as started. started is false when the key was already
// there, and the earlier record comes back.
func (w *Writes) Begin(network, account, key, method, chat string) (rec *Write, started bool, err error) {
	return w.BeginRequest(network, account, key, method, chat, "")
}

// BeginRequest is Begin that also keeps request, what the key asked for.
func (w *Writes) BeginRequest(network, account, key, method, chat, request string) (rec *Write, started bool, err error) {
	res, err := w.db.Exec(`INSERT INTO writes (network, account, key, method, chat, request, state, started_ts)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
		network, account, key, method, chat, request, WriteStarted, time.Now().UnixMilli())
	if err != nil {
		return nil, false, err
	}
	n, _ := res.RowsAffected()
	rec, err = w.Get(network, account, key)
	if err != nil {
		return nil, false, err
	}
	if rec == nil {
		return nil, false, errors.New("write record missing after insert")
	}
	return rec, n == 1, nil
}

// Finish records a started key's outcome.
func (w *Writes) Finish(network, account, key, state string, result any) error {
	var encoded string
	if result != nil {
		b, err := json.Marshal(result)
		if err != nil {
			return err
		}
		encoded = string(b)
	}
	res, err := w.db.Exec(`UPDATE writes SET state = ?, result = ?, finished_ts = ?
		WHERE network = ? AND account = ? AND key = ? AND state = ?`,
		state, encoded, time.Now().UnixMilli(), network, account, key, WriteStarted)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return errors.New("write was not in the started state")
	}
	return nil
}

// ForgetResults drops what an account's writes answered, which can hold
// message text, and keeps each key with its state. Signing out calls it, and
// so does each start for an account signed out before.
func (w *Writes) ForgetResults(network, account string) error {
	_, err := w.db.Exec(`UPDATE writes SET result = '' WHERE network = ? AND account = ? AND result <> ''`, network, account)
	return err
}
