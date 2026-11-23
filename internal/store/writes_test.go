package store

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A key is recorded as started before its send goes out. If a power cut
// lost that row, the key would read as never started and the retry would
// send twice, so writes.db asks the drive itself to write every commit.
func TestWriteKeysAreWrittenThroughToTheDrive(t *testing.T) {
	w, err := OpenWrites(filepath.Join(t.TempDir(), "writes.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for pragma, want := range map[string]string{"fullfsync": "1", "checkpoint_fullfsync": "1", "synchronous": "2", "journal_mode": "wal"} {
		var got string
		if err := w.db.QueryRow("PRAGMA " + pragma).Scan(&got); err != nil || got != want {
			t.Errorf("%s = %q (%v), want %q", pragma, got, err, want)
		}
	}
}

func TestWriteKeysAreKeptPerNetworkAndAccount(t *testing.T) {
	path := filepath.Join(t.TempDir(), "writes.db")
	w, err := OpenWrites(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, started, err := w.Begin("fake", "15555550100", "k", "send", "c"); err != nil || !started {
		t.Fatalf("first begin: %v %v", started, err)
	}
	if rec, started, _ := w.Begin("fake", "15555550100", "k", "react", "c"); started || rec.Method != "send" {
		t.Fatalf("a key began twice: %+v", rec)
	}
	// The same key under another account or Network is another key.
	if _, started, _ := w.Begin("fake", "15555550123", "k", "send", "c"); !started {
		t.Error("one account's key blocked another account's")
	}
	if _, started, _ := w.Begin("other", "15555550100", "k", "send", "c"); !started {
		t.Error("one Network's key blocked another Network's")
	}
	if err := w.Finish("fake", "15555550100", "k", WriteDone, map[string]string{"x": "y"}); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish("fake", "15555550100", "k", WriteNotDone, nil); err == nil {
		t.Error("a finished key was finished again")
	}
	w.Close()
	w, err = OpenWrites(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	rec, _ := w.Get("fake", "15555550100", "k")
	if rec == nil || rec.State != WriteDone || len(rec.Result) == 0 {
		t.Fatalf("after reopening: %+v", rec)
	}
	if err := w.ForgetResults("fake", "15555550100"); err != nil {
		t.Fatal(err)
	}
	if rec, _ = w.Get("fake", "15555550100", "k"); rec == nil || rec.State != WriteDone || len(rec.Result) != 0 {
		t.Fatalf("after forgetting answers: %+v", rec)
	}
	if rec, _ = w.Get("fake", "15555550100", "never"); rec != nil {
		t.Errorf("a key that never started: %+v", rec)
	}
}

// A writes.db from before the request column opens, keeps its keys, and
// takes a request from then on; the check times table holds no number.
func TestWritesFromBeforeTheRequestColumnOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "writes.db")
	db, err := OpenDurableDB(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE writes (network TEXT NOT NULL, account TEXT NOT NULL, key TEXT NOT NULL,
		method TEXT NOT NULL, chat TEXT NOT NULL, state TEXT NOT NULL, result TEXT NOT NULL DEFAULT '',
		started_ts INTEGER NOT NULL, finished_ts INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (network, account, key));
		INSERT INTO writes (network, account, key, method, chat, state, started_ts) VALUES ('fake', '15555550100', 'old', 'send', 'c', 'done', 1)`); err != nil {
		t.Fatal(err)
	}
	db.Close()
	for i := 0; i < 2; i++ {
		w, err := OpenWrites(path)
		if err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		if rec, _ := w.Get("fake", "15555550100", "old"); rec == nil || rec.State != WriteDone || rec.Request != "" {
			t.Fatalf("an old key: %+v", rec)
		}
		if i == 0 {
			if _, started, err := w.BeginRequest("fake", "15555550100", "new", "chats.create", "", "digest"); err != nil || !started {
				t.Fatalf("begin: %v %v", started, err)
			}
		} else if rec, _ := w.Get("fake", "15555550100", "new"); rec == nil || rec.Request != "digest" {
			t.Fatalf("a new key: %+v", rec)
		}
		w.Close()
	}
	db, err = OpenDurableDB(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT name FROM pragma_table_info('checks')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var c string
		rows.Scan(&c)
		cols = append(cols, c)
	}
	if strings.Join(cols, ",") != "network,account,ts,n" {
		t.Errorf("checks holds %v", cols)
	}
}

// The check times are pruned to the window, and a call past the limit counts
// nothing.
func TestReserveChecksCountsTheWindow(t *testing.T) {
	w, err := OpenWrites(filepath.Join(t.TempDir(), "writes.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	now := time.Unix(1_900_000_000, 0)
	reserve := func(n int, at time.Time) bool {
		t.Helper()
		ok, err := w.ReserveChecks("fake", "15555550100", n, at, time.Hour, 60)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if !reserve(40, now) || reserve(21, now.Add(time.Minute)) || !reserve(20, now.Add(time.Minute)) || reserve(1, now.Add(59*time.Minute)) {
		t.Fatal("the count within the hour is off")
	}
	if ok, _ := w.ReserveChecks("fake", "15555550123", 60, now, time.Hour, 60); !ok {
		t.Error("one account's checks counted against another")
	}
	if !reserve(40, now.Add(time.Hour)) || reserve(1, now.Add(time.Hour)) {
		t.Error("the window did not end")
	}
	var rows int
	w.db.QueryRow(`SELECT COUNT(*) FROM checks WHERE ts <= ?`, now.UnixMilli()).Scan(&rows)
	if rows != 0 {
		t.Errorf("%d times from before the window were kept", rows)
	}
}
