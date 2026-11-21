package store

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const erasedText = "fixture erased 90210"

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// copiesOnDisk counts the copies of erasedText in a database's files.
func copiesOnDisk(t *testing.T, path string) int {
	t.Helper()
	n := 0
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		b, err := os.ReadFile(path + suffix)
		if err == nil {
			n += strings.Count(string(b), erasedText)
		}
	}
	return n
}

func appendErased(t *testing.T, j *Journal, n int) {
	t.Helper()
	for i := range n {
		account := "fake:gone"
		if i%3 == 0 {
			account = "fake:stays"
		}
		if _, err := j.Append("message.new", "fake", account, map[string]any{"text": erasedText + strings.Repeat(" padding", 40)}, nil); err != nil {
			t.Fatal(err)
		}
	}
}

// Forget leaves none of the account's text in events.db or its log: not in
// the rows it removes, and not in pages freed earlier by a trim made with
// secure_delete off, as every binary before this one made them.
func TestForgetLeavesNoTextOnDisk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.db")
	j, err := OpenJournal(path)
	must(t, err)
	appendErased(t, j, 300)
	must(t, j.Close())
	// An earlier binary's trim: rows removed with secure_delete off.
	db, err := openDB(path, "&_pragma=secure_delete(0)")
	must(t, err)
	_, err = db.Exec(`DELETE FROM events WHERE seq <= 150 AND account = 'fake:gone'`)
	must(t, err)
	must(t, db.Close())

	j, err = OpenJournal(path)
	must(t, err)
	appendErased(t, j, 300)
	must(t, j.Forget("fake", "fake:gone"))
	must(t, j.Close())
	// The other account's events hold the same text, so they go too, to count
	// only what Forget should have erased.
	j, err = OpenJournal(path)
	must(t, err)
	must(t, j.Forget("fake", "fake:stays"))
	must(t, j.Close())
	if n := copiesOnDisk(t, path); n != 0 {
		t.Errorf("events.db holds %d copies of the removed text", n)
	}
}

// A Chat removed from messages.db leaves none of its text in the file.
func TestDeletedChatLeavesNoTextOnDisk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "messages.db")
	st, err := Open(path)
	must(t, err)
	must(t, st.EnsureChat("c1", "", "dm"))
	var msgs []Message
	for i := range 200 {
		msgs = append(msgs, Message{Chat: "c1", ID: "m" + strings.Repeat("x", i%7) + string(rune('a'+i%26)) + string(rune('a'+i/26)), Sender: "s", TS: int64(i), Kind: "text", Text: erasedText + strings.Repeat(" padding", 40)})
	}
	_, err = st.InsertMessages(msgs, false)
	must(t, err)
	must(t, st.DeleteChat("c1"))
	must(t, st.Close())
	if n := copiesOnDisk(t, path); n != 0 {
		t.Errorf("messages.db holds %d copies of a deleted Chat's text", n)
	}
}
