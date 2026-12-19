package store

import (
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

func memoStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// row is everything a chats.list row reads from the store.
type row struct {
	Chat     *Chat
	Created  bool
	Leave    string
	Newest   *Message
	Mentions int
	Members  []Member
	Names    []string
	Count    int
	Contact  string
}

func readRow(t *testing.T, s *Store, chat, contact string) row {
	t.Helper()
	var r row
	var err error
	fail := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	r.Chat, err = s.GetChat(chat)
	fail(err)
	r.Created, r.Leave = s.IsCreated(chat), s.LeaveState(chat)
	r.Newest, err = s.NewestMessage(chat)
	fail(err)
	r.Mentions, err = s.UnreadMentions(chat)
	fail(err)
	r.Members, err = s.Members(chat)
	fail(err)
	r.Names, err = s.MemberNames(chat, 4)
	fail(err)
	r.Count, err = s.MemberCount(chat)
	fail(err)
	r.Contact = s.ContactName(contact)
	return r
}

// After each write a kept answer is the one a store with nothing kept gives.
// Every row is read before the write too, so a write that missed the count
// would answer the old row here.
func TestKeptReadsFollowEveryWrite(t *testing.T) {
	s := memoStore(t)
	msg := func(id string, ts int64) Message {
		return Message{Chat: "c", ID: id, Ref: "r-" + id, Sender: "ann", TS: ts, Kind: "text", Text: "words " + id, MentionsMe: true,
			File: &File{URI: "u", Name: "f"}}
	}
	writes := []struct {
		name string
		do   func() error
	}{
		{"EnsureChat", func() error { return s.EnsureChat("c", "me", "group") }},
		{"SetChatName", func() error { return s.SetChatName("c", "One") }},
		{"RenameChat", func() error { _, err := s.RenameChat("c", "Two"); return err }},
		{"SetChatAvatar", func() error { _, err := s.SetChatAvatar("c", "mxc://a"); return err }},
		{"SetMembers", func() error {
			_, err := s.SetMembers("c", []Member{{ID: "ann"}, {ID: "me", Self: true}})
			return err
		}},
		{"SetContact", func() error { return s.SetContact("ann", "Ann") }},
		{"RenameContact", func() error { _, err := s.RenameContact("ann", "Anna"); return err }},
		{"AddMember", func() error { _, err := s.AddMember("c", Member{ID: "bo"}); return err }},
		{"RemoveMember", func() error { _, err := s.RemoveMember("c", Member{ID: "bo"}); return err }},
		{"InsertMessages", func() error {
			// A second part, so the first can go and come back alone.
			b := msg("m2", 20)
			b.Part, b.Ref = "b", "r-m2-b"
			_, err := s.InsertMessages([]Message{msg("m1", 10), msg("m2", 20), b}, true)
			return err
		}},
		{"SetMentionsMe", func() error { return s.SetMentionsMe("c", "m2", false) }},
		{"EditMessageByID", func() error { return s.EditMessageByID("c", "m2", "", "edited", 21) }},
		{"EditLiveMessageByID", func() error { _, err := s.EditLiveMessageByID("c", "m2", "", "again", "<b>again</b>", 22); return err }},
		{"MarkGone", func() error { return s.MarkGone("r-m2") }},
		{"RestorePart", func() error { _, err := s.RestorePart(msg("m2", 20), 23); return err }},
		{"MarkGoneByID", func() error { _, err := s.MarkGoneByID("c", "m2"); return err }},
		{"SetChatRead", func() error { _, err := s.SetChatRead("c", "m1", 10); return err }},
		{"SetChatUnread", func() error { return s.SetChatUnread("c", 5) }},
		{"SetChatMuted", func() error { return s.SetChatMuted("c", 99) }},
		{"SetChatTag", func() error { return s.SetChatTag("c", "pin") }},
		{"MarkChannel", func() error { return s.MarkChannel("c", true) }},
		{"MarkCreated", func() error { return s.MarkCreated("c", 1) }},
		{"MarkLeaving", func() error { _, err := s.MarkLeaving("c", 30); return err }},
		{"ClearLeaving", func() error { return s.ClearLeaving("c") }},
		{"MarkLeaving again", func() error { _, err := s.MarkLeaving("c", 31); return err }},
		{"ConfirmLeave", func() error { _, err := s.ConfirmLeave("c", 32); return err }},
		{"Return", func() error { _, err := s.Return("c", Member{ID: "me", Self: true}, 33); return err }},
		{"DeleteChat", func() error { return s.DeleteChat("c") }},
	}
	last := readRow(t, s, "c", "ann")
	for _, w := range writes {
		if err := w.do(); err != nil {
			t.Fatalf("%s: %v", w.name, err)
		}
		got := readRow(t, s, "c", "ann")
		s.db.begin()
		s.db.end()
		if fresh := readRow(t, s, "c", "ann"); !reflect.DeepEqual(got, fresh) {
			t.Errorf("after %s the kept row is\n%+v\nand the file holds\n%+v", w.name, got, fresh)
		}
		if reflect.DeepEqual(got, last) && w.name != "ClearLeaving" {
			t.Errorf("%s changed nothing a row shows, so this proves nothing", w.name)
		}
		last = got
	}
}

// A history joined from another file shows in rows read before the join.
func TestKeptReadsFollowAJoin(t *testing.T) {
	s, from := memoStore(t), filepath.Join(t.TempDir(), "messages.db")
	old, err := Open(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := old.EnsureChat("c", "me", "group"); err != nil {
		t.Fatal(err)
	}
	old.Close()
	if c, err := s.GetChat("c"); c != nil || err != nil {
		t.Fatalf("before the join: %v %v", c, err)
	}
	if err := s.JoinHistory(from); err != nil {
		t.Fatal(err)
	}
	if c, err := s.GetChat("c"); c == nil || err != nil {
		t.Fatalf("after the join: %v %v", c, err)
	}
}

// A row read again with nothing written in between reads no file: it still
// answers once the database under it is closed.
func TestKeptReadsTouchNoFile(t *testing.T) {
	s := memoStore(t)
	s.EnsureChat("c", "me", "group")
	s.SetContact("ann", "Ann")
	s.SetMembers("c", []Member{{ID: "ann"}})
	s.InsertMessages([]Message{{Chat: "c", ID: "m", Sender: "ann", TS: 1, Text: "words"}}, true)
	want := readRow(t, s, "c", "ann")
	s.db.db.Close()
	if again := readRow(t, s, "c", "ann"); !reflect.DeepEqual(again, want) {
		t.Errorf("kept %+v, want %+v", again, want)
	}
	s.Close()
	if !s.MayHaveLeft("c") {
		t.Error("a closed store still says its Chat takes writes")
	}
}

// While a write is open, from its start until its commit returns, no answer
// comes from memory and none read then is kept: a commit shows the write to
// the next read of the file, and a kept answer from before it would not.
func TestNothingKeptWhileAWriteIsOpen(t *testing.T) {
	s := memoStore(t)
	s.EnsureChat("c", "me", "group")
	key := memoKey{kind: memoChat, id: "kept-test"}
	reads := 0
	read := func() (int, error) { reads++; return reads, nil }
	kept(s.db, key, read)
	tx, err := s.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	kept(s.db, key, read)
	kept(s.db, key, read)
	if reads != 3 {
		t.Fatalf("an open transaction answered from memory: %d reads", reads)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	tx.Rollback()
	kept(s.db, key, read)
	if reads != 4 {
		t.Fatalf("an answer read inside the transaction was kept: %d reads", reads)
	}
	kept(s.db, key, read)
	if reads != 4 {
		t.Fatalf("an answer read after the commit wasn't kept: %d reads", reads)
	}
	if s.db.writing != 0 {
		t.Fatalf("%d writes still open after Commit and Rollback", s.db.writing)
	}
}

// A caller that changes what it was given changes no one else's answer.
func TestKeptReadsAreCopies(t *testing.T) {
	s := memoStore(t)
	s.EnsureChat("c", "me", "group")
	s.SetContact("ann", "Ann")
	s.SetMembers("c", []Member{{ID: "ann"}})
	s.InsertMessages([]Message{{Chat: "c", ID: "m", Sender: "ann", TS: 1, Text: "words", File: &File{Name: "f"}}}, true)
	want := readRow(t, s, "c", "ann")
	got := readRow(t, s, "c", "ann")
	got.Chat.Name, got.Newest.Text, got.Newest.File.Name, got.Members[0].ID, got.Names[0] = "x", "x", "x", "x", "x"
	if again := readRow(t, s, "c", "ann"); !reflect.DeepEqual(again, want) {
		t.Errorf("kept %+v, want %+v", again, want)
	}
}

// An answer read while something was being written is never kept: each
// writer reads its own write back at once, beside readers of the same Chat.
func TestKeptReadsBesideWriters(t *testing.T) {
	s := memoStore(t)
	var wg sync.WaitGroup
	for c := 0; c < 4; c++ {
		chat := fmt.Sprintf("c%d", c)
		s.EnsureChat(chat, "", "group")
		stop := make(chan struct{})
		for r := 0; r < 2; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
						s.GetChat(chat)
					}
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer close(stop)
			for i := 0; i < 200; i++ {
				name := fmt.Sprint(i)
				s.SetChatName(chat, name)
				if got, err := s.GetChat(chat); err != nil || got.Name != name {
					t.Errorf("wrote %s, read %v %v", name, got, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
