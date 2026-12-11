package store

import (
	"fmt"
	"path/filepath"
	"testing"
)

func openTemp(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// A Chat has last_ts 0 until a message arrives, and many Chats can share
// one last_ts. Paging must list each exactly once.
func TestChatPagingListsEveryChatOnce(t *testing.T) {
	s := openTemp(t)
	const total = 250
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("1555555%04d@fixture", i)
		if err := s.EnsureChat(id, "", "group"); err != nil {
			t.Fatal(err)
		}
		// Thirty Chats share one newer time, and ten have times of their own.
		switch {
		case i < 30:
			s.InsertMessages([]Message{{Chat: id, ID: "m", TS: 5000}}, false)
		case i < 40:
			s.InsertMessages([]Message{{Chat: id, ID: "m", TS: int64(6000 + i)}}, false)
		}
	}
	seen := map[string]int{}
	var after *ChatCursor
	var lastTS int64 = 1 << 62
	for round := 0; ; round++ {
		if round > 10 {
			t.Fatal("paging never ended: the cursor does not move")
		}
		page, err := s.ListChats(after, 100, false)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range page {
			seen[c.ID]++
			if c.LastTS > lastTS {
				t.Fatalf("Chats out of order: %d after %d", c.LastTS, lastTS)
			}
			lastTS = c.LastTS
		}
		if len(page) < 100 {
			break
		}
		last := page[len(page)-1]
		after = &ChatCursor{TS: last.LastTS, ID: last.ID}
	}
	if len(seen) != total {
		t.Fatalf("paging listed %d of %d Chats", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("Chat %s was listed %d times", id, n)
		}
	}
}

// A message can have several parts under one ID, and several messages can
// share one time. A page that ends inside either must not lose the rest.
func TestMessagePagingKeepsEveryPart(t *testing.T) {
	s := openTemp(t)
	const chat = "15555550123@fixture"
	s.EnsureChat(chat, "", "dm")
	var msgs []Message
	for i := 0; i < 7; i++ {
		for _, part := range []string{"", "a", "b"} {
			msgs = append(msgs, Message{Chat: chat, ID: fmt.Sprintf("m%d", i), Part: part, TS: 1000})
		}
	}
	// A message whose time is zero still pages.
	msgs = append(msgs, Message{Chat: chat, ID: "zero", TS: 0})
	if _, err := s.InsertMessages(msgs, false); err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{1, 2, 4, 5} {
		seen := map[string]int{}
		var after *MessageCursor
		for round := 0; ; round++ {
			if round > len(msgs)+1 {
				t.Fatalf("page size %d: paging never ended", size)
			}
			page, err := s.Page(chat, after, size)
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range page {
				seen[m.ID+"/"+m.Part]++
			}
			if len(page) < size {
				break
			}
			last := page[len(page)-1]
			after = &MessageCursor{TS: last.TS, ID: last.ID, Part: last.Part}
		}
		if len(seen) != len(msgs) {
			t.Errorf("page size %d: paging returned %d of %d parts", size, len(seen), len(msgs))
		}
		for key, n := range seen {
			if n != 1 {
				t.Errorf("page size %d: part %s came %d times", size, key, n)
			}
		}
	}
}
