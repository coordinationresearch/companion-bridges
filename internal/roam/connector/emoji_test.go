package connector

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

const (
	fileA = "00000000-0000-4000-8000-00000000000a"
	fileB = "00000000-0000-4000-8000-00000000000b"
	fileC = "00000000-0000-4000-8000-00000000000c"
)

// One code in two workspaces: each Chat's reaction names its own picture,
// and the list answers only for a Chat no reaction has named it in.
func TestEmojiBookPrefersTheChatsOwnCode(t *testing.T) {
	var b emojiBook
	b.setList([]roam.CustomEmoji{{Code: "invented", FileID: fileA}, {Code: "invented", FileID: fileB}})
	b.learn("chat-b", map[string]string{":invented:": fileB})
	for chat, want := range map[string]string{"chat-a": fileA, "chat-b": fileB, "chat-new": fileA} {
		if id, _ := b.file(chat, ":invented:"); id != want {
			t.Errorf("%s: %s, want %s", chat, id, want)
		}
	}
	// A fresh list never takes a Chat's own code away.
	b.setList([]roam.CustomEmoji{{Code: "invented", FileID: fileC}})
	if id, _ := b.file("chat-b", ":invented:"); id != fileB {
		t.Errorf("chat-b after a new list: %s", id)
	}
	if id, _ := b.file("chat-a", ":invented:"); id != fileC {
		t.Errorf("chat-a after a new list: %s", id)
	}
	// A Chat's newer reaction replaces its older code.
	b.learn("chat-b", map[string]string{":invented:": fileA})
	if id, _ := b.file("chat-b", ":invented:"); id != fileA {
		t.Errorf("chat-b after a newer reaction: %s", id)
	}
}

// A fresh list replaces the kept one whole, so a code it no longer has
// goes and a new one always fits, up to the cap.
func TestEmojiBookListReplacesAndCaps(t *testing.T) {
	var b emojiBook
	var long []roam.CustomEmoji
	for i := range maxCustomEmoji + 10 {
		long = append(long, roam.CustomEmoji{Code: fmt.Sprintf("old-%d", i), FileID: fileA})
	}
	if !b.setList(long) {
		t.Fatal("the first list changed nothing")
	}
	if len(b.listed) != maxCustomEmoji {
		t.Errorf("%d listed, want the cap", len(b.listed))
	}
	if b.setList(long) {
		t.Error("the same list again changed something")
	}
	b.setList([]roam.CustomEmoji{{Code: "new", FileID: fileB}})
	if id, ok := b.file("chat", ":new:"); !ok || id != fileB {
		t.Errorf("the new code: %s %v", id, ok)
	}
	if _, ok := b.file("chat", ":old-1:"); ok {
		t.Error("a code the new list doesn't have was kept")
	}
}

// Past the cap across Chats, a new reaction's code still goes in, and an
// older one from another Chat makes room.
func TestEmojiBookReactionsKeepTheNewest(t *testing.T) {
	var b emojiBook
	for i := range maxCustomEmoji {
		b.learn("full", map[string]string{fmt.Sprintf(":old-%d:", i): fileA})
	}
	if !b.learn("other", map[string]string{":new:": fileB}) {
		t.Fatal("the new code changed nothing")
	}
	if id, _ := b.file("other", ":new:"); id != fileB {
		t.Errorf("the new code: %s", id)
	}
	n := 0
	for _, in := range b.chats {
		n += len(in)
	}
	if n != maxCustomEmoji {
		t.Errorf("%d codes kept, want the cap", n)
	}
}

// The book survives a save and a load.
func TestEmojiBookRoundTrips(t *testing.T) {
	meta := &UserLoginMetadata{Email: "invented@example.invalid"}
	meta.CustomEmoji.setList([]roam.CustomEmoji{{Code: "invented", FileID: fileA}})
	meta.CustomEmoji.learn("chat-b", map[string]string{":invented:": fileB})
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	var back UserLoginMetadata
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if id, _ := back.CustomEmoji.file("chat-a", ":invented:"); id != fileA {
		t.Errorf("the listed code after a load: %s", id)
	}
	if id, _ := back.CustomEmoji.file("chat-b", ":invented:"); id != fileB {
		t.Errorf("the Chat's code after a load: %s", id)
	}
}

// Save serializes the metadata from any goroutine while reactions and the
// list change the book; under -race this shows they share its lock.
func TestEmojiBookSavesWhileItChanges(t *testing.T) {
	meta := &UserLoginMetadata{}
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(3)
		go func() {
			defer wg.Done()
			for j := range 50 {
				meta.CustomEmoji.learn(fmt.Sprintf("chat-%d", i), map[string]string{fmt.Sprintf(":e-%d:", j): fileA})
			}
		}()
		go func() {
			defer wg.Done()
			for j := range 50 {
				meta.CustomEmoji.setList([]roam.CustomEmoji{{Code: fmt.Sprintf("l-%d", j), FileID: fileB}})
			}
		}()
		go func() {
			defer wg.Done()
			for range 50 {
				if _, err := json.Marshal(meta); err != nil {
					t.Error(err)
				}
				meta.CustomEmoji.file("chat-0", ":e-1:")
			}
		}()
	}
	wg.Wait()
}
