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
// and a Chat no reaction has named it in gets none, never a guess.
func TestEmojiBookPrefersTheChatsOwnCode(t *testing.T) {
	var b emojiBook
	b.setList([]roam.CustomEmoji{{Code: "invented", FileID: fileA}, {Code: "invented", FileID: fileB}, {Code: "invented", FileID: fileA}})
	if _, ok := b.listed[":invented:"]; ok {
		t.Error("a code the list gives two pictures was listed")
	}
	b.learn("chat-b", 1, map[string]string{":invented:": fileB})
	if id, ok := b.file("chat-b", ":invented:"); !ok || id != fileB {
		t.Errorf("chat-b: %s %v, want its own", id, ok)
	}
	for _, chat := range []string{"chat-a", "chat-new"} {
		if id, ok := b.file(chat, ":invented:"); ok {
			t.Errorf("%s: %s for a code two workspaces share", chat, id)
		}
	}
	// A list with one picture for the code answers a Chat with none, until
	// another Chat's reaction names a different picture for it.
	b.setList([]roam.CustomEmoji{{Code: "invented", FileID: fileB}})
	if id, _ := b.file("chat-a", ":invented:"); id != fileB {
		t.Errorf("chat-a with one listed picture: %s", id)
	}
	b.learn("chat-c", 1, map[string]string{":invented:": fileC})
	if id, ok := b.file("chat-a", ":invented:"); ok {
		t.Errorf("chat-a after another Chat named a second picture: %s", id)
	}
	if id, _ := b.file("chat-b", ":invented:"); id != fileB {
		t.Errorf("chat-b after a new list: %s", id)
	}
	// A Chat's newer reaction replaces its older code.
	b.learn("chat-b", 2, map[string]string{":invented:": fileA})
	if id, _ := b.file("chat-b", ":invented:"); id != fileA {
		t.Errorf("chat-b after a newer reaction: %s", id)
	}
	// A code one workspace has still answers everywhere.
	b.setList([]roam.CustomEmoji{{Code: "solo", FileID: fileA}})
	if id, ok := b.file("chat-new", ":solo:"); !ok || id != fileA {
		t.Errorf("one workspace's code: %s %v", id, ok)
	}
}

// A code shared past the cap is still left out: the whole list is read
// for a second picture before the cap applies.
func TestEmojiBookFindsSharedCodesPastTheCap(t *testing.T) {
	var b emojiBook
	// The cap fills, :late: doesn't fit, :dup:'s second picture frees a
	// place, and :late:'s second picture would take it.
	list := []roam.CustomEmoji{{Code: "dup", FileID: fileA}}
	for i := range maxCustomEmoji - 1 {
		list = append(list, roam.CustomEmoji{Code: fmt.Sprintf("fill-%d", i), FileID: fileB})
	}
	list = append(list,
		roam.CustomEmoji{Code: "late", FileID: fileA},
		roam.CustomEmoji{Code: "dup", FileID: fileC},
		roam.CustomEmoji{Code: "late", FileID: fileC})
	b.setList(list)
	for _, key := range []string{":late:", ":dup:"} {
		if id, ok := b.file("chat", key); ok {
			t.Errorf("%s, shared across the cap: %s", key, id)
		}
	}
}

// A login saved under the old rule kept the list's first pick for a
// shared code under "listed"; it loads as no list, so no write goes out
// on that guess before Roam's list is read again.
func TestEmojiBookDropsTheOldList(t *testing.T) {
	var b emojiBook
	if err := json.Unmarshal([]byte(`{"listed":{":invented:":"`+fileA+`"},"chats":{"chat-b":{":invented:":"`+fileB+`"}}}`), &b); err != nil {
		t.Fatal(err)
	}
	if id, ok := b.file("chat-a", ":invented:"); ok {
		t.Errorf("the old list answered: %s", id)
	}
	if id, _ := b.file("chat-b", ":invented:"); id != fileB {
		t.Errorf("the Chat's own code after loading an old save: %s", id)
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
		b.learn("full", int64(i+1), map[string]string{fmt.Sprintf(":old-%d:", i): fileA})
	}
	if !b.learn("other", maxCustomEmoji+1, map[string]string{":new:": fileB}) {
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

// A code given a new picture: an older message's reaction, read later
// with history, leaves the Chat's newer picture in place.
func TestEmojiBookOlderHistoryKeepsTheNewerCode(t *testing.T) {
	var b emojiBook
	b.learn("chat", 200, map[string]string{":invented:": fileB})
	if b.learn("chat", 100, map[string]string{":invented:": fileA}) {
		t.Error("an older message's reaction changed the book")
	}
	if id, _ := b.file("chat", ":invented:"); id != fileB {
		t.Errorf("after older history the code names %s, want the newer %s", id, fileB)
	}
	if !b.learn("chat", 300, map[string]string{":invented:": fileC}) {
		t.Error("a newer message's reaction changed nothing")
	}
	if id, _ := b.file("chat", ":invented:"); id != fileC {
		t.Errorf("after a newer message the code names %s, want %s", id, fileC)
	}
}

// At the cap, the code from the oldest message makes room, whichever Chat
// holds it, and a code from a message older than every one kept stays out.
func TestEmojiBookEvictsTheOldestAcrossChats(t *testing.T) {
	var b emojiBook
	b.learn("newest", maxCustomEmoji+10, map[string]string{":newest:": fileB})
	b.learn("full", 5, map[string]string{":oldest:": fileA})
	for i := range maxCustomEmoji - 2 {
		b.learn("full", int64(i+10), map[string]string{fmt.Sprintf(":old-%d:", i): fileA})
	}
	if b.learn("third", 1, map[string]string{":ancient:": fileC}) {
		t.Error("a code older than every one kept went in at the cap")
	}
	if !b.learn("third", maxCustomEmoji+20, map[string]string{":new:": fileC}) {
		t.Fatal("the new code changed nothing")
	}
	if _, ok := b.file("full", ":oldest:"); ok {
		t.Error("the oldest code was kept")
	}
	if id, _ := b.file("newest", ":newest:"); id != fileB {
		t.Error("the newest code in another Chat was dropped")
	}
	n := 0
	for _, in := range b.chats {
		n += len(in)
	}
	if n != maxCustomEmoji {
		t.Errorf("%d codes kept, want the cap", n)
	}
}

// A history page names its Chat, and a reaction in it may not: its codes
// are still kept, for the page's Chat.
func TestPageReactionsTakeThePagesChat(t *testing.T) {
	var named, bare roam.MessageReactions
	named.ChatID, named.MessageTimestamp = "chat-other", 1
	bare.MessageTimestamp = 2
	got := pageReactions("chat-page", []roam.MessageReactions{named, bare})
	if got[1].ChatID != "chat-other" || got[2].ChatID != "chat-page" {
		t.Errorf("the reactions' Chats: %q and %q", got[1].ChatID, got[2].ChatID)
	}
	var b emojiBook
	if !b.learn(got[2].ChatID, got[2].MessageTimestamp, map[string]string{":invented:": fileA}) {
		t.Error("a reaction with no Chat of its own taught the book nothing")
	}
}

// The book survives a save and a load.
func TestEmojiBookRoundTrips(t *testing.T) {
	meta := &UserLoginMetadata{Email: "invented@example.invalid"}
	meta.CustomEmoji.setList([]roam.CustomEmoji{{Code: "listed", FileID: fileA}, {Code: "invented", FileID: fileA}})
	meta.CustomEmoji.learn("chat-b", 1, map[string]string{":invented:": fileB})
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	var back UserLoginMetadata
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if id, _ := back.CustomEmoji.file("chat-a", ":listed:"); id != fileA {
		t.Errorf("the listed code after a load: %s", id)
	}
	if id, ok := back.CustomEmoji.file("chat-a", ":invented:"); ok {
		t.Errorf("a code two workspaces share after a load: %s", id)
	}
	if id, _ := back.CustomEmoji.file("chat-b", ":invented:"); id != fileB {
		t.Errorf("the Chat's code after a load: %s", id)
	}
	// A code saved as its asset ID alone still loads.
	var plain emojiBook
	if err := json.Unmarshal([]byte(`{"chats":{"chat-b":{":invented:":"`+fileB+`"}}}`), &plain); err != nil {
		t.Fatal(err)
	}
	if id, _ := plain.file("chat-b", ":invented:"); id != fileB {
		t.Errorf("a code saved as its ID alone: %s", id)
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
				meta.CustomEmoji.learn(fmt.Sprintf("chat-%d", i), int64(j), map[string]string{fmt.Sprintf(":e-%d:", j): fileA})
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
