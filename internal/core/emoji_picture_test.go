package core

import (
	"strings"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// A reaction with a custom emoji carries its name and an opaque image name
// in messages; a reaction with a character carries neither, and its key is
// the stored emoji either way. file.get fetches the picture by the Chat,
// the key and the image, and answers no_file for a key no reaction in the
// Chat has or an image the emoji no longer has.
func TestCustomEmojiReactionNameAndPicture(t *testing.T) {
	h, st := readsHarness(t)
	const key = "mxc://fixture/emoji-1"
	h.fake.mu.Lock()
	h.fake.emoji = map[string][2]string{key: {"invented-party", "fixture:emoji-1"}, ":invented:": {"invented", "fixture:emoji-2"}}
	h.fake.mu.Unlock()
	must(t, st.EnsureChat(fakeGroup, "", "group"))
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	_, err := st.InsertMessages([]store.Message{
		{Chat: fakeGroup, ID: "m1", Sender: fakeOther, TS: 1000, Kind: "text", Text: "one"},
		{Chat: fakeOtherChat, ID: "m2", Sender: fakeOther, TS: 1000, Kind: "text", Text: "two"},
	}, false)
	must(t, err)
	must(t, st.PutReaction(fakeGroup, "m1", store.Reaction{Sender: fakeOther, Emoji: key, TS: 1100}, false))
	must(t, st.PutReaction(fakeGroup, "m1", store.Reaction{Sender: fakeThird, Emoji: "👍", TS: 1200}, false))
	// The other Chat holds the Roam-shaped key; the group does not.
	must(t, st.PutReaction(fakeOtherChat, "m2", store.Reaction{Sender: fakeOther, Emoji: ":invented:", TS: 1300}, false))

	page := h.ok("messages.page", map[string]any{"chat": groupID})["messages"].([]any)
	reactions := page[0].(map[string]any)["reactions"].([]any)
	if len(reactions) != 2 {
		t.Fatalf("reactions: %v", reactions)
	}
	var custom, plain map[string]any
	for _, r := range reactions {
		if m := r.(map[string]any); m["emoji"] == key {
			custom = m
		} else {
			plain = m
		}
	}
	image, _ := custom["image"].(string)
	if custom["name"] != "invented-party" || !strings.HasPrefix(image, "e") || len(image) != 33 || strings.Contains(image, "fixture") {
		t.Errorf("the custom reaction: %v", custom)
	}
	if _, has := plain["name"]; has || plain["image"] != nil || plain["emoji"] != "👍" {
		t.Errorf("a character reaction: %v", plain)
	}

	f := h.ok("file.get", map[string]any{"chat": groupID, "emoji": key, "image": image})
	if f["mime"] != "image/png" || f["size"] != float64(len("\x89PNG\r\n\x1a\nfixture")) {
		t.Errorf("file.get of the picture: %v", f)
	}
	for _, c := range []struct {
		what   string
		params map[string]any
		want   string
	}{
		{"a wrong image", map[string]any{"chat": groupID, "emoji": key, "image": "e00"}, protocol.CodeNoFile},
		{"a key no reaction in the Chat has", map[string]any{"chat": groupID, "emoji": ":invented:", "image": emojiImageName("fixture:emoji-2")}, protocol.CodeNoFile},
		{"a character's key", map[string]any{"chat": groupID, "emoji": "👍", "image": image}, protocol.CodeNoFile},
		{"no emoji", map[string]any{"chat": groupID, "image": image}, protocol.CodeBadRequest},
		{"no Chat", map[string]any{"account": accountKey, "emoji": key, "image": image}, protocol.CodeBadRequest},
	} {
		if _, code := h.call("file.get", c.params); code != c.want {
			t.Errorf("file.get with %s: %q, want %q", c.what, code, c.want)
		}
	}
	// With no image, file.get answers the picture the emoji has now and
	// names its image.
	if f := h.ok("file.get", map[string]any{"chat": groupID, "emoji": key}); f["image"] != image || f["mime"] != "image/png" {
		t.Errorf("file.get with no image: %v", f)
	}
	// The same key in a Chat that has it fetches there.
	h.ok("file.get", map[string]any{"chat": "fake##" + fakeAccount + "##" + fakeOtherChat, "emoji": ":invented:", "image": emojiImageName("fixture:emoji-2")})

	// A replaced picture gets a new image name, and the old one answers
	// no_file.
	h.fake.mu.Lock()
	h.fake.emoji[key] = [2]string{"invented-party", "fixture:emoji-3"}
	h.fake.mu.Unlock()
	if _, code := h.call("file.get", map[string]any{"chat": groupID, "emoji": key, "image": image}); code != protocol.CodeNoFile {
		t.Errorf("file.get of a replaced picture: %q", code)
	}
}

// file.get with a Chat and an emoji and no image answers a custom emoji's
// picture before any reaction in the Chat has it, when the Session knows
// the emoji there as react would take it, and names its image. A name the
// Network doesn't know, or knows only in another Chat, answers no_file, as
// does any key on a Network that takes no custom emoji.
func TestFileGetGivesAKnownEmojisPictureWithNoImage(t *testing.T) {
	h, st := readsHarness(t)
	must(t, st.EnsureChat(fakeGroup, "", "group"))
	h.fake.mu.Lock()
	h.fake.custom, h.fake.named = true, true
	h.fake.emoji = map[string][2]string{
		":invented:":           {"invented", "fixture:emoji-1"},
		":invented-elsewhere:": {"invented-elsewhere", "fixture:emoji-2"},
	}
	h.fake.emojiChat = map[string]string{":invented-elsewhere:": fakeOtherChat}
	h.fake.mu.Unlock()

	f := h.ok("file.get", map[string]any{"chat": groupID, "emoji": ":invented:"})
	if f["image"] != emojiImageName("fixture:emoji-1") || f["mime"] != "image/png" {
		t.Errorf("file.get of a known emoji with no image: %v", f)
	}
	for what, key := range map[string]string{
		"an unknown name":                   ":invented-unknown:",
		"a name known only in another Chat": ":invented-elsewhere:",
		"a link on a Network keyed by name": "mxc://companion.local/0b54",
	} {
		if _, code := h.call("file.get", map[string]any{"chat": groupID, "emoji": key}); code != protocol.CodeNoFile {
			t.Errorf("file.get of %s: %q, want no_file", what, code)
		}
	}
	// A Chat the account doesn't hold answers no_file, though the Session
	// knows the emoji.
	if _, code := h.call("file.get", map[string]any{"chat": "fake##" + fakeAccount + "##invented-missing@fake", "emoji": ":invented:"}); code != protocol.CodeNoFile {
		t.Errorf("file.get in a Chat the account doesn't hold: %q", code)
	}
	// With an image, an emoji no reaction in the Chat has answers no_file,
	// as before.
	if _, code := h.call("file.get", map[string]any{"chat": groupID, "emoji": ":invented:", "image": f["image"]}); code != protocol.CodeNoFile {
		t.Errorf("file.get with an image of an emoji no reaction has: %q", code)
	}
	h.fake.mu.Lock()
	h.fake.custom = false
	h.fake.mu.Unlock()
	if _, code := h.call("file.get", map[string]any{"chat": groupID, "emoji": ":invented:"}); code != protocol.CodeNoFile {
		t.Errorf("file.get on a Network with no custom emoji: %q", code)
	}
}
