package core

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// fixtureEmojiKey is an invented custom emoji's key, in Slack's shape.
const fixtureEmojiKey = "mxc://companion.local/0b54304e56454e544544"

// react takes a custom emoji's key where the Network takes custom emoji
// and knows the key, and hands the key to the Session as it is. Where the
// Network takes none the answer is unsupported, and where it doesn't know
// the key bad_request, both after the gate and before the key is used. A
// key of another shape is bad_request before the gate, as any text is.
func TestReactTakesAKnownCustomEmojiKey(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	h.fake.emoji = map[string][2]string{fixtureEmojiKey: {"invented-party", fixtureEmojiKey}}
	unknown := "mxc://companion.local/0b54304e56454e544545"
	refusals := []struct {
		custom bool
		chat   string
		emoji  string
		code   string
	}{
		{false, ownChatID, fixtureEmojiKey, protocol.CodeUnsupported},
		{true, ownChatID, unknown, protocol.CodeBadRequest},
		{true, ownChatID, "mxc://companion.local/elsewhere0b54", protocol.CodeBadRequest},
		{true, otherChatID, fixtureEmojiKey, protocol.CodeNotOwnChat},
		{true, ownChatID, "mxc://companion.local/has spaces", protocol.CodeBadRequest},
		{true, ownChatID, "mxc://companion.local/", protocol.CodeBadRequest},
		{true, ownChatID, "https://companion.local/0b54", protocol.CodeBadRequest},
		{true, ownChatID, ":invented-party:", protocol.CodeBadRequest},
	}
	for i, c := range refusals {
		h.fake.custom = c.custom
		key := "C" + string(rune('a'+i))
		if _, code := h.call("react", map[string]any{"chat": c.chat, "key": key, "message": "m2", "emoji": c.emoji}); code != c.code {
			t.Errorf("react %q (custom %v) in %s answered %q, want %s", c.emoji, c.custom, c.chat, code, c.code)
		}
		if res := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); res["status"] != StatusNeverStarted {
			t.Errorf("the refused reaction %q used its key: %v", c.emoji, res)
		}
	}
	if h.fake.called("react") != 0 {
		t.Fatalf("a refused reaction reached the Network: %v", h.fake.calls)
	}

	// A lookup that fails answers its error, not bad_request, and keeps the key.
	h.fake.custom = true
	h.fake.emojiErr = errors.New("invented: the database is busy")
	if _, code := h.call("react", map[string]any{"chat": ownChatID, "key": "Cerr", "message": "m2", "emoji": fixtureEmojiKey}); code != protocol.CodeInternal {
		t.Errorf("react when the lookup failed answered %q", code)
	}
	if res := h.ok("send.status", map[string]any{"account": accountKey, "key": "Cerr"}); res["status"] != StatusNeverStarted {
		t.Errorf("the failed lookup used its key: %v", res)
	}
	h.fake.emojiErr = nil
	if res := h.ok("react", map[string]any{"chat": ownChatID, "key": "Cok", "message": "m2", "emoji": fixtureEmojiKey}); res["status"] != StatusDone {
		t.Fatalf("react with a known custom emoji: %v", res)
	}
	m, err := st.GetMessage(fakeOwnChat, "m2", "")
	must(t, err)
	if len(m.Reactions) != 1 || m.Reactions[0].Emoji != fixtureEmojiKey || m.Reactions[0].Ref != "$react-"+fixtureEmojiKey || !m.Reactions[0].FromMe {
		t.Errorf("stored reactions: %+v", m.Reactions)
	}
	// The same key again answers as before and sends nothing, though the
	// workspace has since dropped the emoji.
	h.fake.emoji = nil
	if res := h.ok("react", map[string]any{"chat": ownChatID, "key": "Cok", "message": "m2", "emoji": fixtureEmojiKey}); res["status"] != StatusDone || h.fake.called("react") != 1 {
		t.Errorf("the same key again: %v, %d calls", res, h.fake.called("react"))
	}
	// A Unicode emoji asks nothing of the Network's custom emoji.
	h.fake.custom = false
	if res := h.ok("react", map[string]any{"chat": ownChatID, "key": "Cuni", "message": "m2", "emoji": "👍"}); res["status"] != StatusDone {
		t.Errorf("a Unicode emoji on a Network with no custom emoji: %v", res)
	}
}

// unreact hands the Session the emoji it names, or none. A custom emoji's
// key needs a Network that takes custom emoji, or the answer is
// unsupported before the key is used, but not one the connector still
// knows: the workspace may have dropped the emoji since the account
// reacted with it. Anything but an emoji or such a key is bad_request.
func TestUnreactNamesWhichReaction(t *testing.T) {
	h, _ := ownChatWithSplitMessage(t)
	for _, c := range []struct {
		key, emoji string
		custom     bool
	}{
		{"U1", "", false},
		{"U2", "👍", false},
		{"U3", fixtureEmojiKey, true},
	} {
		h.fake.custom = c.custom
		params := map[string]any{"chat": ownChatID, "key": c.key, "message": "m2"}
		if c.emoji != "" {
			params["emoji"] = c.emoji
		}
		if res := h.ok("unreact", params); res["status"] != StatusDone {
			t.Fatalf("unreact %q: %v", c.emoji, res)
		}
		h.fake.mu.Lock()
		got := h.fake.unreactEmoji
		h.fake.mu.Unlock()
		if got != c.emoji {
			t.Errorf("unreact %q named %q to the Session", c.emoji, got)
		}
	}
	// A null emoji is one left out.
	if res := h.ok("unreact", map[string]any{"chat": ownChatID, "key": "U4", "message": "m2", "emoji": nil}); res["status"] != StatusDone {
		t.Fatalf("unreact with a null emoji: %v", res)
	}
	h.fake.mu.Lock()
	if h.fake.unreactEmoji != "" {
		t.Errorf("a null emoji named %q", h.fake.unreactEmoji)
	}
	h.fake.mu.Unlock()
	calls := h.fake.called("unreact")
	for i, c := range []struct {
		emoji  string
		custom bool
		code   string
	}{
		{fixtureEmojiKey, false, protocol.CodeUnsupported},
		{"ok", true, protocol.CodeBadRequest},
		{"👍👍", true, protocol.CodeBadRequest},
		{"", true, protocol.CodeBadRequest},
		{"mxc://companion.local/elsewhere0b54", true, protocol.CodeBadRequest},
	} {
		h.fake.custom = c.custom
		key := "V" + string(rune('a'+i))
		if _, code := h.call("unreact", map[string]any{"chat": ownChatID, "key": key, "message": "m2", "emoji": c.emoji}); code != c.code {
			t.Errorf("unreact %q (custom %v) answered %q, want %s", c.emoji, c.custom, code, c.code)
		}
		if res := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); res["status"] != StatusNeverStarted {
			t.Errorf("the refused unreact %q used its key: %v", c.emoji, res)
		}
	}
	if h.fake.called("unreact") != calls {
		t.Error("a refused unreact reached the Network")
	}
}

// hello names react's custom keys and unreact's emoji, so a caller can tell
// an older program, which takes back any one of the account's reactions,
// and says per Network whether react takes custom emoji there.
func TestHelloSaysReactionsTakeCustomEmoji(t *testing.T) {
	h, _ := ownChatWithSplitMessage(t)
	hello := h.ok("hello", nil)
	features, _ := hello["features"].([]any)
	for _, want := range []string{"react.custom", "unreact.emoji"} {
		if !slices.Contains(features, any(want)) {
			t.Errorf("hello's features lack %s: %v", want, features)
		}
	}
	nets, _ := hello["networks"].([]any)
	for _, n := range nets {
		if custom, ok := n.(map[string]any)["custom_emoji"].(bool); !ok || custom {
			t.Errorf("a Network with no custom emoji: %v", n)
		}
	}
}

// A custom emoji's key as long as Slack's longest media ID makes it, a
// 16-byte team, a 100-byte name and a 32-byte file name, hex-encoded, has
// the key's shape.
func TestLongestSlackEmojiKeyHasTheShape(t *testing.T) {
	id := "05" + strings.Repeat("10"+strings.Repeat("54", 16), 1)
	id += "64" + strings.Repeat("61", 100) + "20" + strings.Repeat("62", 32)
	if len(id) != 304 || !IsCustomEmojiKey("mxc://companion.local/"+id) {
		t.Errorf("the longest Slack key (%d hex digits) has no key's shape", len(id))
	}
	if IsCustomEmojiKey("mxc://companion.local/" + id + "0") {
		t.Error("a key past the longest Slack media ID has a key's shape")
	}
}

// A custom emoji keyed by its name, ":invented:", as Roam keys one, goes
// to react only on a Network that keys custom emoji by name and knows the
// name's picture in the Chat. A Network with no custom emoji answers
// unsupported, Slack's (whose keys are links) bad_request, and so does an
// unknown name, a name known only in another Chat, or a link where keys
// are names: each after the gate and before the key is used. A write key
// already used answers from its record before the check, as for a link.
func TestReactTakesANamedCustomEmojiKey(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	const named = ":invented-party:"
	longest := ":" + strings.Repeat("n", 32) + ":"
	h.fake.mu.Lock()
	h.fake.emoji = map[string][2]string{
		named:                  {"invented-party", "fixture:emoji-1"},
		longest:                {strings.Repeat("n", 32), "fixture:emoji-2"},
		":invented-elsewhere:": {"invented-elsewhere", "fixture:emoji-3"},
		fixtureEmojiKey:        {"invented-link", fixtureEmojiKey},
	}
	h.fake.emojiChat = map[string]string{":invented-elsewhere:": fakeOtherChat}
	// Roam keeps each emoji the account adds.
	h.fake.several = true
	h.fake.mu.Unlock()
	set := func(custom, named bool) {
		h.fake.mu.Lock()
		h.fake.custom, h.fake.named = custom, named
		h.fake.mu.Unlock()
	}
	for i, c := range []struct {
		what          string
		custom, named bool
		emoji, code   string
	}{
		{"a Network with no custom emoji", false, false, named, protocol.CodeUnsupported},
		{"Slack, whose keys are links", true, false, named, protocol.CodeBadRequest},
		{"an unknown name", true, true, ":invented-unknown:", protocol.CodeBadRequest},
		{"a name known only in another Chat", true, true, ":invented-elsewhere:", protocol.CodeBadRequest},
		{"a link where keys are names", true, true, fixtureEmojiKey, protocol.CodeBadRequest},
		{"a capital letter", true, true, ":Invented:", protocol.CodeBadRequest},
		{"a name past 32 characters", true, true, ":" + strings.Repeat("n", 33) + ":", protocol.CodeBadRequest},
		{"an empty name", true, true, "::", protocol.CodeBadRequest},
	} {
		set(c.custom, c.named)
		key := "N" + string(rune('a'+i))
		if _, code := h.call("react", map[string]any{"chat": ownChatID, "key": key, "message": "m2", "emoji": c.emoji}); code != c.code {
			t.Errorf("react with %s answered %q, want %s", c.what, code, c.code)
		}
		if res := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); res["status"] != StatusNeverStarted {
			t.Errorf("react with %s used its key: %v", c.what, res)
		}
	}
	if h.fake.called("react") != 0 {
		t.Fatalf("a refused reaction reached the Network: %v", h.fake.calls)
	}

	set(true, true)
	for key, emoji := range map[string]string{"Nok": named, "Nlong": longest} {
		if res := h.ok("react", map[string]any{"chat": ownChatID, "key": key, "message": "m2", "emoji": emoji}); res["status"] != StatusDone {
			t.Fatalf("react with %s: %v", emoji, res)
		}
	}
	m, err := st.GetMessage(fakeOwnChat, "m2", "")
	must(t, err)
	stored := map[string]bool{}
	for _, r := range m.Reactions {
		stored[r.Emoji] = r.FromMe
	}
	if !stored[named] || !stored[longest] {
		t.Errorf("stored reactions: %+v", m.Reactions)
	}
	// The same write key again answers as before and sends nothing, though
	// the Network has since stopped taking the emoji.
	set(false, false)
	if res := h.ok("react", map[string]any{"chat": ownChatID, "key": "Nok", "message": "m2", "emoji": named}); res["status"] != StatusDone || h.fake.called("react") != 2 {
		t.Errorf("the same key again: %v, %d calls", res, h.fake.called("react"))
	}

	// unreact names the emoji to the Session where names are keys, and
	// answers unsupported where the Network takes no custom emoji.
	set(true, true)
	if res := h.ok("unreact", map[string]any{"chat": ownChatID, "key": "Uok", "message": "m2", "emoji": named}); res["status"] != StatusDone {
		t.Fatalf("unreact %s: %v", named, res)
	}
	h.fake.mu.Lock()
	got := h.fake.unreactEmoji
	h.fake.mu.Unlock()
	if got != named {
		t.Errorf("unreact named %q to the Session", got)
	}
	set(false, false)
	if _, code := h.call("unreact", map[string]any{"chat": ownChatID, "key": "Uno", "message": "m2", "emoji": named}); code != protocol.CodeUnsupported {
		t.Errorf("unreact of a name on a Network with no custom emoji: %q", code)
	}
}

// A named key is ":", 1 to 32 lower-case letters, digits, "_", "+" or
// "-", and ":", the rule Roam's app holds a custom emoji's name to.
func TestNamedEmojiKeyShape(t *testing.T) {
	for key, want := range map[string]bool{
		":a:":                               true,
		":invented_party+1-2:":              true,
		":" + strings.Repeat("n", 32) + ":": true,
		":" + strings.Repeat("n", 33) + ":": false,
		"::":                                false,
		":Invented:":                        false,
		":in vented:":                       false,
		":in/vented:":                       false,
		"invented":                          false,
		":invented":                         false,
		":invented::00000000-0000-4000-8000-0000000e0001:": false,
		"👍": false,
	} {
		if IsNamedEmojiKey(key) != want {
			t.Errorf("IsNamedEmojiKey(%q) = %v, want %v", key, !want, want)
		}
	}
}
