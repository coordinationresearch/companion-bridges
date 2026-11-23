package core

import (
	"strings"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

func TestIsReactionEmoji(t *testing.T) {
	for _, s := range []string{
		"👍", "❤️", "❤", "😂", "👍🏽", "👨‍👩‍👧‍👦", "🏳️‍🌈", "🏴‍☠️", "🇺🇸", "1️⃣", "#⃣", "‼️", "ℹ️", "▶️", "↔️", "🧑🏻‍❤️‍💋‍🧑🏼", "🏴\U000e0067\U000e0062\U000e0065\U000e006e\U000e0067\U000e007f",
		// Emoji newer than Go's Unicode tables: the pictographic blocks count whole.
		"\U0001FADD", "\U0001F6D9", "\U0001FAEA\U0001F3FD",
	} {
		if !IsReactionEmoji(s) {
			t.Errorf("%q (%d bytes) is one emoji", s, len(s))
		}
	}
	for _, s := range []string{
		"", "+", "a", "1", "ok", " ", "👍 ", " 👍", "👍👍", "🇺", "🇺🇸🇺", "‍", "👍‍", "️", "🏽", "👍a",
		"FIXTURE call me at 555-0100 tomorrow",
		strings.Repeat("👨‍", 10) + "👦",
		"\xff",
	} {
		if IsReactionEmoji(s) {
			t.Errorf("%q is not one emoji", s)
		}
	}
}

// react refuses anything but one emoji as bad_request before the gate and
// before the key is used, on every Network: some send it end to end, where
// a sentence would go out as a reaction.
func TestReactTakesOneEmojiOnly(t *testing.T) {
	h, _ := ownChatWithSplitMessage(t)
	for i, emoji := range []string{"FIXTURE call me at 555-0100 tomorrow, this is a whole message", "ok", "👍👍", "+"} {
		key := "E" + string(rune('a'+i))
		if _, code := h.call("react", map[string]any{"chat": ownChatID, "key": key, "message": "m2", "emoji": emoji}); code != protocol.CodeBadRequest {
			t.Errorf("react with %q answered %q, want %s", emoji, code, protocol.CodeBadRequest)
		}
		if res := h.ok("send.status", map[string]any{"account": accountKey, "key": key}); res["status"] != StatusNeverStarted {
			t.Errorf("the refused reaction used its key: %v", res)
		}
	}
	if h.fake.called("react") != 0 {
		t.Errorf("a refused reaction reached the Network: %v", h.fake.calls)
	}
	if res := h.ok("react", map[string]any{"chat": ownChatID, "key": "Eok", "message": "m2", "emoji": "👍🏽"}); res["status"] != StatusDone {
		t.Errorf("one emoji with a skin tone: %v", res)
	}
}
