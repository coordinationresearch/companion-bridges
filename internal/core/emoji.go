package core

import (
	"regexp"
	"unicode"
	"unicode/utf8"
)

// customEmojiKey is the shape of a custom emoji's key as Companion keeps it:
// its picture's content URI, such as Slack's mxc://companion.local/<hex>.
// The ID's bound fits the longest Slack emoji media ID hex-encoded: a type
// byte and three length-prefixed strings of at most 16, 100 and 32 bytes,
// 152 bytes or 304 hex digits.
var customEmojiKey = regexp.MustCompile(`^mxc://[A-Za-z0-9.-]{1,64}/[A-Za-z0-9_-]{1,304}$`)

// IsCustomEmojiKey reports whether s has the shape of a custom emoji's key.
// Whether the Network knows the emoji is the Session's to say
// (CustomEmoji).
func IsCustomEmojiKey(s string) bool { return customEmojiKey.MatchString(s) }

// namedEmojiKey is the shape of a custom emoji's key kept by its name,
// ":name:", as Roam names a reaction (its emojiText): the rule Roam's app
// holds a custom emoji's name to.
var namedEmojiKey = regexp.MustCompile(`^:[0-9a-z_+-]{1,32}:$`)

// IsNamedEmojiKey reports whether s has the shape of a custom emoji's key
// kept by its name, such as ":invented:". The name alone doesn't say which
// picture: the Session knows that by the Chat (CustomEmoji).
func IsNamedEmojiKey(s string) bool { return namedEmojiKey.MatchString(s) }

// maxEmojiBytes is the most bytes one reaction may hold. The longest emoji
// in use, a kiss or couple with two skin tones joined by ZWJ, is 35 bytes.
const maxEmojiBytes = 40

// IsReactionEmoji reports whether s is one emoji grapheme and nothing else:
// one emoji, or a flag of two regional indicators, or a keycap, or emoji
// joined by ZWJ, with its skin tone and presentation marks. A reaction is
// sent as this string, and on some Networks end to end, so anything longer
// or with a letter, digit, space or mark of punctuation outside a keycap is
// refused: it would carry text.
func IsReactionEmoji(s string) bool {
	if s == "" || len(s) > maxEmojiBytes || !utf8.ValidString(s) {
		return false
	}
	runes := []rune(s)
	if isKeycap(runes) {
		return true
	}
	if isFlag(runes) {
		return true
	}
	bases := 0
	var prev rune
	for i, r := range runes {
		switch {
		case r == zwj:
			if i == 0 || prev == zwj {
				return false
			}
		case r == vs15 || r == vs16 || isSkinTone(r) || isTag(r):
			if i == 0 {
				return false
			}
		case isRegional(r):
			// A regional indicator alone is a flag's half; isFlag took
			// the whole pair.
			return false
		case isEmojiBase(r):
			if bases > 0 && prev != zwj {
				// A second emoji not joined to the first is a second
				// grapheme.
				return false
			}
			bases++
		default:
			return false
		}
		prev = r
	}
	return bases > 0 && prev != zwj
}

const (
	zwj    = '‍'
	vs15   = '︎'
	vs16   = '️'
	keycap = '⃣'
)

// isEmojiBase is a symbol an emoji starts from. Most are in Unicode's "other
// symbol" class; arrows and play buttons are math symbols past ASCII, and a
// few emoji are in neither class. The pictographic blocks count whole, so an
// emoji newer than Go's Unicode tables still reads as one.
func isEmojiBase(r rune) bool {
	switch r {
	case 0x203c, 0x2049, 0x2139, 0x3030, 0x303d:
		return true
	}
	if r >= 0x1f000 && r <= 0x1faff {
		return true
	}
	return unicode.Is(unicode.So, r) || (r >= 0x2000 && unicode.Is(unicode.Sm, r))
}

func isSkinTone(r rune) bool { return r >= 0x1f3fb && r <= 0x1f3ff }
func isTag(r rune) bool      { return r >= 0xe0020 && r <= 0xe007f }
func isRegional(r rune) bool { return r >= 0x1f1e6 && r <= 0x1f1ff }

// isKeycap is one of 0-9, # or *, an optional VS16 and the keycap mark.
func isKeycap(rs []rune) bool {
	if len(rs) < 2 || len(rs) > 3 || rs[len(rs)-1] != keycap {
		return false
	}
	if len(rs) == 3 && rs[1] != vs16 {
		return false
	}
	b := rs[0]
	return (b >= '0' && b <= '9') || b == '#' || b == '*'
}

func isFlag(rs []rune) bool {
	return len(rs) == 2 && isRegional(rs[0]) && isRegional(rs[1])
}
