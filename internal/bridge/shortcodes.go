package bridge

import (
	"io"
	"strings"

	"golang.org/x/net/html"
)

// withEmoji puts each emoji :shortcode: in a message's text and formatted
// text in its emoji's place, on a Network that has them (ShortcodeNetwork).
// A shortcode that names no emoji, such as a workspace's own, stays.
func (m *matrix) withEmoji(text, formatted string) (string, string) {
	if m.emoji == nil {
		return text, formatted
	}
	return replaceShortcodes(text, m.emoji), replaceShortcodesInHTML(formatted, m.emoji)
}

// maxShortcode is the longest shortcode looked up. Slack's names are at most
// 100 characters, and a skin tone adds 13.
const maxShortcode = 120

// replaceShortcodes replaces each :name: in s that emoji knows. A name is
// letters, digits and "_", "-", "+" and "'", as Slack's are. A colon that
// ends a name that is not an emoji can start the next one, so "10:30:bell:"
// still finds the bell. A skin tone written after its emoji,
// ":wave::skin-tone-3:", makes one emoji when the two have one.
func replaceShortcodes(s string, emoji func(string) string) string {
	if strings.Count(s, ":") < 2 {
		return s
	}
	var b strings.Builder
	done := 0 // s[:done] is written to b
	start := strings.IndexByte(s, ':')
	for start >= 0 {
		end := strings.IndexByte(s[start+1:], ':')
		if end < 0 {
			break
		}
		end += start + 1
		name := s[start+1 : end]
		e := ""
		if shortcodeName(name) {
			e = emoji(name)
		}
		if e == "" {
			start = end
			continue
		}
		if tone, n := skinTone(s[end+1:]); tone != "" {
			if both := emoji(name + "::" + tone); both != "" {
				e, end = both, end+n
			}
		}
		b.WriteString(s[done:start])
		b.WriteString(e)
		done = end + 1
		next := strings.IndexByte(s[done:], ':')
		if next < 0 {
			break
		}
		start = done + next
	}
	if done == 0 {
		return s
	}
	b.WriteString(s[done:])
	return b.String()
}

func shortcodeName(name string) bool {
	if name == "" || len(name) > maxShortcode {
		return false
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '_', r == '-', r == '+', r == '\'':
		default:
			return false
		}
	}
	return true
}

// skinTone reads ":skin-tone-N:" at the start of s, and answers the tone's
// name and how many bytes it takes.
func skinTone(s string) (string, int) {
	const prefix = ":skin-tone-"
	if len(s) < len(prefix)+2 || !strings.HasPrefix(s, prefix) {
		return "", 0
	}
	d := s[len(prefix)]
	if d < '2' || d > '6' || s[len(prefix)+1] != ':' {
		return "", 0
	}
	return s[1 : len(prefix)+1], len(prefix) + 2
}

// replaceShortcodesInHTML replaces shortcodes in the text of an HTML
// fragment, and leaves everything else byte for byte: tags and their
// attributes, such as a workspace emoji's alt text or a link, and the text
// of code, which Slack shows as typed.
func replaceShortcodesInHTML(s string, emoji func(string) string) string {
	if strings.Count(s, ":") < 2 {
		return s
	}
	z := html.NewTokenizer(strings.NewReader(s))
	var b strings.Builder
	code := 0
	for {
		tt := z.Next()
		if tt == html.ErrorToken {
			if z.Err() != io.EOF {
				return s
			}
			return b.String()
		}
		// Raw is the token's own bytes; TagName may change them, so they
		// are written first.
		raw := z.Raw()
		if tt == html.TextToken && code == 0 {
			b.WriteString(replaceShortcodes(string(raw), emoji))
			continue
		}
		b.Write(raw)
		if tt != html.StartTagToken && tt != html.EndTagToken {
			continue
		}
		name, _ := z.TagName()
		if tag := string(name); tag != "code" && tag != "pre" {
			continue
		}
		if tt == html.StartTagToken {
			code++
		} else if code > 0 {
			code--
		}
	}
}
