package bridge

import (
	"context"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// htmlEvent is textEvent with the connector's formatted body.
func htmlEvent(m *matrix, msgID, text, formatted string, ts int64) (*event.Event, *bridgev2.MatrixSendExtra) {
	evt, extra := textEvent(m, m.GhostIntent(fixtureOther).GetMXID(), msgID, text, ts)
	c := evt.Content.Parsed.(*event.MessageEventContent)
	c.Format, c.FormattedBody = event.FormatHTML, formatted
	return evt, extra
}

func standInRoom(t *testing.T, m *matrix) id.RoomID {
	t.Helper()
	room := m.GenerateDeterministicRoomID(networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount})
	if _, err := m.BotIntent().CreateRoom(context.Background(), &mautrix.ReqCreateRoom{BeeperLocalRoomID: room}); err != nil {
		t.Fatal(err)
	}
	return room
}

// The connector's formatted body is kept beside the plain body, for a live
// message, a run of history, an edit and a file's caption. A file with no
// caption and a location have none, and neither does a message the
// connector gave no formatting.
func TestStandInKeepsFormattedText(t *testing.T) {
	ctx := context.Background()
	m, _ := newStandIn(t)
	room := standInRoom(t, m)
	ghost := m.GhostIntent(fixtureOther)
	send := func(evt *event.Event, extra *bridgev2.MatrixSendExtra) {
		t.Helper()
		if _, err := ghost.SendMessage(ctx, room, evt.Type, &evt.Content, extra); err != nil {
			t.Fatal(err)
		}
	}
	html := func(msgID, part string) (string, string) {
		t.Helper()
		msg, err := m.st.GetMessage(fixtureChat, msgID, part)
		if err != nil || msg == nil {
			t.Fatalf("%s: %v", msgID, err)
		}
		return msg.Text, msg.HTML
	}

	send(htmlEvent(m, "live", "**Name:** Invented", "<strong>Name:</strong> Invented", 1000))
	if text, got := html("live", ""); text != "**Name:** Invented" || got != "<strong>Name:</strong> Invented" {
		t.Errorf("a live message: %q %q", text, got)
	}
	send(textEvent(m, ghost.GetMXID(), "plain", "invented", 1100))
	if _, got := html("plain", ""); got != "" {
		t.Errorf("a plain message: %q", got)
	}

	// History.
	h1, x1 := htmlEvent(m, "old", "_old_", "<em>old</em>", 500)
	if _, err := m.BatchSend(ctx, room, &mautrix.ReqBeeperBatchSend{Events: []*event.Event{h1}}, []*bridgev2.MatrixSendExtra{x1}); err != nil {
		t.Fatal(err)
	}
	if _, got := html("old", ""); got != "<em>old</em>" {
		t.Errorf("history: %q", got)
	}

	// An edit with formatting, then one without.
	edit := func(target, text, formatted string, ts int64) {
		t.Helper()
		ref, _ := m.st.GetMessage(fixtureChat, target, "")
		nc := &event.MessageEventContent{MsgType: event.MsgText, Body: text}
		if formatted != "" {
			nc.Format, nc.FormattedBody = event.FormatHTML, formatted
		}
		c := &event.MessageEventContent{MsgType: event.MsgText, Body: "* " + text, NewContent: nc,
			RelatesTo: &event.RelatesTo{Type: event.RelReplace, EventID: id.EventID(ref.Ref)}}
		extra := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: networkid.MessageID(target), SenderID: fixtureOther, Timestamp: time.UnixMilli(ts)}}
		send(&event.Event{Type: event.EventMessage, Content: event.Content{Parsed: c}}, extra)
	}
	edit("live", "**Name:** Edited", "<strong>Name:</strong> Edited", 2000)
	if text, got := html("live", ""); text != "**Name:** Edited" || got != "<strong>Name:</strong> Edited" {
		t.Errorf("an edit: %q %q", text, got)
	}
	edit("live", "plain now", "", 2100)
	if _, got := html("live", ""); got != "" {
		t.Errorf("an edit to plain text: %q", got)
	}

	// Files.
	file := func(msgID, body, name, formatted string, msgType event.MessageType) {
		t.Helper()
		c := &event.MessageEventContent{MsgType: msgType, Body: body, FileName: name, URL: "mxc://companion.local/invented"}
		if formatted != "" {
			c.Format, c.FormattedBody = event.FormatHTML, formatted
		}
		extra := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: networkid.MessageID(msgID), SenderID: fixtureOther, Timestamp: time.UnixMilli(3000)}}
		send(&event.Event{Type: event.EventMessage, Content: event.Content{Parsed: c}}, extra)
	}
	file("captioned", "**look**", "invented.png", "<strong>look</strong>", event.MsgImage)
	if text, got := html("captioned", ""); text != "**look**" || got != "<strong>look</strong>" {
		t.Errorf("a caption: %q %q", text, got)
	}
	file("bare", "invented.png", "invented.png", "<b>invented.png</b>", event.MsgImage)
	if text, got := html("bare", ""); text != "" || got != "" {
		t.Errorf("a file with no caption: %q %q", text, got)
	}

	loc := &event.MessageEventContent{MsgType: event.MsgLocation, Body: "Invented Place", GeoURI: "geo:1,2",
		Format: event.FormatHTML, FormattedBody: "<b>Invented Place</b>"}
	send(&event.Event{Type: event.EventMessage, Content: event.Content{Parsed: loc}},
		&bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: "loc", SenderID: fixtureOther, Timestamp: time.UnixMilli(4000)}})
	if text, got := html("loc", ""); text != "Invented Place\ngeo:1,2" || got != "" {
		t.Errorf("a location: %q %q", text, got)
	}
}

// On a Network with emoji shortcodes, a shortcode in a message's text and
// formatted text becomes its emoji, in a header block as the Owner saw it
// and in an edit. A workspace's own emoji stays a shortcode. Elsewhere
// nothing changes.
func TestStandInPutsSlackEmojiInPlace(t *testing.T) {
	ctx := context.Background()
	for _, slack := range []bool{true, false} {
		m, _ := newStandIn(t)
		if slack {
			m.emoji = Slack{}.Emoji
		}
		room := standInRoom(t, m)
		evt, extra := htmlEvent(m, "m1", "# :bell: Invented reminder :invented-party:",
			"<h1>:bell: Invented reminder :invented-party:</h1>", 1000)
		if _, err := m.GhostIntent(fixtureOther).SendMessage(ctx, room, evt.Type, &evt.Content, extra); err != nil {
			t.Fatal(err)
		}
		msg, _ := m.st.GetMessage(fixtureChat, "m1", "")
		wantText, wantHTML := "# :bell: Invented reminder :invented-party:", "<h1>:bell: Invented reminder :invented-party:</h1>"
		if slack {
			wantText, wantHTML = "# 🔔 Invented reminder :invented-party:", "<h1>🔔 Invented reminder :invented-party:</h1>"
		}
		if msg == nil || msg.Text != wantText || msg.HTML != wantHTML {
			t.Errorf("slack %v: %+v", slack, msg)
		}

		c := &event.MessageEventContent{MsgType: event.MsgText, Body: "* :earth_africa: edited",
			NewContent: &event.MessageEventContent{MsgType: event.MsgText, Body: ":earth_africa: edited", Format: event.FormatHTML, FormattedBody: "<p>:earth_africa: edited</p>"},
			RelatesTo:  &event.RelatesTo{Type: event.RelReplace, EventID: id.EventID(msg.Ref)}}
		edit := &bridgev2.MatrixSendExtra{MessageMeta: &database.Message{ID: "m1", SenderID: fixtureOther, Timestamp: time.UnixMilli(2000)}}
		if _, err := m.GhostIntent(fixtureOther).SendMessage(ctx, room, event.EventMessage, &event.Content{Parsed: c}, edit); err != nil {
			t.Fatal(err)
		}
		msg, _ = m.st.GetMessage(fixtureChat, "m1", "")
		wantText, wantHTML = ":earth_africa: edited", "<p>:earth_africa: edited</p>"
		if slack {
			earth := Slack{}.Emoji("earth_africa")
			wantText, wantHTML = earth+" edited", "<p>"+earth+" edited</p>"
		}
		if msg == nil || msg.Text != wantText || msg.HTML != wantHTML {
			t.Errorf("slack %v, the edit: %+v", slack, msg)
		}
	}
}

// Slack's Network opens with its emoji list; WhatsApp's has none.
func TestSlackOpensWithShortcodes(t *testing.T) {
	sess, _, _ := openSlack(t)
	if sess.mx.emoji == nil || sess.mx.emoji("bell") != "🔔" {
		t.Error("Slack's stand-in has no emoji list")
	}
	if _, ok := Adapter(WhatsApp{}).(ShortcodeNetwork); ok {
		t.Error("WhatsApp has shortcodes")
	}
}

func TestReplaceShortcodes(t *testing.T) {
	emoji := Slack{}.Emoji
	for _, c := range []struct{ in, want string }{
		{":bell: hi", "🔔 hi"},
		{"no colons", "no colons"},
		{"one: colon", "one: colon"},
		{":invented-party: stays", ":invented-party: stays"},
		{"at 10:30:bell:", "at 10:30🔔"},
		{"Name::bell:", "Name:🔔"},
		{"a :bell::bell: b", "a 🔔🔔 b"},
		{":wave::skin-tone-3:", emoji("wave::skin-tone-3")},
		{":wave::skin-tone-9:", "👋:skin-tone-9:"},
		{": spaced :", ": spaced :"},
		{"https://example.com/a:b", "https://example.com/a:b"},
	} {
		if got := replaceShortcodes(c.in, emoji); got != c.want {
			t.Errorf("%q: %q, want %q", c.in, got, c.want)
		}
	}
}

// In HTML only text changes. A tag's attributes, such as a workspace
// emoji's alt text or a link, stay byte for byte, and so does code.
func TestReplaceShortcodesInHTML(t *testing.T) {
	emoji := Slack{}.Emoji
	for _, c := range []struct{ in, want string }{
		{"<h1>:bell: Invented</h1>", "<h1>🔔 Invented</h1>"},
		{`<p><strong>Name:</strong><br>:bell:</p>`, `<p><strong>Name:</strong><br>🔔</p>`},
		{`<img alt=":bell:" src="mxc://x/y"> :bell:`, `<img alt=":bell:" src="mxc://x/y"> 🔔`},
		{`<a href="https://example.com/:bell:">:bell:</a>`, `<a href="https://example.com/:bell:">🔔</a>`},
		{"<code>:bell:</code> :bell:", "<code>:bell:</code> 🔔"},
		{"<pre><code>:bell:</code></pre>:bell:", "<pre><code>:bell:</code></pre>🔔"},
		{"a &amp; :bell: &lt;b&gt;", "a &amp; 🔔 &lt;b&gt;"},
		{"", ""},
	} {
		if got := replaceShortcodesInHTML(c.in, emoji); got != c.want {
			t.Errorf("%q: %q, want %q", c.in, got, c.want)
		}
	}
}
