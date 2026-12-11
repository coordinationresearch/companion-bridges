package store

import (
	"path/filepath"
	"testing"
)

// A channel mark, a message's mention and a reply's thread mark are kept
// with the store, read back with the Chat and the message or kept out of
// its unread, removed with the Chat, and carried by a join. A Chat that is
// no channel and a message that mentions no one read as before.
func TestChannelsAndMentionsAreKept(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for _, c := range []string{"T0INVENTED-C0INVENTED", "T0INVENTED-D0INVENTED"} {
		if err := st.EnsureChat(c, "", "group"); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.MarkChannel("T0INVENTED-C0INVENTED", true); err != nil {
		t.Fatal(err)
	}
	// Marking a Chat the store doesn't hold makes none.
	if err := st.MarkChannel("T0INVENTED-C0NOTHERE", true); err != nil {
		t.Fatal(err)
	}
	if c, _ := st.GetChat("T0INVENTED-C0NOTHERE"); c != nil {
		t.Errorf("MarkChannel made a Chat: %+v", c)
	}
	chats, err := st.ListChats(nil, 10, false)
	if err != nil || len(chats) != 2 {
		t.Fatalf("ListChats: %v %v", chats, err)
	}
	for _, c := range chats {
		if c.Channel != (c.ID == "T0INVENTED-C0INVENTED") {
			t.Errorf("%s: channel %v", c.ID, c.Channel)
		}
	}
	msgs := []Message{
		{Chat: "T0INVENTED-C0INVENTED", ID: "1000.000001", Sender: "t0invented-u0someone", TS: 1000, Kind: "text", Text: "invented", MentionsMe: true},
		{Chat: "T0INVENTED-C0INVENTED", ID: "2000.000001", Sender: "t0invented-u0someone", TS: 2000, Kind: "text", Text: "invented"},
		{Chat: "T0INVENTED-C0INVENTED", ID: "3000.000001", Sender: "t0invented-u0someone", TS: 3000, Kind: "text", Text: "invented", MentionsMe: true, ThreadOnly: true},
	}
	if _, err := st.InsertMessages(msgs, true); err != nil {
		t.Fatal(err)
	}
	if c, _ := st.GetChat("T0INVENTED-C0INVENTED"); c == nil || c.Unread != 2 {
		t.Errorf("a reply kept in its thread counted: %+v", c)
	}
	if n, _ := st.UnreadAfter("T0INVENTED-C0INVENTED", 0); n != 2 {
		t.Errorf("unread after: %d, want 2", n)
	}
	if n, _ := st.UnreadMentions("T0INVENTED-C0INVENTED"); n != 1 {
		t.Errorf("unread mentions: %d, want 1", n)
	}
	page, _ := st.Page("T0INVENTED-C0INVENTED", nil, 10)
	if len(page) != 3 || page[1].MentionsMe || !page[2].MentionsMe {
		t.Fatalf("page: %+v", page)
	}
	if m, _ := st.GetMessage("T0INVENTED-C0INVENTED", "1000.000001", ""); m == nil || !m.MentionsMe {
		t.Errorf("GetMessage: %+v", m)
	}

	// A join carries both into another store.
	other, err := Open(filepath.Join(dir, "other.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	st.Close()
	if err := other.JoinHistory(filepath.Join(dir, "messages.db")); err != nil {
		t.Fatal(err)
	}
	if c, _ := other.GetChat("T0INVENTED-C0INVENTED"); c == nil || !c.Channel {
		t.Errorf("after the join: %+v", c)
	}
	if m, _ := other.GetMessage("T0INVENTED-C0INVENTED", "1000.000001", ""); m == nil || !m.MentionsMe {
		t.Errorf("after the join: %+v", m)
	}
	if n, _ := other.UnreadAfter("T0INVENTED-C0INVENTED", 0); n != 2 {
		t.Errorf("after the join, unread after: %d, want 2", n)
	}

	// Unmarking and removing the Chat clear both.
	if err := other.MarkChannel("T0INVENTED-C0INVENTED", false); err != nil {
		t.Fatal(err)
	}
	if c, _ := other.GetChat("T0INVENTED-C0INVENTED"); c.Channel {
		t.Error("the mark stayed")
	}
	other.MarkChannel("T0INVENTED-C0INVENTED", true)
	if err := other.DeleteChat("T0INVENTED-C0INVENTED"); err != nil {
		t.Fatal(err)
	}
	var channels, mentions, replies int
	other.db.QueryRow(`SELECT COUNT(*) FROM channels`).Scan(&channels)
	other.db.QueryRow(`SELECT COUNT(*) FROM mentions`).Scan(&mentions)
	other.db.QueryRow(`SELECT COUNT(*) FROM thread_replies`).Scan(&replies)
	if channels != 0 || mentions != 0 || replies != 0 {
		t.Errorf("after removing the Chat: %d channel marks, %d mentions, %d thread replies", channels, mentions, replies)
	}
}

// UnreadMentions counts the unread messages from other people that mention
// the account: not the ones read, removed or the account's own.
func TestUnreadMentions(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	chat := "T0INVENTED-C0INVENTED"
	st.EnsureChat(chat, "", "group")
	count := func() int {
		t.Helper()
		n, err := st.UnreadMentions(chat)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n, _ := st.UnreadMentions("T0INVENTED-C0NOTHERE"); n != 0 {
		t.Errorf("a Chat the store doesn't hold: %d", n)
	}
	// Read history: none of it is unread.
	st.InsertMessages([]Message{{Chat: chat, ID: "100", Sender: "t0invented-u0someone", TS: 100, Kind: "text", MentionsMe: true}}, false)
	if got := count(); got != 0 {
		t.Errorf("read history counts %d", got)
	}
	// Two unread mentions, an unread message that mentions no one, and one
	// from the account itself.
	st.InsertMessages([]Message{
		{Chat: chat, ID: "200", Sender: "t0invented-u0someone", TS: 200, Kind: "text", MentionsMe: true},
		{Chat: chat, ID: "300", Sender: "t0invented-u0someone", TS: 300, Kind: "text"},
		{Chat: chat, ID: "350", Sender: "t0invented-u0invented", FromMe: true, TS: 350, Kind: "text"},
		{Chat: chat, ID: "400", Sender: "t0invented-u0someone", TS: 400, Kind: "text", MentionsMe: true},
	}, true)
	if got := count(); got != 2 {
		t.Errorf("unread mentions %d, want 2", got)
	}
	// Read up to the first of them.
	if _, err := st.SetChatRead(chat, "200", 200); err != nil {
		t.Fatal(err)
	}
	if got := count(); got != 1 {
		t.Errorf("after reading to 200: %d, want 1", got)
	}
	// Marked read altogether.
	st.SetChatUnread(chat, 0)
	if got := count(); got != 0 {
		t.Errorf("with nothing unread: %d", got)
	}
}

// A message of several parts is one unread message and at most one unread
// mention, live or counted again on a read, so the unread count and the
// mention count agree with UnreadAfter.
func TestUnreadCountsEachMessageOnce(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	chat := "T0INVENTED-C0INVENTED"
	st.EnsureChat(chat, "", "group")
	from := "t0invented-u0someone"
	if _, err := st.InsertMessages([]Message{
		{Chat: chat, ID: "100", Part: "", Sender: from, TS: 100, Kind: "text", MentionsMe: true},
		{Chat: chat, ID: "100", Part: "file-1", Sender: from, TS: 100, Kind: "image", MentionsMe: true},
		{Chat: chat, ID: "100", Part: "file-2", Sender: from, TS: 100, Kind: "image", MentionsMe: true},
		{Chat: chat, ID: "200", Sender: from, TS: 200, Kind: "text"},
	}, true); err != nil {
		t.Fatal(err)
	}
	// A part that arrives later is no new message either.
	if _, err := st.InsertMessages([]Message{{Chat: chat, ID: "200", Part: "file-1", Sender: from, TS: 200, Kind: "image"}}, true); err != nil {
		t.Fatal(err)
	}
	c, _ := st.GetChat(chat)
	after, _ := st.UnreadAfter(chat, 0)
	if c.Unread != 2 || after != 2 {
		t.Errorf("unread %d, unread after the start %d, want 2", c.Unread, after)
	}
	if n, err := st.UnreadMentions(chat); err != nil || n != 1 {
		t.Errorf("unread mentions %d, %v, want 1", n, err)
	}
}
