package store

import (
	"path/filepath"
	"testing"
)

// A message keeps its formatted text beside its text through an edit and a
// part added again, and drops it with the text when it is removed or edited
// to plain text.
func TestMessageHTML(t *testing.T) {
	st := openTemp(t)
	const chat = "invented-chat"
	if err := st.EnsureChat(chat, "", ""); err != nil {
		t.Fatal(err)
	}
	msgs := []Message{
		{Chat: chat, ID: "m1", Ref: "$m1", Sender: "invented-bot", Kind: "text", Text: "**hi**", HTML: "<strong>hi</strong>", TS: 1},
		{Chat: chat, ID: "m2", Ref: "$m2", Kind: "text", Text: "plain", TS: 2},
		{Chat: chat, ID: "m3", Part: "", Ref: "$cap", Kind: "text", Text: "_cap_", HTML: "<em>cap</em>", TS: 3},
		{Chat: chat, ID: "m3", Part: "item-1", Ref: "$file", Kind: "file", TS: 3},
	}
	if _, err := st.InsertMessages(msgs, false); err != nil {
		t.Fatal(err)
	}
	get := func(id, part string) *Message {
		t.Helper()
		m, err := st.GetMessage(chat, id, part)
		if err != nil || m == nil {
			t.Fatalf("%s: %v", id, err)
		}
		return m
	}
	if m := get("m1", ""); m.HTML != "<strong>hi</strong>" || m.Text != "**hi**" {
		t.Errorf("stored: %+v", m)
	}
	if m := get("m2", ""); m.HTML != "" {
		t.Errorf("a plain message: %+v", m)
	}
	if ok, err := st.EditLiveMessageByID(chat, "m1", "", "**bye**", "<strong>bye</strong>", 5); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if m := get("m1", ""); m.HTML != "<strong>bye</strong>" || m.Text != "**bye**" {
		t.Errorf("edited: %+v", m)
	}
	if ok, err := st.EditLiveMessageByID(chat, "m1", "", "bye", "", 6); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if m := get("m1", ""); m.HTML != "" {
		t.Errorf("edited to plain text: %+v", m)
	}
	if err := st.MarkGone("$cap"); err != nil {
		t.Fatal(err)
	}
	if m := get("m3", ""); m.HTML != "" || !m.Gone {
		t.Errorf("a removed caption: %+v", m)
	}
	back := Message{Chat: chat, ID: "m3", Ref: "$cap2", Kind: "text", Text: "_again_", HTML: "<em>again</em>", TS: 3}
	if ok, err := st.RestorePart(back, 7); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if m := get("m3", ""); m.HTML != "<em>again</em>" {
		t.Errorf("a caption added again: %+v", m)
	}
	if _, err := st.MarkGoneByID(chat, "m3"); err != nil {
		t.Fatal(err)
	}
	if m := get("m3", ""); m.HTML != "" {
		t.Errorf("a message removed whole: %+v", m)
	}
	if ok, err := st.IsSender(chat, "invented-bot"); err != nil || !ok {
		t.Errorf("IsSender of a sender: %v %v", ok, err)
	}
	if ok, err := st.IsSender(chat, "invented-nobody"); err != nil || ok {
		t.Errorf("IsSender of someone who sent nothing: %v %v", ok, err)
	}
}

// A file an earlier head made, at this layout but with no html column,
// opens and takes the column. A removed part whose formatted text an
// earlier head left behind loses it when the file opens.
func TestHTMLColumnIsAddedWhenAFileOpens(t *testing.T) {
	path := filepath.Join(t.TempDir(), "messages.db")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.Exec(`ALTER TABLE messages DROP COLUMN html`); err != nil {
		t.Fatal(err)
	}
	// An earlier head names every column it writes.
	if _, err := st.db.Exec(`INSERT INTO messages (chat, id, part, ref, sender, from_me, ts, kind, text, reply_to, file, edited_ts)
		VALUES ('invented-chat', 'm1', '', '$m1', 'invented', 0, 1, 'text', 'old', '', '', 0)`); err != nil {
		t.Fatal(err)
	}
	st.Close()
	if st, err = Open(path); err != nil {
		t.Fatal(err)
	}
	if m, err := st.GetMessage("invented-chat", "m1", ""); err != nil || m == nil || m.Text != "old" || m.HTML != "" {
		t.Fatalf("the earlier head's message: %+v %v", m, err)
	}
	// An earlier head's removal drops the text and leaves the html.
	if _, err := st.db.Exec(`UPDATE messages SET html = '<b>old</b>'`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.Exec(`UPDATE messages SET gone = 1, text = '', file = ''`); err != nil {
		t.Fatal(err)
	}
	st.Close()
	if st, err = Open(path); err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if m, _ := st.GetMessage("invented-chat", "m1", ""); m == nil || m.HTML != "" {
		t.Errorf("a removed part kept its formatted text: %+v", m)
	}
}
