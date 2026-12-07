package store

import "testing"

// A part an edit took away comes back when a later edit adds it again,
// while another part of its message is still there. A part of a message
// removed whole stays removed.
func TestRestorePart(t *testing.T) {
	st := openTemp(t)
	const chat = "invented-chat"
	if err := st.EnsureChat(chat, "", ""); err != nil {
		t.Fatal(err)
	}
	msgs := []Message{
		{Chat: chat, ID: "m1", Part: "", Ref: "$cap", Kind: "text", Text: "invented caption", TS: 1},
		{Chat: chat, ID: "m1", Part: "item-1", Ref: "$file", Kind: "file", TS: 1},
		{Chat: chat, ID: "m2", Part: "", Ref: "$m2", Kind: "text", Text: "invented removed", TS: 2},
	}
	if _, err := st.InsertMessages(msgs, false); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkGone("$cap"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkGoneByID(chat, "m2"); err != nil {
		t.Fatal(err)
	}
	back := Message{Chat: chat, ID: "m1", Part: "", Ref: "$cap2", Kind: "text", Text: "invented again", TS: 1, MentionsMe: true}
	if ok, err := st.RestorePart(back, 5); err != nil || !ok {
		t.Fatalf("RestorePart of an edit's part: %v %v", ok, err)
	}
	m, err := st.GetMessage(chat, "m1", "")
	if err != nil || m == nil || m.Gone || m.Text != "invented again" || m.Ref != "$cap2" || m.EditedTS != 5 || !m.MentionsMe {
		t.Errorf("the part added again: %+v %v", m, err)
	}
	if ok, err := st.RestorePart(Message{Chat: chat, ID: "m2", Part: "", Ref: "$m2b", Kind: "text", Text: "invented removed"}, 6); err != nil || ok {
		t.Errorf("RestorePart of a message removed whole: %v %v", ok, err)
	}
	if m, _ := st.GetMessage(chat, "m2", ""); m == nil || !m.Gone || m.Text != "" {
		t.Errorf("a message removed whole: %+v", m)
	}
}
