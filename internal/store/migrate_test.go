package store

import (
	"path/filepath"
	"testing"
)

// schemaAt1ea3add is messages.db exactly as head 1ea3add made it, copied
// here so the test does not follow later changes to the program's own copy.
const schemaAt1ea3add = `
CREATE TABLE IF NOT EXISTS chats (
	id TEXT PRIMARY KEY,
	receiver TEXT NOT NULL DEFAULT '',
	name TEXT NOT NULL DEFAULT '',
	kind TEXT NOT NULL DEFAULT '',
	unread INTEGER NOT NULL DEFAULT 0,
	last_ts INTEGER NOT NULL DEFAULT 0,
	muted_until INTEGER NOT NULL DEFAULT 0,
	tag TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS messages (
	chat TEXT NOT NULL,
	id TEXT NOT NULL,
	part TEXT NOT NULL DEFAULT '',
	ref TEXT NOT NULL DEFAULT '',
	sender TEXT NOT NULL DEFAULT '',
	from_me INTEGER NOT NULL DEFAULT 0,
	ts INTEGER NOT NULL DEFAULT 0,
	kind TEXT NOT NULL DEFAULT '',
	text TEXT NOT NULL DEFAULT '',
	reply_to TEXT NOT NULL DEFAULT '',
	file TEXT NOT NULL DEFAULT '',
	edited_ts INTEGER NOT NULL DEFAULT 0,
	gone INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (chat, id, part)
);
CREATE INDEX IF NOT EXISTS messages_page ON messages (chat, ts DESC, id DESC);
CREATE INDEX IF NOT EXISTS messages_ref ON messages (ref);
CREATE TABLE IF NOT EXISTS reactions (
	chat TEXT NOT NULL,
	message TEXT NOT NULL,
	sender TEXT NOT NULL,
	emoji TEXT NOT NULL,
	ref TEXT NOT NULL DEFAULT '',
	from_me INTEGER NOT NULL DEFAULT 0,
	ts INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (chat, message, sender, emoji)
);
CREATE INDEX IF NOT EXISTS reactions_ref ON reactions (ref);
CREATE TABLE IF NOT EXISTS contacts (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL DEFAULT ''
);
`

// Fixture IDs. The 555 numbers are not real.
const (
	oldChat  = "15555550123@s.whatsapp.net"
	oldOther = "15555550123"
	oldSelf  = "15555550100"
)

// A folder made by head 1ea3add must open with everything it held, and
// then take members and reactions on parts.
func TestDatabaseFromTheOldSchemaOpensAndKeepsEverything(t *testing.T) {
	path := filepath.Join(t.TempDir(), "messages.db")
	old, err := OpenDB(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		schemaAt1ea3add,
		`INSERT INTO chats (id, receiver, name, kind, unread, last_ts, muted_until, tag) VALUES ('` + oldChat + `', '` + oldSelf + `', 'Fixture Person', 'dm', 2, 3000, 77, 'm.favourite')`,
		`INSERT INTO messages (chat, id, part, ref, sender, from_me, ts, kind, text, reply_to, file, edited_ts, gone) VALUES
			('` + oldChat + `', 'm1', '', '$1', '` + oldOther + `', 0, 1000, 'text', 'one', '', '', 0, 0),
			('` + oldChat + `', 'm2', 'a', '$2a', '` + oldSelf + `', 1, 3000, 'text', 'two', 'm1', '', 3500, 0),
			('` + oldChat + `', 'm2', 'b', '$2b', '` + oldSelf + `', 1, 3000, 'image', '', '', '{"name":"fixture.png","uri":"mxc://companion.local/abc"}', 0, 0)`,
		`INSERT INTO reactions (chat, message, sender, emoji, ref, from_me, ts) VALUES
			('` + oldChat + `', 'm1', '` + oldSelf + `', '+', '$r1', 1, 1100),
			('` + oldChat + `', 'm2', '` + oldOther + `', '+', '$r2', 0, 3100)`,
		`INSERT INTO contacts (id, name) VALUES ('` + oldOther + `', 'Fixture Person')`,
	} {
		if _, err := old.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	check := func(s *Store) {
		t.Helper()
		c, err := s.GetChat(oldChat)
		if err != nil || c == nil || *c != (Chat{ID: oldChat, Receiver: oldSelf, Name: "Fixture Person", Kind: "dm", Unread: 2, LastTS: 3000, MutedUntil: 77, Tag: "m.favourite"}) {
			t.Fatalf("the Chat: %+v %v", c, err)
		}
		page, err := s.Page(oldChat, nil, 10)
		if err != nil || len(page) != 3 {
			t.Fatalf("the messages: %d %v", len(page), err)
		}
		a, b, one := page[0], page[1], page[2]
		if a.ID != "m2" || a.Part != "a" || a.Text != "two" || a.Ref != "$2a" || !a.FromMe || a.EditedTS != 3500 || a.ReplyTo != "m1" {
			t.Errorf("message m2 part a: %+v", a)
		}
		if b.Part != "b" || b.Kind != "image" || b.File == nil || b.File.Name != "fixture.png" || b.File.URI != "mxc://companion.local/abc" {
			t.Errorf("message m2 part b: %+v", b)
		}
		if one.ID != "m1" || one.Text != "one" || one.Sender != oldOther {
			t.Errorf("message m1: %+v", one)
		}
		// A reaction from before parts were kept shows on the first part only.
		if len(one.Reactions) != 1 || one.Reactions[0].Ref != "$r1" || !one.Reactions[0].FromMe || one.Reactions[0].TS != 1100 {
			t.Errorf("the reaction on m1: %+v", one.Reactions)
		}
		if len(a.Reactions) != 1 || a.Reactions[0].Sender != oldOther || len(b.Reactions) != 0 {
			t.Errorf("the reaction on m2: first part %+v, second part %+v", a.Reactions, b.Reactions)
		}
		if s.ContactName(oldOther) != "Fixture Person" {
			t.Error("the contact's name was lost")
		}
		if chats, messages, _ := s.Counts(); chats != 1 || messages != 3 {
			t.Errorf("counts: %d Chats, %d messages", chats, messages)
		}
	}

	s, err := Open(path)
	if err != nil {
		t.Fatalf("a database from the old schema does not open: %v", err)
	}
	check(s)
	// The new tables take rows.
	if changed, err := s.SetMembers(oldChat, []Member{{ID: oldOther}, {ID: oldSelf, Self: true}}); err != nil || !changed {
		t.Fatalf("members in a migrated database: %v %v", changed, err)
	}
	if err := s.PutReaction(oldChat, "m2", Reaction{Sender: oldOther, Emoji: "+", Ref: "$r3", Part: "b"}, false); err != nil {
		t.Fatal(err)
	}
	// The reaction can still be found by its bridge handle.
	if chat, message, part, err := s.RemoveReactionByRef("$r3"); err != nil || chat != oldChat || message != "m2" || part != "b" {
		t.Errorf("removing a reaction by its handle: %q %q %q %v", chat, message, part, err)
	}
	var version int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil || version != len(migrations) {
		t.Errorf("the version after migrating: %d %v", version, err)
	}
	s.Close()

	// Opening again changes nothing.
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	check(s)
	if n, _ := s.MemberCount(oldChat); n != 2 {
		t.Errorf("members after opening again: %d", n)
	}
}

func TestMembers(t *testing.T) {
	s := openTemp(t)
	const chat = "15555550100-1600000000@g.us"
	if err := s.EnsureChat(chat, "", "group"); err != nil {
		t.Fatal(err)
	}
	set := func(members ...Member) bool {
		t.Helper()
		changed, err := s.SetMembers(chat, members)
		if err != nil {
			t.Fatal(err)
		}
		return changed
	}
	if !set(Member{ID: "15555550123"}, Member{ID: "15555550100", Self: true}) {
		t.Error("the first list is a change")
	}
	if set(Member{ID: "15555550100", Self: true}, Member{ID: "15555550123"}) {
		t.Error("the same list in another order is no change")
	}
	if changed, _ := s.AddMember(chat, Member{ID: "15555550145"}); !changed {
		t.Error("a new member is a change")
	}
	if changed, _ := s.AddMember(chat, Member{ID: "15555550145"}); changed {
		t.Error("a member already there is no change")
	}
	// The account under another of its IDs replaces its row: one self, always.
	if changed, _ := s.AddMember(chat, Member{ID: "lid-900000000000002", Self: true}); !changed {
		t.Error("the account under another ID is a change")
	}
	got, err := s.Members(chat)
	want := []Member{{ID: "15555550123"}, {ID: "15555550145"}, {ID: "lid-900000000000002", Self: true}}
	if err != nil || !sameMembers(got, want) {
		t.Fatalf("members: %+v %v", got, err)
	}
	// A person's ID never removes the account, and the account's mark never removes a person.
	if changed, _ := s.RemoveMember(chat, Member{ID: "lid-900000000000002"}); changed {
		t.Error("the account was removed by an ID alone")
	}
	if changed, _ := s.RemoveMember(chat, Member{ID: "15555550145"}); !changed {
		t.Error("removing a member is a change")
	}
	if changed, _ := s.RemoveMember(chat, Member{Self: true}); !changed {
		t.Error("removing the account is a change")
	}
	if n, _ := s.MemberCount(chat); n != 1 {
		t.Errorf("members left: %d", n)
	}
	s.EnsureChat(chat, "", "group")
	if err := s.DeleteChat(chat); err != nil {
		t.Fatal(err)
	}
	if n, _ := s.MemberCount(chat); n != 0 {
		t.Errorf("members after the Chat was deleted: %d", n)
	}
}

// A reaction shows on the part the Network named. One whose part is not
// stored shows on the first part and nowhere else.
func TestReactionsStayOnTheirPart(t *testing.T) {
	s := openTemp(t)
	const chat = "15555550123@s.whatsapp.net"
	s.EnsureChat(chat, "", "dm")
	if _, err := s.InsertMessages([]Message{
		{Chat: chat, ID: "split", Part: "a", TS: 1000, Kind: "text", Text: "caption"},
		{Chat: chat, ID: "split", Part: "b", TS: 1000, Kind: "image"},
		{Chat: chat, ID: "split", Part: "c", TS: 1000, Kind: "image"},
	}, false); err != nil {
		t.Fatal(err)
	}
	put := func(r Reaction) {
		t.Helper()
		if err := s.PutReaction(chat, "split", r, false); err != nil {
			t.Fatal(err)
		}
	}
	put(Reaction{Sender: "15555550123", Emoji: "+", Ref: "$b", Part: "b", TS: 1})
	put(Reaction{Sender: "15555550145", Emoji: "+", Ref: "$none", Part: "", TS: 2})
	// One person, one emoji, two parts: two reactions.
	put(Reaction{Sender: "15555550123", Emoji: "+", Ref: "$c", Part: "c", TS: 3})
	on := func(part string) []string {
		t.Helper()
		m, err := s.GetMessage(chat, "split", part)
		if err != nil || m == nil {
			t.Fatalf("part %q: %v", part, err)
		}
		var refs []string
		for _, r := range m.Reactions {
			refs = append(refs, r.Ref)
		}
		return refs
	}
	for part, want := range map[string]string{"a": "$none", "b": "$b", "c": "$c"} {
		if got := on(part); len(got) != 1 || got[0] != want {
			t.Errorf("part %q carries %v, want %s", part, got, want)
		}
	}
	page, _ := s.Page(chat, nil, 10)
	total := 0
	for _, m := range page {
		total += len(m.Reactions)
	}
	if total != 3 {
		t.Errorf("a page shows %d reactions for 3 stored", total)
	}
	if got := s.ReactionPart(chat, "split", "b"); got != "b" {
		t.Errorf("a stored part: %q", got)
	}
	if got := s.ReactionPart(chat, "split", ""); got != "a" {
		t.Errorf("a part that is not stored: %q", got)
	}
}
