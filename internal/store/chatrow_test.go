package store

import (
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
)

// A folder made by head 44f9be3 (layout 1: members and reactions on parts)
// opens with everything it held, takes the new columns, and keeps working
// for the writes the oldest binaries make. Heads 74985f1 and 1ea3add made
// the first layout, which TestDatabaseFromTheOldSchemaOpensAndKeepsEverything
// opens and which now runs every step.
func TestDatabaseFromLayoutOneOpensAndKeepsEverything(t *testing.T) {
	path := filepath.Join(t.TempDir(), "messages.db")
	old, err := OpenDB(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		schemaAt1ea3add,
		migrationOneAt44f9be3,
		`PRAGMA user_version = 1`,
		`INSERT INTO chats (id, receiver, name, kind, unread, last_ts, muted_until, tag) VALUES ('` + oldChat + `', '` + oldSelf + `', 'Fixture Person', 'dm', 2, 3000, 77, '')`,
		`INSERT INTO messages (chat, id, part, sender, ts, kind, text) VALUES ('` + oldChat + `', 'm1', '', '` + oldOther + `', 1000, 'text', 'one')`,
		`INSERT INTO reactions (chat, message, part, sender, emoji, ref, ts) VALUES ('` + oldChat + `', 'm1', '', '` + oldSelf + `', '+', '$r1', 1100)`,
		`INSERT INTO members (chat, member, is_self) VALUES ('` + oldChat + `', '` + oldOther + `', 0), ('` + oldChat + `', '` + oldSelf + `', 1)`,
		`INSERT INTO contacts (id, name) VALUES ('` + oldOther + `', 'Fixture Person')`,
	} {
		if _, err := old.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatalf("a database from layout 1 does not open: %v", err)
	}
	defer s.Close()
	c, err := s.GetChat(oldChat)
	if err != nil || c == nil || *c != (Chat{ID: oldChat, Receiver: oldSelf, Name: "Fixture Person", Kind: "dm", Unread: 2, LastTS: 3000, MutedUntil: 77}) {
		t.Fatalf("the Chat: %+v %v", c, err)
	}
	page, err := s.Page(oldChat, nil, 10)
	if err != nil || len(page) != 1 || page[0].Text != "one" || len(page[0].Reactions) != 1 {
		t.Fatalf("the messages: %+v %v", page, err)
	}
	if names, err := s.MemberNames(oldChat, 4); err != nil || !reflect.DeepEqual(names, []string{"Fixture Person"}) {
		t.Errorf("member names: %v %v", names, err)
	}
	var version int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil || version != len(migrations) {
		t.Errorf("the version after migrating: %d %v", version, err)
	}
	// The writes and reads binaries from before c4fa4f7 make, which name
	// their columns and do not read the version, still work.
	for _, q := range []string{
		`INSERT INTO chats (id, receiver, kind) VALUES ('15555550145@s.whatsapp.net', '` + oldSelf + `', 'dm')`,
		`UPDATE chats SET name = 'Fixture Third', unread = 1 WHERE id = '15555550145@s.whatsapp.net'`,
	} {
		if _, err := s.db.Exec(q); err != nil {
			t.Fatalf("an old binary's write: %v", err)
		}
	}
	var n int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM (SELECT id, receiver, name, kind, unread, last_ts, muted_until, tag FROM chats)`).Scan(&n); err != nil || n != 2 {
		t.Errorf("an old binary's read: %d %v", n, err)
	}
}

// migrationOneAt44f9be3 is step 1 as head 44f9be3 ran it.
const migrationOneAt44f9be3 = `
CREATE TABLE members (
	chat TEXT NOT NULL,
	member TEXT NOT NULL,
	is_self INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (chat, member)
);
ALTER TABLE reactions RENAME TO reactions_before_parts;
CREATE TABLE reactions (
	chat TEXT NOT NULL,
	message TEXT NOT NULL,
	part TEXT NOT NULL DEFAULT '',
	sender TEXT NOT NULL,
	emoji TEXT NOT NULL,
	ref TEXT NOT NULL DEFAULT '',
	from_me INTEGER NOT NULL DEFAULT 0,
	ts INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (chat, message, part, sender, emoji)
);
INSERT INTO reactions (chat, message, sender, emoji, ref, from_me, ts)
	SELECT chat, message, sender, emoji, ref, from_me, ts FROM reactions_before_parts;
DROP TABLE reactions_before_parts;
CREATE INDEX reactions_ref ON reactions (ref);
`

// A Chat row reads up to four other members' names, the avatar's URI and
// how far the account has read, and none of them makes a Chat.
func TestChatRowFields(t *testing.T) {
	s := openTemp(t)
	const group = "15555550100-1600000000@g.us"
	if ok, err := s.SetChatAvatar(group, "mxc://fixture/a1"); ok || err != nil {
		t.Fatalf("an avatar for a Chat that is not stored: %v %v", ok, err)
	}
	if ok, err := s.SetChatRead(group, "m1", 1000); ok || err != nil {
		t.Fatalf("a read mark for a Chat that is not stored: %v %v", ok, err)
	}
	if c, _ := s.GetChat(group); c != nil {
		t.Fatalf("a Chat was made: %+v", c)
	}
	if err := s.EnsureChat(group, "", "group"); err != nil {
		t.Fatal(err)
	}
	var members []Member
	for i := 1; i <= 6; i++ {
		id := fmt.Sprintf("1555555012%d", i)
		members = append(members, Member{ID: id})
		if i != 3 { // the third member has no name
			if err := s.SetContact(id, fmt.Sprintf("Fixture Person %d", i)); err != nil {
				t.Fatal(err)
			}
		}
	}
	members = append(members, Member{ID: "15555550100", Self: true})
	if err := s.SetContact("15555550100", "Fixture Self"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetMembers(group, members); err != nil {
		t.Fatal(err)
	}
	names, err := s.MemberNames(group, 4)
	if want := []string{"Fixture Person 1", "Fixture Person 2", "Fixture Person 4", "Fixture Person 5"}; err != nil || !reflect.DeepEqual(names, want) {
		t.Errorf("member names: %v %v", names, err)
	}
	if ok, err := s.SetChatAvatar(group, "mxc://fixture/a1"); !ok || err != nil {
		t.Fatalf("an avatar: %v %v", ok, err)
	}
	for _, mark := range []struct {
		id    string
		ts    int64
		moved bool
	}{{"m2", 2000, true}, {"m2", 2000, false}, {"m1", 1000, false}, {"m3", 3000, true}} {
		if moved, err := s.SetChatRead(group, mark.id, mark.ts); moved != mark.moved || err != nil {
			t.Errorf("read mark %s: moved %v %v", mark.id, moved, err)
		}
	}
	c, err := s.GetChat(group)
	if err != nil || c.Avatar != "mxc://fixture/a1" || c.ReadID != "m3" || c.ReadTS != 3000 {
		t.Errorf("the Chat: %+v %v", c, err)
	}
}
