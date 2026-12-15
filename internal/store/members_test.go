package store

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const membersGroup = "120363000000000001@g.us"

// bridgev2 reports each member of a group with three calls, and a resync
// reports every member again. One call must not read the member list: with
// the list read before and after, the calls below took over 20 seconds on a
// group of this size, and they take a few milliseconds without.
func TestMemberChangeDoesNotReadTheList(t *testing.T) {
	s := openTemp(t)
	if err := s.EnsureChat(membersGroup, "15555550100", "group"); err != nil {
		t.Fatal(err)
	}
	const size = 20000
	members := make([]Member, 0, size+1)
	for i := 0; i < size; i++ {
		members = append(members, Member{ID: fmt.Sprintf("lid-%014d", i)})
	}
	members = append(members, Member{ID: "15555550100", Self: true})
	if _, err := s.SetMembers(membersGroup, members); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	for i := 0; i < 300; i++ {
		for _, m := range []Member{{ID: fmt.Sprintf("lid-%014d", i)}, {ID: "15555550100", Self: true}} {
			changed, err := s.AddMember(membersGroup, m)
			if err != nil {
				t.Fatal(err)
			}
			if changed {
				t.Fatalf("a member already there is a change: %+v", m)
			}
		}
		if changed, _ := s.RemoveMember(membersGroup, Member{ID: fmt.Sprintf("lid-gone-%d", i)}); changed {
			t.Fatal("removing a member who is not there is a change")
		}
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Errorf("900 member calls on a group of %d took %v: each one reads the list", size, took)
	}
	if n, _ := s.MemberCount(membersGroup); n != size+1 {
		t.Errorf("members: %d, want %d", n, size+1)
	}
}

// The reviewer's case: a group of 3,000 arriving one member at a time, three
// calls each.
func TestThreeCallsPerMemberOfALargeGroup(t *testing.T) {
	s := openTemp(t)
	if err := s.EnsureChat(membersGroup, "15555550100", "group"); err != nil {
		t.Fatal(err)
	}
	const size = 3000
	changes := 0
	began := time.Now()
	for i := 0; i < size; i++ {
		for call := 0; call < 3; call++ {
			changed, err := s.AddMember(membersGroup, Member{ID: fmt.Sprintf("lid-%014d", i)})
			if err != nil {
				t.Fatal(err)
			}
			if changed {
				changes++
			}
		}
	}
	if took := time.Since(began); took > 10*time.Second {
		t.Errorf("%d members took %v", size, took)
	}
	if changes != size {
		t.Errorf("%d calls were changes, want one per member: %d", changes, size)
	}
	if n, _ := s.MemberCount(membersGroup); n != size {
		t.Errorf("members: %d, want %d", n, size)
	}
}

// Members belong to a stored Chat. A change for a Chat with no row writes
// nothing, reports no change and does not make the Chat.
func TestNoMembersWithoutAChat(t *testing.T) {
	s := openTemp(t)
	for _, m := range []Member{{ID: "15555550123"}, {ID: "15555550100", Self: true}} {
		if changed, err := s.AddMember(membersGroup, m); err != nil || changed {
			t.Errorf("adding %+v to a Chat that is not stored: changed %v, %v", m, changed, err)
		}
	}
	if changed, err := s.SetMembers(membersGroup, []Member{{ID: "15555550123"}}); err != nil || changed {
		t.Errorf("a member list for a Chat that is not stored: changed %v, %v", changed, err)
	}
	if n, _ := s.MemberCount(membersGroup); n != 0 {
		t.Errorf("a Chat that is not stored has %d members", n)
	}
	if c, _ := s.GetChat(membersGroup); c != nil {
		t.Errorf("a member change made the Chat: %+v", c)
	}
	// Deleting a Chat deletes its members, and a late change stays out.
	if err := s.EnsureChat(membersGroup, "", "group"); err != nil {
		t.Fatal(err)
	}
	if changed, _ := s.AddMember(membersGroup, Member{ID: "15555550123"}); !changed {
		t.Fatal("a member of a stored Chat is a change")
	}
	if err := s.DeleteChat(membersGroup); err != nil {
		t.Fatal(err)
	}
	if changed, _ := s.AddMember(membersGroup, Member{ID: "15555550145"}); changed {
		t.Error("a member of a deleted Chat is a change")
	}
	if n, _ := s.MemberCount(membersGroup); n != 0 {
		t.Errorf("a deleted Chat has %d members", n)
	}
}

// A folder written by head c4fa4f7 can hold members of a Chat with no row.
// Opening it removes them and keeps every other member.
func TestOpenRemovesMembersWithNoChat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "messages.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureChat(membersGroup, "", "group"); err != nil {
		t.Fatal(err)
	}
	for _, chat := range []string{membersGroup, "15555550123@s.whatsapp.net"} {
		if _, err := s.db.Exec(`INSERT INTO members (chat, member, is_self) VALUES (?, '15555550123', 0)`, chat); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if n, _ := s.MemberCount("15555550123@s.whatsapp.net"); n != 0 {
		t.Errorf("a Chat with no row kept %d members", n)
	}
	if n, _ := s.MemberCount(membersGroup); n != 1 {
		t.Errorf("a stored Chat has %d members after opening again, want 1", n)
	}
}

// The account is one member. Adding it again under the same ID writes
// nothing, another of its IDs replaces the row, and a person's ID never
// takes the account's mark away.
func TestTheAccountIsOneMember(t *testing.T) {
	s := openTemp(t)
	if err := s.EnsureChat(membersGroup, "15555550100", "group"); err != nil {
		t.Fatal(err)
	}
	add := func(m Member) bool {
		t.Helper()
		changed, err := s.AddMember(membersGroup, m)
		if err != nil {
			t.Fatal(err)
		}
		return changed
	}
	if !add(Member{ID: "15555550100", Self: true}) {
		t.Error("the account's first join is a change")
	}
	for i := 0; i < 3; i++ {
		if add(Member{ID: "15555550100", Self: true}) {
			t.Error("the account joining again is a change")
		}
	}
	if add(Member{ID: "15555550100"}) {
		t.Error("the account's ID as a plain member is a change")
	}
	if got, _ := s.Members(membersGroup); !sameMembers(got, []Member{{ID: "15555550100", Self: true}}) {
		t.Errorf("members: %+v", got)
	}
	if !add(Member{ID: "15555550123"}) || !add(Member{ID: "15555550123", Self: true}) {
		t.Error("a person who turns out to be the account is a change")
	}
	if got, _ := s.Members(membersGroup); !sameMembers(got, []Member{{ID: "15555550123", Self: true}}) {
		t.Errorf("members after the account came under another ID: %+v", got)
	}
}

// A person's Chats are found through an index on members, not by reading
// every membership of the account, which holds the store's one connection.
func TestRenameFindsChatsByMemberIndex(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var plan, detail string
	var id, parent, unused int
	rows, err := s.db.Query(`EXPLAIN QUERY PLAN `+memberChats, "x")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		plan += detail + "\n"
	}
	if !strings.Contains(plan, "members_member") || strings.Contains(plan, "SCAN members") {
		t.Fatalf("the lookup's plan reads every membership:\n%s", plan)
	}
}

// IsMember finds a person among any stored Chat's members, not the account
// itself, and not once they leave.
func TestIsMember(t *testing.T) {
	s := openTemp(t)
	if err := s.EnsureChat(membersGroup, "15555550100", "group"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetMembers(membersGroup, []Member{{ID: "lid-123456789012345"}, {ID: "15555550100", Self: true}}); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]bool{"lid-123456789012345": true, "15555550100": false, "lid-999999999999999": false, "": false} {
		if got, err := s.IsMember(id); err != nil || got != want {
			t.Errorf("IsMember(%q) = %v %v, want %v", id, got, err, want)
		}
	}
	if _, err := s.RemoveMember(membersGroup, Member{ID: "lid-123456789012345"}); err != nil {
		t.Fatal(err)
	}
	if got, err := s.IsMember("lid-123456789012345"); err != nil || got {
		t.Errorf("a member who left: %v %v", got, err)
	}
}
