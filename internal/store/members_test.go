package store

import (
	"fmt"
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
