package store

import (
	"path/filepath"
	"testing"
)

const leftGroup = "120363000000000002@g.us"

func leftFixture(t *testing.T, s *Store) {
	t.Helper()
	for _, c := range []string{leftGroup, "other@g.us"} {
		if err := s.EnsureChat(c, "", "group"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.InsertMessages([]Message{{Chat: leftGroup, ID: "m1", Sender: "15555550123", TS: 1000, Kind: "text", Text: "fixture one"}}, false); err != nil {
		t.Fatal(err)
	}
}

func listedIDs(t *testing.T, s *Store) map[string]bool {
	t.Helper()
	chats, err := s.ListChats(nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	for _, c := range chats {
		out[c.ID] = true
	}
	return out
}

// A Chat being left stays listed; one left is not listed, and keeps its
// messages. Clearing the mark lists it again.
func TestLeftChatIsUnlistedAndKeepsItsHistory(t *testing.T) {
	s := openTemp(t)
	leftFixture(t, s)
	if _, err := s.MarkLeaving(leftGroup, 1); err != nil {
		t.Fatal(err)
	}
	if s.LeaveState(leftGroup) != Leaving || !listedIDs(t, s)[leftGroup] {
		t.Fatalf("a Chat being left: state %q, listed %v", s.LeaveState(leftGroup), listedIDs(t, s))
	}
	if moved, err := s.MarkLeft(leftGroup, 2); err != nil || !moved {
		t.Fatalf("MarkLeft from leaving: %v, %v", moved, err)
	}
	if moved, _ := s.MarkLeft(leftGroup, 3); moved {
		t.Error("MarkLeft of a Chat already left reported a change")
	}
	if listed := listedIDs(t, s); listed[leftGroup] || !listed["other@g.us"] {
		t.Errorf("listed after the leave: %v", listed)
	}
	if c, _ := s.GetChat(leftGroup); c == nil {
		t.Error("a left Chat's row is gone")
	}
	if m, _ := s.GetMessage(leftGroup, "m1", ""); m == nil || m.Text != "fixture one" {
		t.Errorf("a left Chat's message: %+v", m)
	}
	// A refused leave drops only a mark still leaving.
	if err := s.ClearLeaving(leftGroup); err != nil || s.LeaveState(leftGroup) != Left {
		t.Errorf("ClearLeaving dropped a left mark: %q, %v", s.LeaveState(leftGroup), err)
	}
	if was, err := s.ClearLeave(leftGroup); err != nil || was != Left {
		t.Errorf("ClearLeave answered %q, %v", was, err)
	}
	if !listedIDs(t, s)[leftGroup] {
		t.Error("a Chat whose mark cleared is not listed")
	}
	if was, _ := s.ClearLeave(leftGroup); was != LeaveNone {
		t.Errorf("a second ClearLeave answered %q", was)
	}
}

// Paging past a left Chat lists every other Chat once.
func TestPagingSkipsALeftChat(t *testing.T) {
	s := openTemp(t)
	for _, c := range []string{"a", "b", "c", "d"} {
		if err := s.EnsureChat(c, "", "group"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.MarkLeft("b", 1); err != nil {
		t.Fatal(err)
	}
	var seen []string
	var after *ChatCursor
	for {
		page, err := s.ListChats(after, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		seen = append(seen, page[0].ID)
		after = &ChatCursor{TS: page[0].LastTS, ID: page[0].ID}
	}
	if len(seen) != 3 || seen[0] != "a" || seen[1] != "c" || seen[2] != "d" {
		t.Errorf("paged %v", seen)
	}
}

// A join keeps a kept Chat left, unless the new sign-in brought the Chat
// again.
func TestJoinKeepsALeftChatLeft(t *testing.T) {
	dir := t.TempDir()
	kept, err := Open(filepath.Join(dir, "kept.db"))
	if err != nil {
		t.Fatal(err)
	}
	leftFixture(t, kept)
	if _, err := kept.MarkLeft(leftGroup, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := kept.MarkLeft("other@g.us", 1); err != nil {
		t.Fatal(err)
	}
	kept.Close()
	to, err := Open(filepath.Join(dir, "new.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer to.Close()
	// The new sign-in brought "other@g.us" again: the account is back in it.
	if err := to.EnsureChat("other@g.us", "", "group"); err != nil {
		t.Fatal(err)
	}
	if err := to.JoinHistory(filepath.Join(dir, "kept.db")); err != nil {
		t.Fatal(err)
	}
	if to.LeaveState(leftGroup) != Left || to.LeaveState("other@g.us") != LeaveNone {
		t.Errorf("after the join: %q, %q", to.LeaveState(leftGroup), to.LeaveState("other@g.us"))
	}
	if m, _ := to.GetMessage(leftGroup, "m1", ""); m == nil {
		t.Error("the join lost a left Chat's message")
	}
}

// DeleteChat drops the Chat's leave mark with the rest of it.
// ConfirmLeave marks a leaving Chat left and drops the account from its
// members, and leaves alone a Chat whose mark a return cleared.
func TestConfirmLeave(t *testing.T) {
	s := openTemp(t)
	leftFixture(t, s)
	for _, m := range []Member{{Self: true}, {ID: "15555550123"}} {
		if _, err := s.AddMember(leftGroup, m); err != nil {
			t.Fatal(err)
		}
	}
	if was, err := s.ConfirmLeave(leftGroup, 2); err != nil || was != LeaveNone || s.LeaveState(leftGroup) != LeaveNone {
		t.Fatalf("no mark: %q, %v, state %q", was, err, s.LeaveState(leftGroup))
	}
	if n, _ := s.MemberCount(leftGroup); n != 2 {
		t.Errorf("members with no mark: %d", n)
	}
	if made, err := s.MarkLeaving(leftGroup, 1); err != nil || !made {
		t.Fatalf("the first mark: %v, %v", made, err)
	}
	if made, _ := s.MarkLeaving(leftGroup, 1); made {
		t.Error("a second leave made the mark again")
	}
	for _, want := range []string{Leaving, Left} {
		if was, err := s.ConfirmLeave(leftGroup, 2); err != nil || was != want {
			t.Errorf("confirm: %q, %v; want %q", was, err, want)
		}
	}
	if n, _ := s.MemberCount(leftGroup); n != 1 || s.LeaveState(leftGroup) != Left {
		t.Errorf("after the confirm: %d members, state %q", n, s.LeaveState(leftGroup))
	}
}

func TestDeleteChatDropsTheLeaveMark(t *testing.T) {
	s := openTemp(t)
	leftFixture(t, s)
	if _, err := s.MarkLeaving(leftGroup, 1); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteChat(leftGroup); err != nil {
		t.Fatal(err)
	}
	if s.LeaveState(leftGroup) != LeaveNone {
		t.Errorf("mark after DeleteChat: %q", s.LeaveState(leftGroup))
	}
}

// A leave mark that can't be read is an error for LeaveMark, and counts as
// left for MayHaveLeft, so a check that keeps history or refuses a write
// fails closed. LeaveState, which only shows a Chat, answers LeaveNone.
func TestALeaveMarkThatCannotBeReadCountsAsLeft(t *testing.T) {
	s := openTemp(t)
	leftFixture(t, s)
	if mark, err := s.LeaveMark(leftGroup); err != nil || mark != LeaveNone || s.MayHaveLeft(leftGroup) {
		t.Fatalf("no mark: %q, %v, %v", mark, err, s.MayHaveLeft(leftGroup))
	}
	if _, err := s.db.Exec(`ALTER TABLE left_chats RENAME COLUMN state TO state_gone`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LeaveMark(leftGroup); err == nil {
		t.Error("an unreadable mark read without an error")
	}
	if !s.MayHaveLeft(leftGroup) || s.LeaveState(leftGroup) != LeaveNone {
		t.Errorf("an unreadable mark: MayHaveLeft %v, LeaveState %q", s.MayHaveLeft(leftGroup), s.LeaveState(leftGroup))
	}
}
