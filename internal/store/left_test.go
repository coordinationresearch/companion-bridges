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

// markLeft takes chat through a leave the Network took, at ts.
func markLeft(t *testing.T, s *Store, chat string, ts int64) {
	t.Helper()
	if _, err := s.MarkLeaving(chat, ts); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ConfirmLeave(chat, ts); err != nil {
		t.Fatal(err)
	}
}

func listedIDs(t *testing.T, s *Store) map[string]bool {
	t.Helper()
	chats, err := s.ListChats(nil, 100, false)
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
	if was, err := s.ConfirmLeave(leftGroup, 2); err != nil || was != Leaving {
		t.Fatalf("ConfirmLeave from leaving: %q, %v", was, err)
	}
	if was, _ := s.ConfirmLeave(leftGroup, 3); was != Left {
		t.Errorf("ConfirmLeave of a Chat already left found %q", was)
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
	if was, err := s.Return(leftGroup, Member{ID: "15555550100", Self: true}, 4); err != nil || was != Left {
		t.Errorf("Return answered %q, %v", was, err)
	}
	if !listedIDs(t, s)[leftGroup] {
		t.Error("a Chat whose mark cleared is not listed")
	}
	if was, _ := s.Return(leftGroup, Member{ID: "15555550100", Self: true}, 5); was != LeaveNone {
		t.Errorf("a second Return answered %q", was)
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
	markLeft(t, s, "b", 1)
	var seen []string
	var after *ChatCursor
	for {
		page, err := s.ListChats(after, 1, false)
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
	markLeft(t, kept, leftGroup, 1)
	markLeft(t, kept, "other@g.us", 1)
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

// Return drops a mark only for evidence newer than it, never for a zero
// time, and puts the account back among the members in the same step.
func TestReturnNeedsEvidenceNewerThanTheMark(t *testing.T) {
	s := openTemp(t)
	leftFixture(t, s)
	self := Member{ID: "15555550100", Self: true}
	if _, err := s.AddMember(leftGroup, Member{ID: "15555550123"}); err != nil {
		t.Fatal(err)
	}
	markLeft(t, s, leftGroup, 5000)
	for _, ts := range []int64{0, 4000, 5000} {
		if was, err := s.Return(leftGroup, self, ts); err != nil || was != LeaveNone || s.LeaveState(leftGroup) != Left {
			t.Errorf("evidence at %d: %q, %v, state %q", ts, was, err, s.LeaveState(leftGroup))
		}
	}
	if n, _ := s.MemberCount(leftGroup); n != 1 {
		t.Errorf("members before the return: %d", n)
	}
	if was, err := s.Return(leftGroup, self, 5001); err != nil || was != Left || s.LeaveState(leftGroup) != LeaveNone {
		t.Errorf("newer evidence: %q, %v, state %q", was, err, s.LeaveState(leftGroup))
	}
	members, _ := s.Members(leftGroup)
	if len(members) != 2 {
		t.Errorf("members after the return: %+v", members)
	}
	// An unsure leave's time moves to its last try.
	if _, err := s.MarkLeaving(leftGroup, 6000); err != nil {
		t.Fatal(err)
	}
	if err := s.TouchLeaving(leftGroup, 7000); err != nil {
		t.Fatal(err)
	}
	if state, at, err := s.LeaveMark(leftGroup); err != nil || state != Leaving || at != 7000 {
		t.Errorf("after TouchLeaving: %q, %d, %v", state, at, err)
	}
}

// DeleteChat drops the Chat's leave mark with the rest of it.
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
	if mark, _, err := s.LeaveMark(leftGroup); err != nil || mark != LeaveNone || s.MayHaveLeft(leftGroup) {
		t.Fatalf("no mark: %q, %v, %v", mark, err, s.MayHaveLeft(leftGroup))
	}
	if _, err := s.db.Exec(`ALTER TABLE left_chats RENAME COLUMN state TO state_gone`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.LeaveMark(leftGroup); err == nil {
		t.Error("an unreadable mark read without an error")
	}
	if !s.MayHaveLeft(leftGroup) || s.LeaveState(leftGroup) != LeaveNone {
		t.Errorf("an unreadable mark: MayHaveLeft %v, LeaveState %q", s.MayHaveLeft(leftGroup), s.LeaveState(leftGroup))
	}
	// Neither list gives a Chat as one the account is in when the marks
	// can't be read.
	for _, withLeft := range []bool{false, true} {
		if _, err := s.ListChats(nil, 100, withLeft); err == nil {
			t.Errorf("a list with left %v read unreadable marks without an error", withLeft)
		}
	}
}

// withLeft lists a left Chat too, in its place by time, and pages over it.
func TestListChatsWithLeft(t *testing.T) {
	s := openTemp(t)
	leftFixture(t, s)
	markLeft(t, s, leftGroup, 5)
	all, err := s.ListChats(nil, 100, true)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, c := range all {
		found = found || c.ID == leftGroup
		if c.Left != (c.ID == leftGroup) {
			t.Errorf("%s read as left %v", c.ID, c.Left)
		}
	}
	if !found || len(all) != len(listedIDs(t, s))+1 {
		t.Fatalf("with left: %d Chats, the left one %v", len(all), found)
	}
	var paged []string
	var after *ChatCursor
	for {
		page, err := s.ListChats(after, 1, true)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		paged = append(paged, page[0].ID)
		after = &ChatCursor{TS: page[0].LastTS, ID: page[0].ID}
	}
	for i, c := range all {
		if i >= len(paged) || paged[i] != c.ID {
			t.Fatalf("paged %v, listed %v", paged, all)
		}
	}
}
