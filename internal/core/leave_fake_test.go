package core

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// leaveNet is the fake as a Network that leaves groups. leaveErr is how it
// answers a leave.
type leaveNet struct {
	*fakeNet
	leaveErr *error
}

func (n leaveNet) Leaves() bool { return true }

func (n leaveNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	s, err := n.fakeNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	return leaveSess{fakeSess: s.(*fakeSess), err: n.leaveErr}, nil
}

type leaveSess struct {
	*fakeSess
	err *error
}

// leaveHook, when a test sets it, answers each leave in place of leaveErr,
// and canLeaveHook runs at the start of each CanLeave.
var (
	leaveHook    func() error
	canLeaveHook func()
)

// CanLeave is the bridge's rule on the fake: a stored group not left.
func (s leaveSess) CanLeave(chat string) bool {
	if canLeaveHook != nil {
		canLeaveHook()
	}
	c, err := s.st.GetChat(chat)
	return err == nil && c != nil && c.Kind == "group" && s.st.LeaveState(chat) != store.Left
}

// Leave keeps the leave mark as the bridge's Session does: made before the
// Network is asked, then confirmed with gone once, cleared after a sure
// refusal of a leave that made it, or timed to now when the answer was
// lost.
func (s leaveSess) Leave(ctx context.Context, chat string) error {
	s.net.note("leave " + chat)
	made, err := s.st.MarkLeaving(chat, time.Now().UnixMilli())
	if err != nil {
		return NotSent(err)
	}
	answer := *s.err
	if leaveHook != nil {
		answer = leaveHook()
	}
	switch {
	case answer == nil:
		if was, _ := s.st.ConfirmLeave(chat, time.Now().UnixMilli()); was == store.Leaving {
			s.sink.ChatGone(chat)
		}
	case IsNotSent(answer):
		if made {
			s.st.ClearLeaving(chat)
		}
	default:
		s.st.TouchLeaving(chat, time.Now().UnixMilli())
	}
	return answer
}

func (s leaveSess) FetchOlder(ctx context.Context, chat string) error {
	s.net.note("older " + chat)
	return nil
}

// clearMark drops chat's leave mark, as a return newer than any mark does,
// and answers the mark it dropped.
func clearMark(t *testing.T, st *store.Store, chat string) string {
	t.Helper()
	was, err := st.Return(chat, store.Member{ID: fakeAccount, Self: true}, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	}
	return was
}
