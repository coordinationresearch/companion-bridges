package bridge

import (
	"context"
	"math"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// leaveChat is chats.leave's call into the Session, which owns the leave
// mark from start to end.
func leaveChat(ctx context.Context, sess *Session, chat string) error {
	return sess.Leave(ctx, chat)
}

// markLeft takes chat through a leave the Network took, at ts.
func markLeft(t *testing.T, st *store.Store, chat string, ts int64) {
	t.Helper()
	if _, err := st.MarkLeaving(chat, ts); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ConfirmLeave(chat, ts); err != nil {
		t.Fatal(err)
	}
}

// clearMark drops chat's leave mark, as a return newer than any mark does.
func clearMark(t *testing.T, st *store.Store, chat string) {
	t.Helper()
	if _, err := st.Return(chat, store.Member{}, math.MaxInt64); err != nil {
		t.Fatal(err)
	}
}

// leaveTime is the time on chat's leave mark.
func leaveTime(st *store.Store, chat string) int64 {
	_, ts, _ := st.LeaveMark(chat)
	return ts
}
