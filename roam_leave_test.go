package main

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// roLeaveRun is a signed-in Roam account whose channel holds a message,
// with every Chat listed, and whose LeaveGroup answers by answer.
func roLeaveRun(t *testing.T, answer func(groupID string) (any, error)) *roRun {
	t.Helper()
	r := newRoRun(t)
	w := r.world
	w.mu.Lock()
	w.history[roChannel] = []map[string]any{w.msg(roChannel, "ch-1", roFriend, "invented channel post", w.now-time.Hour.Microseconds())}
	w.mu.Unlock()
	var mu sync.Mutex
	w.fake.Handle("crpc_grp_LeaveGroup", func(raw json.RawMessage) (any, error) {
		var req struct {
			GroupID string `json:"groupId"`
		}
		json.Unmarshal(raw, &req)
		mu.Lock()
		defer mu.Unlock()
		return answer(req.GroupID)
	})
	r.signIn()
	r.waitFor("every Chat and the channel's post", func() bool {
		return len(r.chats()) == 4 && len(r.messages(roChannel)) == 1
	})
	return r
}

// roLeaveState is the channel's leave mark in the account's store.
func (r *roRun) roLeaveState(chat string) string {
	var state string
	r.accountDB("messages.db").QueryRow(`SELECT state FROM left_chats WHERE chat = ?`, chat).Scan(&state)
	return state
}

// Roam leaves a channel, and only a channel: hello says Roam leaves, a
// channel's row can be left, and a DM, a group DM (Roam has no leave for
// one) and a meeting Chat (not known to take Roam's leave) can't. The
// leave sends the channel's group address, and Roam's answer that the
// account is out of the group makes it done: the channel goes from the
// list and keeps its history.
func TestRoamLeavesAChannel(t *testing.T) {
	r := roLeaveRun(t, func(group string) (any, error) {
		return map[string]any{"memberAddresses": []any{}, "memberOfGroupIds": []string{roMeetGrp},
			"permissions": map[string]any{"isExistingMember": false, "joinGroup": true}}, nil
	})
	nets, _ := r.ok("hello", nil)["networks"].([]any)
	for _, n := range nets {
		if n := n.(map[string]any); n["id"] == "roam" && n["leave"] != true {
			t.Errorf("hello's roam entry: %v", n)
		}
	}
	chats := r.chats()
	for chat, want := range map[string]bool{roChannel: true, roDM: false, roGroupDM: false, roMeeting: false} {
		if got := chats[roChatID(chat)]["can_leave"] == true; got != want {
			t.Errorf("%s can_leave %v, want %v", chat, got, want)
		}
	}
	for i, chat := range []string{roDM, roGroupDM, roMeeting} {
		if _, code := r.call("chats.leave", map[string]any{"chat": roChatID(chat), "key": "u" + string(rune('1'+i))}); code != "unsupported" {
			t.Errorf("leave %s: %q", chat, code)
		}
	}
	res := r.ok("chats.leave", map[string]any{"chat": roChatID(roChannel), "key": "l-1"})
	if res["status"] != core.StatusDone {
		t.Fatalf("the leave: %v", res)
	}
	calls := r.world.fake.Of("crpc_grp_LeaveGroup")
	if len(calls) != 1 || body(t, calls[0])["groupId"] != roGroup {
		t.Fatalf("Roam got %d leaves: %v", len(calls), calls)
	}
	if _, listed := r.chats()[roChatID(roChannel)]; listed || r.roLeaveState(roChannel) != "left" {
		t.Errorf("after the leave: listed %v, mark %q", listed, r.roLeaveState(roChannel))
	}
	got := r.ok("chats.get", map[string]any{"chat": roChatID(roChannel)})
	if got["chat"].(map[string]any)["left"] != true || len(r.messages(roChannel)) != 1 {
		t.Errorf("the left channel: %v, history %v", got, r.messages(roChannel))
	}
}

// A leave Roam's throttle holds back never goes out: not_done, and the
// channel stays as it was.
func TestRoamThrottledLeaveIsNotDone(t *testing.T) {
	r := roLeaveRun(t, func(string) (any, error) { return map[string]any{"memberOfGroupIds": []string{}}, nil })
	r.world.fake.Send(map[string]any{"kind": "throttle", "expiresIn": 60, "innerKind": "crpc_grp_LeaveGroup"})
	time.Sleep(100 * time.Millisecond)
	res := r.ok("chats.leave", map[string]any{"chat": roChatID(roChannel), "key": "l-1"})
	if res["status"] != core.StatusNotDone {
		t.Fatalf("the leave: %v", res)
	}
	if n := len(r.world.fake.Of("crpc_grp_LeaveGroup")); n != 0 {
		t.Errorf("Roam got %d leaves", n)
	}
	row, listed := r.chats()[roChatID(roChannel)]
	if !listed || row["can_leave"] != true || r.roLeaveState(roChannel) != "" {
		t.Errorf("after the throttle: listed %v, row %v, mark %q", listed, row, r.roLeaveState(roChannel))
	}
}

// An answer that doesn't say the account is out of the group, one that
// says it is still in, any error answer (Roam's refusal reads the same as
// a relay's report of a backend that may have taken the leave), and a
// socket that closes before the answer, are all unsure: the channel stays listed, marked leaving, and can be left again.
func TestRoamLeaveWithNoClearAnswerIsUnsure(t *testing.T) {
	still := map[string]any{"memberOfGroupIds": []string{roGroup}}
	silent := map[string]any{"memberAddresses": []any{}}
	split := map[string]any{"memberOfGroupIds": []string{}, "permissions": map[string]any{"isExistingMember": true}}
	refusal := errors.New("forbidden")
	for name, answer := range map[string]any{"still in": still, "silent": silent, "at odds": split, "error answer": refusal, "lost": nil} {
		t.Run(name, func(t *testing.T) {
			var r *roRun
			r = roLeaveRun(t, func(string) (any, error) {
				if err, ok := answer.(error); ok {
					return nil, err
				}
				if answer == nil {
					go r.world.fake.CloseAll(1011)
					time.Sleep(300 * time.Millisecond)
				}
				return answer, nil
			})
			res := r.ok("chats.leave", map[string]any{"chat": roChatID(roChannel), "key": "l-1"})
			if res["status"] != core.StatusUnsure {
				t.Fatalf("the leave: %v", res)
			}
			row, listed := r.chats()[roChatID(roChannel)]
			if !listed || row["can_leave"] != true || r.roLeaveState(roChannel) != "leaving" {
				t.Errorf("after the leave: listed %v, row %v, mark %q", listed, row, r.roLeaveState(roChannel))
			}
		})
	}
}
