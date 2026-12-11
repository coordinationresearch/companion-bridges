package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// Only an error after which Roam surely has the call unread, or refused
// it, says the leave was not taken.
func TestLeaveNotTaken(t *testing.T) {
	for _, c := range []struct {
		err  error
		sure bool
	}{
		{&roam.RPCError{Kind: "crpc_grp_LeaveGroup", Reason: "forbidden"}, false},
		{&roam.RPCError{Kind: "crpc_grp_LeaveGroup", Origin: "server", Reason: "backend timeout"}, false},
		{&roam.RPCError{Kind: "crpc_grp_LeaveGroup"}, false},
		{fmt.Errorf("%w: %w", roam.ErrNotSent, roam.ErrClosed), true},
		{&roam.ThrottledError{Kind: "crpc_grp_LeaveGroup", Until: time.Now().Add(time.Minute)}, true},
		{roam.ErrNotConnected, true},
		{fmt.Errorf("roam: crpc_grp_LeaveGroup did not go out: %w", context.Canceled), false},
		{fmt.Errorf("%w (code 1011)", roam.ErrClosed), false},
		{fmt.Errorf("roam: crpc_grp_LeaveGroup: %w", context.DeadlineExceeded), false},
		{roam.ErrPongTimeout, false},
	} {
		if got := leaveNotTaken(c.err); got != c.sure {
			t.Errorf("%v: sure %v, want %v", c.err, got, c.sure)
		}
	}
}

// A channel's group is its one address; any other Chat has none.
func TestChannelGroup(t *testing.T) {
	for _, c := range []struct {
		chat roam.Chat
		want string
	}{
		{roam.Chat{ChatType: roam.ChatTypeChannel, SortedAddressIDs: []string{"g"}}, "g"},
		{roam.Chat{ChatType: roam.ChatTypeChannel}, ""},
		{roam.Chat{ChatType: roam.ChatTypeChannel, SortedAddressIDs: []string{"g", "h"}}, ""},
		{roam.Chat{ChatType: roam.ChatTypeMeetingChannel, SortedAddressIDs: []string{"g"}}, ""},
		{roam.Chat{ChatType: roam.ChatTypeMagicast, SortedAddressIDs: []string{"g"}}, ""},
		{roam.Chat{ChatType: roam.ChatTypeAddress, SortedAddressIDs: []string{"a", "b", "c"}}, ""},
	} {
		if got, ok := channelGroup(c.chat, true); got != c.want || ok != (c.want != "") {
			t.Errorf("%+v: %q %v", c.chat, got, ok)
		}
	}
	if _, ok := channelGroup(roam.Chat{ChatType: roam.ChatTypeChannel, SortedAddressIDs: []string{"g"}}, false); ok {
		t.Error("a Chat not sent is a channel")
	}
}

// Roam's answer says the account left only when a membership field says
// it is out and none says it is in.
func TestLeaveGroupAnswer(t *testing.T) {
	for _, c := range []struct {
		raw         string
		left, known bool
	}{
		{`{"memberOfGroupIds":["other"]}`, true, true},
		{`{"memberOfGroupIds":[]}`, true, true},
		{`{"permissions":{"isExistingMember":false}}`, true, true},
		{`{"memberOfGroupIds":["other"],"permissions":{"isExistingMember":false}}`, true, true},
		{`{"memberOfGroupIds":["g"]}`, false, true},
		{`{"permissions":{"isExistingMember":true}}`, false, true},
		{`{"memberOfGroupIds":[],"permissions":{"isExistingMember":true}}`, false, false},
		{`{"memberAddresses":[]}`, false, false},
		{`{"permissions":{"joinGroup":true}}`, false, false},
		{`{"memberOfGroupIds":[null]}`, false, false},
		{`{"memberOfGroupIds":["other",""]}`, false, false},
		{`{"memberOfGroupIds":[null],"permissions":{"isExistingMember":false}}`, true, true},
		{`{"memberOfGroupIds":["g",null],"permissions":{"isExistingMember":false}}`, false, false},
	} {
		var r roam.LeaveGroupResponse
		if err := json.Unmarshal([]byte(c.raw), &r); err != nil {
			t.Fatal(err)
		}
		if left, known := r.Left("g"); left != c.left || known != c.known {
			t.Errorf("%s: left %v known %v", c.raw, left, known)
		}
	}
}
