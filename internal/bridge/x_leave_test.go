package bridge

import (
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// Through the program and the X Adapter: an X Chat group carries no
// can_leave, and chats.leave answers unsupported before it reads the key,
// with or without one, and nothing reaches X. The one-to-one Chat can
// still be left.
func TestXChatGroupLeaveIsUnsupportedBeforeTheKey(t *testing.T) {
	h := xSignedInWithChats(t)
	rows := map[string]map[string]any{}
	for _, item := range h.ok("chats.list", map[string]any{"account": xAccountID})["chats"].([]any) {
		row := item.(map[string]any)
		rows[row["id"].(string)] = row
	}
	if g := rows[xGroupChat]; g == nil || g["can_leave"] != nil {
		t.Errorf("the X Chat group's row: %v", g)
	}
	if dm := rows[xDMChat]; dm == nil || dm["can_leave"] != true {
		t.Errorf("the one-to-one Chat's row: %v", dm)
	}
	before := len(h.conn.written())
	for _, params := range []map[string]any{{"chat": xGroupChat}, {"chat": xGroupChat, "key": "x-leave-1"}} {
		if _, code := h.call("chats.leave", params); code != protocol.CodeUnsupported {
			t.Errorf("chats.leave %v: %q", params, code)
		}
	}
	if got := h.conn.written()[before:]; len(got) != 0 {
		t.Errorf("X got %v", got)
	}
	// The refusals never recorded the key, so the one-to-one Chat's leave
	// takes it rather than answering key_reused. (The fake connector has
	// no chat delete, so that leave itself is not_done.)
	if res, code := h.call("chats.leave", map[string]any{"chat": xDMChat, "key": "x-leave-1"}); code != "" || res["status"] == nil {
		t.Errorf("the one-to-one leave under the same key: %v, %q", res, code)
	}
}
