package core

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// listAll pages chats.list with extra params one Chat at a time, and gives
// each row by ID and the IDs in order.
func listAll(t *testing.T, h *harness, extra map[string]any) (map[string]map[string]any, []string) {
	t.Helper()
	rows := map[string]map[string]any{}
	var order []string
	cursor := ""
	for i := 0; i < 50; i++ {
		params := map[string]any{"account": accountKey, "limit": 1}
		for k, v := range extra {
			params[k] = v
		}
		if cursor != "" {
			params["cursor"] = cursor
		}
		page := h.ok("chats.list", params)
		for _, item := range page["chats"].([]any) {
			row := item.(map[string]any)
			id := row["id"].(string)
			if _, seen := rows[id]; seen {
				t.Fatalf("%s listed twice", id)
			}
			rows[id] = row
			order = append(order, id)
		}
		if page["more"] != true {
			return rows, order
		}
		cursor = page["next"].(string)
	}
	t.Fatal("the list never ended")
	return nil, nil
}

// hello names the left parameter of chats.list, so a caller can tell a
// program that answers it from an older one.
func TestHelloSaysChatsListTakesLeft(t *testing.T) {
	h, _, _ := leaveHarness(t)
	features, _ := h.ok("hello", nil)["features"].([]any)
	if !slices.Contains(features, any("chats.list.left")) {
		t.Errorf("hello's features: %v", features)
	}
}

// chats.list with left: true also lists the Chats the account left, each
// with left: true and no can_leave, in the same order as the rest. Without
// it the answer is as before: no left Chat, no left field, and a cursor
// that holds only the last Chat's time and ID.
func TestChatsListWithLeftChats(t *testing.T) {
	h, st, _ := leaveHarness(t)
	moreChats(t, st)
	before, beforeOrder := listAll(t, h, nil)
	if res := h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "L1"}); res["status"] != StatusDone {
		t.Fatalf("the leave: %v", res)
	}

	plain, plainOrder := listAll(t, h, nil)
	if _, ok := plain[leaveGroupID]; ok {
		t.Error("the default list holds the left Chat")
	}
	for id, row := range plain {
		if _, ok := row["left"]; ok {
			t.Errorf("%s in the default list carries left", id)
		}
		if a, b := mustJSON(row), mustJSON(before[id]); a != b {
			t.Errorf("%s changed in the default list:\n%s\n%s", id, b, a)
		}
	}
	if want := slices.DeleteFunc(slices.Clone(beforeOrder), func(id string) bool { return id == leaveGroupID }); !slices.Equal(plainOrder, want) {
		t.Errorf("default order %v, want %v", plainOrder, want)
	}
	page := h.ok("chats.list", map[string]any{"account": accountKey, "limit": 1})
	raw, _ := base64.RawURLEncoding.DecodeString(page["next"].(string))
	first := page["chats"].([]any)[0].(map[string]any)["id"].(string)
	c, _ := h.svc.slotFor("fake", fakeAccount).st.GetChat(chatOf(first))
	if want := mustJSON(store.ChatCursor{TS: c.LastTS, ID: c.ID}); string(raw) != want {
		t.Errorf("the default cursor %s, want %s", raw, want)
	}

	wide, wideOrder := listAll(t, h, map[string]any{"left": true})
	if !slices.Equal(wideOrder, beforeOrder) {
		t.Errorf("the wide list's order %v, want %v", wideOrder, beforeOrder)
	}
	if row := wide[leaveGroupID]; row["left"] != true || row["can_leave"] != nil {
		t.Errorf("the left Chat's row: %v", row)
	}
	for id, row := range plain {
		if a, b := mustJSON(wide[id]), mustJSON(row); a != b {
			t.Errorf("%s differs between the lists:\n%s\n%s", id, b, a)
		}
	}
}

// A cursor is only taken by a list of its own kind: one from the wide list
// would skip left Chats in the default list's order, and the other way
// round, so either crossing answers bad_request.
func TestChatsListCursorKeepsItsKind(t *testing.T) {
	h, st, _ := leaveHarness(t)
	moreChats(t, st)
	h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "L1"})
	wide := h.ok("chats.list", map[string]any{"account": accountKey, "limit": 1, "left": true})
	plain := h.ok("chats.list", map[string]any{"account": accountKey, "limit": 1})
	if wide["more"] != true || plain["more"] != true {
		t.Fatalf("one-Chat pages: %v, %v", wide, plain)
	}
	if _, code := h.call("chats.list", map[string]any{"account": accountKey, "cursor": wide["next"]}); code != "bad_request" {
		t.Errorf("a wide cursor in the default list: %q", code)
	}
	if _, code := h.call("chats.list", map[string]any{"account": accountKey, "cursor": plain["next"], "left": true}); code != "bad_request" {
		t.Errorf("a default cursor in the wide list: %q", code)
	}
	if _, code := h.call("chats.list", map[string]any{"account": accountKey, "cursor": wide["next"], "left": true}); code != "" {
		t.Errorf("a wide cursor in the wide list: %q", code)
	}
}

// A Chat marked leaving, whose leave's answer was lost, is not left: both
// lists give it as before, with no left field.
func TestALeavingChatListsAsBefore(t *testing.T) {
	h, st, leaveErr := leaveHarness(t)
	*leaveErr = errors.New("fixture: no answer")
	if res := h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "L1"}); res["status"] != StatusUnsure {
		t.Fatalf("the leave: %v", res)
	}
	if st.LeaveState(leaveGroup) != store.Leaving {
		t.Fatalf("the mark: %q", st.LeaveState(leaveGroup))
	}
	for _, extra := range []map[string]any{nil, {"left": true}} {
		rows, _ := listAll(t, h, extra)
		if row, ok := rows[leaveGroupID]; !ok || row["left"] != nil || row["can_leave"] != true {
			t.Errorf("the leaving Chat in the list with %v: %v", extra, row)
		}
	}
}

// A left Chat that returns lists in both lists again, with no left field.
func TestAReturnedChatListsInBoth(t *testing.T) {
	h, st, _ := leaveHarness(t)
	h.ok("chats.leave", map[string]any{"chat": leaveGroupID, "key": "L1"})
	if was := clearMark(t, st, leaveGroup); was != store.Left {
		t.Fatalf("the return found %q", was)
	}
	for _, extra := range []map[string]any{nil, {"left": true}} {
		rows, _ := listAll(t, h, extra)
		if row, ok := rows[leaveGroupID]; !ok || row["left"] != nil {
			t.Errorf("the returned Chat in the list with %v: %v", extra, row)
		}
	}
}

// moreChats stores two more one-to-one Chats, one with a message newer
// than the group's and one with none, so each list has pages on both sides
// of the group.
func moreChats(t *testing.T, st *store.Store) {
	t.Helper()
	must(t, st.EnsureChat("15555550124@fake", "", "dm"))
	must(t, st.EnsureChat("15555550125@fake", "", "dm"))
	_, err := st.InsertMessages([]store.Message{{Chat: "15555550124@fake", ID: "d1", Sender: "15555550124", TS: 2000, Kind: "text", Text: "fixture"}}, false)
	must(t, err)
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// chatOf is the Network's Chat ID inside a caller's Chat ID.
func chatOf(id string) string {
	const prefix = "fake##" + fakeAccount + "##"
	return id[len(prefix):]
}

// A row's left comes from the mark its page read: a Chat left after the
// page's read but before its rows are built never shows as left in the
// default list. The leave lands inside the build, through CanLeave.
func TestARowKeepsThePagesLeaveState(t *testing.T) {
	h, st, _ := leaveHarness(t)
	// A newer group lists first, so the leave lands while its row is built,
	// before the left group's.
	must(t, st.EnsureChat("120363000000000004@fake", "", "group"))
	_, err := st.InsertMessages([]store.Message{{Chat: "120363000000000004@fake", ID: "n1", Sender: "15555550123", TS: 2000, Kind: "text", Text: "fixture"}}, false)
	must(t, err)
	var once bool
	canLeaveHook = func() {
		if !once {
			once = true
			markLeftNow(t, st, leaveGroup)
		}
	}
	t.Cleanup(func() { canLeaveHook = nil })
	for _, item := range h.ok("chats.list", map[string]any{"account": accountKey})["chats"].([]any) {
		if row := item.(map[string]any); row["left"] != nil {
			t.Errorf("a row in the default list says left: %v", row)
		}
	}
	if !once {
		t.Fatal("the leave never landed")
	}
}

func markLeftNow(t *testing.T, st *store.Store, chat string) {
	t.Helper()
	if _, err := st.MarkLeaving(chat, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ConfirmLeave(chat, 2); err != nil {
		t.Fatal(err)
	}
}
