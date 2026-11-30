package core

import (
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// ownChatWithSplitMessage stores, in the own Chat, a message m1 split into
// parts "a" and "b", and two later messages.
func ownChatWithSplitMessage(t *testing.T) (*harness, *store.Store) {
	t.Helper()
	h, st := readsHarness(t)
	must(t, st.EnsureChat(fakeOwnChat, "", "dm"))
	_, err := st.InsertMessages([]store.Message{
		{Chat: fakeOwnChat, ID: "m1", Part: "a", Ref: "$1a", Sender: fakeAccount, FromMe: true, TS: 1000, Kind: "text", Text: "fixture one"},
		{Chat: fakeOwnChat, ID: "m1", Part: "b", Ref: "$1b", Sender: fakeAccount, FromMe: true, TS: 1000, Kind: "image"},
		{Chat: fakeOwnChat, ID: "m2", Ref: "$2", Sender: fakeAccount, FromMe: true, TS: 2000, Kind: "text", Text: "fixture two"},
		{Chat: fakeOwnChat, ID: "m3", Ref: "$3", Sender: fakeAccount, FromMe: true, TS: 3000, Kind: "text", Text: "fixture three"},
	}, false)
	must(t, err)
	return h, st
}

// react and a send's reply name one part of a split message at the Network:
// the part asked for, and the first part when none is.
func TestWritesTargetAPart(t *testing.T) {
	h, _ := ownChatWithSplitMessage(t)
	for _, c := range []struct {
		params map[string]any
		want   string
	}{
		{map[string]any{"chat": ownChatID, "key": "R1", "message": "m1", "emoji": "👍"}, "m1/a"},
		{map[string]any{"chat": ownChatID, "key": "R2", "message": "m1", "part": "b", "emoji": "👍"}, "m1/b"},
	} {
		if st := h.ok("react", c.params); st["status"] != StatusDone || h.fake.targeted("react") != c.want {
			t.Errorf("react %v: %v, named %q", c.params, st, h.fake.targeted("react"))
		}
	}
	if st := h.ok("react", map[string]any{"chat": ownChatID, "key": "R3", "message": "m1", "part": "z", "emoji": "👍"}); st["status"] != StatusNotDone {
		t.Errorf("react on a part that is not stored: %v", st)
	}
	for _, c := range []struct {
		params map[string]any
		want   string
	}{
		{map[string]any{"chat": ownChatID, "key": "S1", "text": "fixture", "reply_to": "m1"}, "m1/a"},
		{map[string]any{"chat": ownChatID, "key": "S2", "text": "fixture", "reply_to": "m1", "reply_to_part": "b"}, "m1/b"},
	} {
		if st := h.ok("send", c.params); st["status"] != StatusDone || h.fake.targeted("reply") != c.want {
			t.Errorf("send %v: %v, replied to %q", c.params, st, h.fake.targeted("reply"))
		}
	}
}

// A reply the Network put under another message, as Slack puts one under
// its thread's first message, is stored and answered with that message as
// its reply_to, not the one asked for.
func TestReplyStoresWhereTheNetworkPutIt(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	h.fake.replyRoot = "m1"
	res := h.ok("send", map[string]any{"chat": ownChatID, "key": "S1", "text": "fixture", "reply_to": "m3"})
	if res["status"] != StatusDone {
		t.Fatalf("send: %v", res)
	}
	if got := res["result"].(map[string]any)["message"].(map[string]any)["reply_to"]; got != "m1" {
		t.Errorf("the answer says it replied to %v, want m1", got)
	}
	m, err := st.GetMessage(fakeOwnChat, fakeOwnChat+":"+fakeAccount+":3EB0FAKE", "")
	must(t, err)
	if m == nil || m.ReplyTo != "m1" {
		t.Errorf("stored reply: %+v", m)
	}
}

// On a Network that keeps every reaction the account adds to a message
// (Slack), a second reaction leaves the first in place, and unreact takes
// back in the store only the reaction the Network took back, by its bridge
// handle. Elsewhere a reaction replaces the account's last one.
func TestSeveralReactionsStayAsTheNetworkKeepsThem(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	h.fake.several = true
	for i, emoji := range []string{"👍", "🎉"} {
		h.ok("react", map[string]any{"chat": ownChatID, "key": "R" + emoji, "message": "m2", "emoji": emoji})
		m, err := st.GetMessage(fakeOwnChat, "m2", "")
		must(t, err)
		if len(m.Reactions) != i+1 {
			t.Fatalf("after reacting %s: %+v", emoji, m.Reactions)
		}
	}
	h.fake.unreacted = "$react-👍"
	if res := h.ok("unreact", map[string]any{"chat": ownChatID, "key": "U1", "message": "m2"}); res["status"] != StatusDone {
		t.Fatalf("unreact: %v", res)
	}
	m, err := st.GetMessage(fakeOwnChat, "m2", "")
	must(t, err)
	if len(m.Reactions) != 1 || m.Reactions[0].Emoji != "🎉" {
		t.Errorf("after the Network took back 👍: %+v", m.Reactions)
	}

	h.fake.several = false
	for _, emoji := range []string{"👍", "🎉"} {
		h.ok("react", map[string]any{"chat": ownChatID, "key": "S" + emoji, "message": "m3", "emoji": emoji})
	}
	m, err = st.GetMessage(fakeOwnChat, "m3", "")
	must(t, err)
	if len(m.Reactions) != 1 || m.Reactions[0].Emoji != "🎉" {
		t.Errorf("one reaction per person: %+v", m.Reactions)
	}
}

// A reply the Network sent as no reply, as bridgev2 does when the target
// went between the check and the send, is stored and answered with no
// reply_to, since nothing on the Network ties it to the target.
func TestReplySentAsNoReplyStoresNone(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	h.fake.noReply = true
	res := h.ok("send", map[string]any{"chat": ownChatID, "key": "S1", "text": "fixture", "reply_to": "m3"})
	if res["status"] != StatusDone {
		t.Fatalf("send: %v", res)
	}
	if got, ok := res["result"].(map[string]any)["message"].(map[string]any)["reply_to"]; ok && got != "" {
		t.Errorf("the answer says it replied to %v", got)
	}
	m, err := st.GetMessage(fakeOwnChat, fakeOwnChat+":"+fakeAccount+":3EB0FAKE", "")
	must(t, err)
	if m == nil || m.ReplyTo != "" {
		t.Errorf("stored reply: %+v", m)
	}
}

// unreact takes the account's own reaction back, under the rules of every
// write: only in the own Chat, and once per key.
func TestUnreact(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	h.ok("react", map[string]any{"chat": ownChatID, "key": "R1", "message": "m1", "part": "b", "emoji": "👍"})
	must(t, st.PutReaction(fakeOwnChat, "m1", store.Reaction{Sender: fakeOther, Emoji: "!", Part: "b", Ref: "$r9"}, false))
	params := map[string]any{"account": accountKey, "chat": ownChatID, "key": "U1", "message": "m1", "part": "b"}
	if res := h.ok("unreact", params); res["status"] != StatusDone || h.fake.targeted("unreact") != "m1/b" {
		t.Fatalf("unreact: %v, named %q", res, h.fake.targeted("unreact"))
	}
	m, err := st.GetMessage(fakeOwnChat, "m1", "b")
	must(t, err)
	if len(m.Reactions) != 1 || m.Reactions[0].Sender != fakeOther {
		t.Errorf("reactions after unreact: %+v", m.Reactions)
	}
	if res := h.ok("unreact", params); res["status"] != StatusDone || h.fake.called("unreact") != 1 {
		t.Errorf("the same key again: %v, %d calls", res, h.fake.called("unreact"))
	}
	for _, c := range []struct {
		params map[string]any
		code   string
	}{
		{map[string]any{"account": accountKey, "chat": otherChatID, "key": "U2", "message": "m1"}, protocol.CodeNotOwnChat},
		{map[string]any{"account": accountKey, "chat": ownChatID, "message": "m1"}, protocol.CodeKeyRequired},
		{map[string]any{"account": "fake:15555550199", "chat": ownChatID, "key": "U3", "message": "m1"}, protocol.CodeBadRequest},
		{map[string]any{"account": accountKey, "chat": ownChatID, "key": "U4"}, protocol.CodeBadRequest},
	} {
		if _, code := h.call("unreact", c.params); code != c.code {
			t.Errorf("unreact %v: got %q, want %s", c.params, code, c.code)
		}
	}
	if h.fake.called("unreact") != 1 {
		t.Error("a refused unreact reached the Network")
	}
}

// markRead with up_to marks through that message and no further.
func TestMarkReadUpTo(t *testing.T) {
	h, _ := ownChatWithSplitMessage(t)
	if _, code := h.call("markRead", map[string]any{"chat": ownChatID, "key": "M1", "up_to": "m9"}); code != protocol.CodeBadRequest {
		t.Errorf("up_to a message not in the Chat: %q", code)
	}
	if st := h.ok("send.status", map[string]any{"account": accountKey, "key": "M1"}); st["status"] != StatusNeverStarted {
		t.Errorf("a refused markRead used its key: %v", st)
	}
	if h.fake.called("read") != 0 {
		t.Error("a refused markRead reached the Network")
	}
	if st := h.ok("markRead", map[string]any{"chat": ownChatID, "key": "M2", "up_to": "m2"}); st["status"] != StatusDone || h.fake.targeted("read") != "m2/" {
		t.Fatalf("markRead up_to m2: %v, named %q", st, h.fake.targeted("read"))
	}
	if row := listed(t, h, ownChatID); row["read_up_to"].(map[string]any)["id"] != "m2" {
		t.Errorf("read_up_to: %v", row["read_up_to"])
	}
	if st := h.ok("markRead", map[string]any{"chat": ownChatID, "key": "M3"}); st["status"] != StatusDone || h.fake.targeted("read") != "m3/" {
		t.Errorf("markRead with no up_to: %v, named %q", st, h.fake.targeted("read"))
	}
	// up_to is the caller's cutoff, which the Session must not mark past;
	// with none the mark means the whole Chat.
	if n := h.fake.called("cutoff"); n != 1 {
		t.Errorf("%d marks went as a cutoff, want the one with up_to", n)
	}
}

// markRead with up_to passes the own-Chat gate before it looks up up_to, so a
// Chat that is not the own Chat is refused the same way whatever it holds,
// and a signed-out account answers not_signed_in.
func TestMarkReadUpToPassesTheGateFirst(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	must(t, st.EnsureChat(fakeOtherChat, "", "dm"))
	_, err := st.InsertMessages([]store.Message{{Chat: fakeOtherChat, ID: "o1", Sender: fakeOther, TS: 1000, Kind: "text", Text: "fixture"}}, false)
	must(t, err)
	for _, upTo := range []string{"o1", "o9"} {
		if _, code := h.call("markRead", map[string]any{"chat": otherChatID, "key": "M" + upTo, "up_to": upTo}); code != protocol.CodeNotOwnChat {
			t.Errorf("up_to %s in a Chat that is not the own Chat: %q", upTo, code)
		}
	}
	h.ok("logout", map[string]any{"account": accountKey})
	if _, code := h.call("markRead", map[string]any{"chat": ownChatID, "key": "M4", "up_to": "m9"}); code != protocol.CodeNotSignedIn {
		t.Errorf("markRead up_to for a signed-out account: %q", code)
	}
}

// A mark through a message older than the Chat's read mark leaves the mark
// where it is, and the unread count with it.
func TestMarkReadUpToAnOlderMessageKeepsTheCount(t *testing.T) {
	h, st := ownChatWithSplitMessage(t)
	_, err := st.InsertMessages([]store.Message{
		{Chat: fakeOwnChat, ID: "m4", Ref: "$4", Sender: fakeOther, TS: 4000, Kind: "text", Text: "fixture four"},
		{Chat: fakeOwnChat, ID: "m5", Ref: "$5", Sender: fakeOther, TS: 5000, Kind: "text", Text: "fixture five"},
	}, false)
	must(t, err)
	h.ok("markRead", map[string]any{"chat": ownChatID, "key": "M1"})
	h.ok("markRead", map[string]any{"chat": ownChatID, "key": "M2", "up_to": "m2"})
	row := listed(t, h, ownChatID)
	if row["read_up_to"].(map[string]any)["id"] != "m5" || row["unread"] != float64(0) {
		t.Errorf("after a mark through an older message: read_up_to %v, unread %v", row["read_up_to"], row["unread"])
	}
}

// history.delete never runs beside a sign-in on the same Network, which
// could be the same account joining the history being deleted.
func TestHistoryDeleteWaitsForASignIn(t *testing.T) {
	h := keptHarness(t)
	login := h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})["login"]
	if _, code := h.call("history.delete", map[string]any{"network": "fake", "account": fakeAccount}); code != protocol.CodeBadRequest {
		t.Errorf("history.delete during a sign-in: %q", code)
	}
	if rows := accountRows(t, h); len(rows) != 1 || rows[0]["history"] != true {
		t.Fatalf("the kept history was touched: %v", rows)
	}
	h.ok("login.cancel", map[string]any{"login": login})
	h.ok("history.delete", map[string]any{"network": "fake", "account": fakeAccount})
}
