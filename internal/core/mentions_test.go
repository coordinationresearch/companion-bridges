package core

import (
	"bytes"
	"context"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// markingNet is the fake Network as Slack is: its messages say whom they
// mention.
type markingNet struct{ *fakeNet }

func (markingNet) MarksMentions() bool { return true }

// startMarking is start over markingNet.
func startMarking(t *testing.T, dir string, fake *fakeNet) *harness {
	t.Helper()
	out := &bytes.Buffer{}
	svc, err := New(dir, Build{Version: "test", Commit: "abc", Source: "https://example.invalid"}, protocol.NewWriter(out), nil, markingNet{fake})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)
	return &harness{t: t, dir: dir, fake: fake, svc: svc, out: out}
}

// seedMentions stores a channel and, in the other Chat, an unread message
// that mentions the account.
func seedMentions(t *testing.T, st *store.Store) {
	t.Helper()
	must(t, st.EnsureChat(fakeOtherChat, fakeAccount, "group"))
	must(t, st.MarkChannel(fakeOtherChat, true))
	must(t, st.EnsureChat(fakeOwnChat, fakeAccount, "dm"))
	_, err := st.InsertMessages([]store.Message{
		{Chat: fakeOtherChat, ID: "m1", Sender: fakeOther, TS: 1000, Kind: "text", Text: "invented", MentionsMe: true},
		{Chat: fakeOtherChat, ID: "m2", Sender: fakeOther, TS: 2000, Kind: "text", Text: "invented"},
	}, true)
	must(t, err)
}

// On a Network that marks mentions, a Chat row says how many of its unread
// messages mention the account, even none, and a message that does says
// so. The account names its workspace when the Network gives one.
func TestMentionsAndTeamNameGoOutOnSlacksShape(t *testing.T) {
	dir, fake := signedIn(t)
	svcHarness := startMarking(t, dir, fake)
	st := svcHarness.svc.slotFor("fake", fakeAccount).st
	seedMentions(t, st)
	fake.mu.Lock()
	fake.profile = Profile{Name: "Invented Person", TeamName: "Invented Workspace"}
	fake.mu.Unlock()

	row := listed(t, svcHarness, otherChatID)
	if row["channel"] != true || row["unread_mentions"] != float64(1) || row["kind"] != "group" {
		t.Errorf("the channel's row: %v", row)
	}
	if own := listed(t, svcHarness, ownChatID); own["unread_mentions"] != float64(0) {
		t.Errorf("a Chat with no mentions: %v", own["unread_mentions"])
	}
	var marked []bool
	for _, item := range svcHarness.ok("messages.page", map[string]any{"chat": otherChatID})["messages"].([]any) {
		m := item.(map[string]any)
		marked = append(marked, m["mentions_me"] == true)
		if v, ok := m["mentions_me"]; ok && v != true {
			t.Errorf("mentions_me is %v, not left out", v)
		}
	}
	if len(marked) != 2 || marked[0] || !marked[1] {
		t.Errorf("mentions_me on the page, newest first: %v", marked)
	}
	if acc := accountRow(t, svcHarness); acc["team_name"] != "Invented Workspace" {
		t.Errorf("the account: %v", acc)
	}
}

// On every other Network the rows read as before: no channel, no
// unread_mentions, no mentions_me and no team_name.
func TestMentionFieldsAreAbsentElsewhere(t *testing.T) {
	h, st := readsHarness(t)
	must(t, st.EnsureChat(fakeOtherChat, fakeAccount, "group"))
	_, err := st.InsertMessages([]store.Message{{Chat: fakeOtherChat, ID: "m1", Sender: fakeOther, TS: 1000, Kind: "text", Text: "invented"}}, true)
	must(t, err)
	h.fake.mu.Lock()
	h.fake.profile = Profile{Name: "Invented Person"}
	h.fake.mu.Unlock()
	for _, item := range h.ok("chats.list", map[string]any{"account": accountKey})["chats"].([]any) {
		row := item.(map[string]any)
		for _, field := range []string{"channel", "unread_mentions"} {
			if _, ok := row[field]; ok {
				t.Errorf("%s holds %s: %v", row["id"], field, row[field])
			}
		}
	}
	for _, item := range h.ok("messages.page", map[string]any{"chat": otherChatID})["messages"].([]any) {
		if v, ok := item.(map[string]any)["mentions_me"]; ok {
			t.Errorf("a message holds mentions_me: %v", v)
		}
	}
	if acc := accountRow(t, h); acc["team_name"] != nil {
		t.Errorf("the account holds team_name: %v", acc["team_name"])
	}
}
