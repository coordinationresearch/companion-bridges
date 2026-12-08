package bridge

import (
	"context"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/id"
)

func (r *recSink) typings() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, e := range r.events {
		if strings.HasPrefix(e, "typing ") {
			out = append(out, e)
		}
	}
	return out
}

// typingRoom makes the stored one-to-one Chat with the fixture person, as
// bridgev2 makes it, and returns its room.
func typingRoom(t *testing.T, m *matrix) networkid.PortalKey {
	t.Helper()
	key := networkid.PortalKey{ID: fixtureChat, Receiver: fixtureAccount}
	if _, err := m.BotIntent().CreateRoom(context.Background(), &mautrix.ReqCreateRoom{IsDirect: true, BeeperLocalRoomID: m.GenerateDeterministicRoomID(key)}); err != nil {
		t.Fatal(err)
	}
	return key
}

// Someone else typing in a stored Chat reaches the sink with the Chat's
// stored ID and the person's user ID, the IDs chats.list and messages.page
// use; a stop (timeout 0) reaches it as typing false.
func TestMarkTypingPassesTheGhostsTyping(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	key := typingRoom(t, m)
	room := m.GenerateDeterministicRoomID(key)
	ghost := m.GhostIntent(fixtureOther)
	if err := ghost.MarkTyping(ctx, room, bridgev2.TypingTypeText, 15*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := ghost.MarkTyping(ctx, room, bridgev2.TypingTypeRecordingMedia, 15*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := ghost.MarkTyping(ctx, room, bridgev2.TypingTypeText, 0); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"typing " + fixtureChat + " " + fixtureOther + " true 15s",
		"typing " + fixtureChat + " " + fixtureOther + " true 15s",
		"typing " + fixtureChat + " " + fixtureOther + " false 0s",
	}
	got := sink.typings()
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("typing\n got %q\nwant %q", got, want)
	}
}

// The account's own typing, from its other devices as the Owner or as the
// ghost of its own user ID, and the bot's, never reach the sink.
func TestMarkTypingDropsTheAccountsOwn(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	room := m.GenerateDeterministicRoomID(typingRoom(t, m))
	owner, _, err := m.NewUserIntent(ctx, ownerMXID, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, who := range []bridgev2.MatrixAPI{owner, m.GhostIntent(fixtureAccount), m.BotIntent()} {
		if err := who.MarkTyping(ctx, room, bridgev2.TypingTypeText, 15*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if got := sink.typings(); len(got) != 0 {
		t.Errorf("the account's own typing went out: %q", got)
	}
}

// Typing in a room the program can't map to a stored Chat is dropped: a
// portal with no room yet (a bare portal a typing notice made), a room ID
// that names no portal, and a portal whose Chat is not stored.
func TestMarkTypingDropsAnUnmappedRoom(t *testing.T) {
	ctx := context.Background()
	m, sink := newStandIn(t)
	ghost := m.GhostIntent(fixtureOther)
	notStored := m.GenerateDeterministicRoomID(networkid.PortalKey{ID: "15555550124@s.whatsapp.net", Receiver: fixtureAccount})
	for _, room := range []id.RoomID{"", "!elsewhere:example.invalid", notStored} {
		if err := ghost.MarkTyping(ctx, room, bridgev2.TypingTypeText, 15*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if got := sink.typings(); len(got) != 0 {
		t.Errorf("typing in an unmapped room went out: %q", got)
	}
}

// Through bridgev2's own handling of a connector's typing notice, as Slack
// sends one: someone else's typing reaches the sink as that person, their
// message that follows stops it, and the account's own typing from another
// device never does.
func TestTypingThroughBridgev2(t *testing.T) {
	sink := &recSink{}
	sess, _, st := openSlackWith(t, sink)
	ch := slackChannelEvents(t, sess, st)
	ch.message("first", 1000, "", false, nil)
	sink.reset()
	ch.remote(&simplevent.Typing{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventTyping, PortalKey: ch.key, Sender: bridgev2.EventSender{Sender: slOther}},
		Timeout:   5 * time.Second,
	})
	ch.remote(&simplevent.Typing{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventTyping, PortalKey: ch.key,
			Sender: bridgev2.EventSender{IsFromMe: true, SenderLogin: slAccount, Sender: slSelf}},
		Timeout: 5 * time.Second,
	})
	ch.message("second", 2000, "", false, nil)
	want := []string{
		"typing " + slChannel + " " + slOther + " true 5s",
		"typing " + slChannel + " " + slOther + " false 0s",
	}
	if got := sink.typings(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("typing\n got %q\nwant %q", got, want)
	}
}
