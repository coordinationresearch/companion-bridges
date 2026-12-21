package bridge

import (
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
)

func TestDeviceName(t *testing.T) {
	cases := map[string]string{
		"":                      "Companion",
		"   ":                   "Companion",
		"Test Mac":              "Companion (Test Mac)",
		strings.Repeat("a", 40): "Companion (" + strings.Repeat("a", 40) + ")",
		strings.Repeat("a", 41): "Companion",
		strings.Repeat("é", 40): "Companion (" + strings.Repeat("é", 40) + ")",
	}
	for in, want := range cases {
		if got := DeviceName(in); got != want {
			t.Errorf("DeviceName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestOwnChatIsOnlyTheAccountItself(t *testing.T) {
	ownPN := types.NewJID("15555550100", types.DefaultUserServer)
	ownLID := types.NewJID("155555501009999", types.HiddenUserServer)
	yes := []types.JID{ownPN, ownLID}
	no := []types.JID{
		types.NewJID("15555550123", types.DefaultUserServer),      // another person
		types.NewJID("155555501239999", types.HiddenUserServer),   // another person's hidden ID
		types.NewJID("15555550100", types.GroupServer),            // a group named like the number
		types.NewJID("15555550100-1600000000", types.GroupServer), // a group the account made
		types.NewJID("15555550100", types.HiddenUserServer),       // the phone number on the hidden server
		types.NewJID("155555501009999", types.DefaultUserServer),  // the hidden ID on the phone server
		types.NewJID("15555550100", types.BroadcastServer),
		types.NewJID("15555550100", types.NewsletterServer),
		types.NewJID("status", types.BroadcastServer),
		types.NewJID("", types.DefaultUserServer),
		{User: "15555550100", Server: types.DefaultUserServer, Device: 2}, // one device, not the Chat
		{},
	}
	for _, jid := range yes {
		if !isOwnJID(jid, ownPN, ownLID) {
			t.Errorf("%s should be the own Chat", jid)
		}
	}
	for _, jid := range no {
		if isOwnJID(jid, ownPN, ownLID) {
			t.Errorf("%s must not be the own Chat", jid)
		}
	}
	// An account that is not signed in owns no Chat at all.
	if isOwnJID(ownPN, types.JID{}, types.JID{}) || isOwnJID(types.NewJID("", types.DefaultUserServer), types.JID{}, types.JID{}) {
		t.Error("a signed-out account must own no Chat")
	}
	// A hidden ID alone does not open the phone-number Chat, or the reverse.
	if isOwnJID(ownPN, types.JID{}, ownLID) || isOwnJID(ownLID, ownPN, types.JID{}) {
		t.Error("each kind of ID must match its own kind")
	}
}

func TestRoomIDRoundTrip(t *testing.T) {
	keys := []networkid.PortalKey{
		{ID: "15555550123@s.whatsapp.net", Receiver: "15555550100"},
		{ID: "15555550100-1600000000@g.us"},
		{ID: "odd.id:with!marks", Receiver: "a.b:c"},
	}
	for _, key := range keys {
		got, ok := portalKeyFor(roomIDFor(key))
		if !ok || got != key {
			t.Errorf("round trip of %v gave %v, %v", key, got, ok)
		}
	}
	for _, bad := range []string{"", "!abc", "!zz.zz:companion.local", "!.:companion.local", "!6162.6162:elsewhere"} {
		if _, ok := portalKeyFor(id.RoomID(bad)); ok {
			t.Errorf("%q should not parse", bad)
		}
	}
}

func TestGhostIDRoundTrip(t *testing.T) {
	m := &matrix{}
	for _, user := range []networkid.UserID{"15555550123", "lid-155555501239999", "odd:id@x"} {
		got, ok := m.ParseGhostMXID(m.FormatGhostMXID(user))
		if !ok || got != user {
			t.Errorf("round trip of %q gave %q, %v", user, got, ok)
		}
	}
	if _, ok := m.ParseGhostMXID(ownerMXID); ok {
		t.Error("the Owner is not a ghost")
	}
}

func TestCodeLifetimes(t *testing.T) {
	w := WhatsApp{}
	if w.CodeLifetime(0).Seconds() != 60 || w.CodeLifetime(1).Seconds() != 20 || w.CodeLifetime(5).Seconds() != 20 {
		t.Error("the first code lasts 60 seconds and later ones 20")
	}
}
