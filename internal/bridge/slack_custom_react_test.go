package bridge

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-slack/pkg/slackid"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// slEmojiKey is the key of an invented custom emoji of team, as the
// connector keys its picture.
func slEmojiKey(team, name string) string {
	return slackKey((&slackid.DirectMediaEmoji{TeamID: team, EmojiID: name, FileName: "0123abcd.png"}).MediaID())
}

// slEmojiTable gives the fixture's bridge.db the connector's emoji table,
// as mautrix-slack's schema makes it, with a row for each key by team.
func slEmojiTable(t *testing.T, sess *Session, rows map[string][2]string) {
	t.Helper()
	ctx := context.Background()
	if _, err := sess.br.DB.Exec(ctx, `CREATE TABLE emoji (
		team_id TEXT NOT NULL, emoji_id TEXT NOT NULL, value TEXT NOT NULL, alias TEXT, image_mxc TEXT,
		PRIMARY KEY (team_id, emoji_id))`); err != nil {
		t.Fatal(err)
	}
	for key, row := range rows {
		team, name := row[0], row[1]
		if _, err := sess.br.DB.Exec(ctx, `INSERT INTO emoji (team_id, emoji_id, value, alias, image_mxc) VALUES ($1, $2, $3, NULL, $4)`,
			team, name, "https://emoji.slack-edge.com/"+team+"/"+name+"/0123abcd.png", key); err != nil {
			t.Fatal(err)
		}
	}
}

// Slack takes a custom emoji in a reaction when the connector's own record
// of the workspace's emoji holds its key: that record is how the connector
// maps the key back to the shortcode it sends. A key the record lacks,
// another workspace's, and one that is no emoji's picture are refused, and
// no other Network takes custom emoji at all.
func TestSlackKnowsACustomEmojiByTheConnectorsRecord(t *testing.T) {
	ctx := context.Background()
	sess, _, _ := openSlack(t)
	party := slEmojiKey(slTeam, "invented-party")
	unseen := slEmojiKey(slTeam, "invented-unseen")
	elsewhere := slEmojiKey("T0ELSEWHERE", "invented-party")
	if known, err := sess.KnowsCustomEmoji(ctx, slChannel, party); known || err == nil {
		t.Errorf("with no emoji table: known %v, error %v", known, err)
	}
	slEmojiTable(t, sess, map[string][2]string{
		party:     {slTeam, "invented-party"},
		elsewhere: {"T0ELSEWHERE", "invented-party"},
	})
	if !sess.TakesCustomEmoji() {
		t.Error("Slack takes no custom emoji")
	}
	if known, err := sess.KnowsCustomEmoji(ctx, slChannel, party); !known || err != nil {
		t.Errorf("the workspace's own emoji: known %v, error %v", known, err)
	}
	file := slackKey((&slackid.DirectMediaFile{UserLoginID: slAccount, FileID: "F0INVENTED"}).MediaID())
	for name, key := range map[string]string{
		"an emoji the connector never saw": unseen,
		"another workspace's emoji":        elsewhere,
		"a file's picture":                 file,
		"a key of another server":          "mxc://example.invalid/0123abcd",
		"a Unicode emoji":                  "👍",
	} {
		if known, err := sess.KnowsCustomEmoji(ctx, slChannel, key); known || err != nil {
			t.Errorf("%s: known %v, error %v", name, known, err)
		}
	}
	if !(&Network{Adapter: Slack{}}).ReactsWithCustomEmoji() {
		t.Error("hello says Slack takes no custom emoji")
	}
	if !sess.OwnsCustomEmoji(unseen) || sess.OwnsCustomEmoji(elsewhere) || sess.OwnsCustomEmoji(file) {
		t.Error("OwnsCustomEmoji reads the workspace wrong")
	}
	// The longest key Slack's media IDs make keeps its shape and its name.
	long := strings.Repeat("n", 100)
	longKey := slackKey((&slackid.DirectMediaEmoji{TeamID: "T0123456789ABCDE", EmojiID: long, FileName: strings.Repeat("f", 32)}).MediaID())
	if name, _ := (Slack{}).ReactionPicture(ctx, nil, "", longKey); !core.IsCustomEmojiKey(longKey) || name != long {
		t.Errorf("the longest key (%d characters) reads %q", len(longKey), name)
	}
	for _, ad := range []Adapter{WhatsApp{}, NewInstagram(), LinkedIn{}, X{}} {
		if (&Session{ad: ad}).TakesCustomEmoji() || (&Network{Adapter: ad}).ReactsWithCustomEmoji() {
			t.Errorf("%s takes custom emoji", ad.Name())
		}
	}
	// A key of an emoji's name is Roam's shape, never Slack's: Slack refuses
	// it before the key is used, and Roam owns no link.
	if sess.OwnsCustomEmoji(":invented-party:") {
		t.Error("Slack owns a named key")
	}
	if known, err := sess.KnowsCustomEmoji(ctx, slChannel, ":invented-party:"); known || err != nil {
		t.Errorf("Slack knows a named key: %v, %v", known, err)
	}
	if !(&Session{ad: Roam{}}).TakesCustomEmoji() || !(&Network{Adapter: Roam{}}).ReactsWithCustomEmoji() {
		t.Error("Roam takes no custom emoji")
	}
	if !(Roam{}).OwnsCustomEmoji(nil, ":invented-party:") || (Roam{}).OwnsCustomEmoji(nil, party) || (Roam{}).OwnsCustomEmoji(nil, ":Invented:") {
		t.Error("Roam owns the wrong keys")
	}
}

// A reaction with a custom emoji's key goes to the connector with the key
// as it is, which the connector turns into the emoji's shortcode, and its
// bridge handle comes back as any reaction's.
func TestSlackReactsWithACustomEmojiKey(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	root := slMessages(t, sess, st)[slRoot]
	party := slEmojiKey(slTeam, "invented-party")
	ref, err := sess.React(ctx, slChannel, root, party)
	if err != nil || ref == "" {
		t.Fatalf("react with a custom emoji: %q %v", ref, err)
	}
	if got := conn.seen(); len(got) != 1 || got[0] != "react "+slRoot {
		t.Errorf("the Network saw %v", got)
	}
	rows, err := sess.br.DB.Reaction.GetAllToMessage(ctx, "", slRoot)
	if err != nil || len(rows) != 1 || string(rows[0].EmojiID) != party || string(rows[0].MXID) != ref {
		t.Errorf("bridgev2 keeps %+v, %v", rows, err)
	}
}

// unreact with an emoji takes back that one of the account's reactions and
// no other: a custom emoji by the name its key holds, as bridgev2 keeps
// one the account added (no picture URI beside it) or by the key itself,
// as the connector keeps one Slack sent, and a Unicode emoji by Slack's
// shortcode. An emoji the account has no reaction with is refused for
// sure, and with none, any one of them goes, as before.
func TestSlackUnreactTakesBackTheNamedReaction(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	slMessages(t, sess, st)
	root, err := st.FirstPart(slChannel, slRoot)
	if err != nil || root == nil {
		t.Fatal(root, err)
	}
	party := slEmojiKey(slTeam, "invented-party")
	other := slEmojiKey(slTeam, "invented-other")
	unused := slEmojiKey(slTeam, "invented-unused")
	room := networkid.PortalKey{ID: slChannel}
	rows := []*database.Reaction{
		{EmojiID: "+1", Emoji: "👍", MXID: "$fixture-thumbs"},
		{EmojiID: "invented-party", MXID: "$fixture-party"},
		{EmojiID: "invented-other", Emoji: other, MXID: "$fixture-other"},
		{EmojiID: "invented-party", MXID: "$fixture-their-party", SenderID: slOther},
	}
	for i, r := range rows {
		r.Room, r.MessageID, r.Timestamp = room, slRoot, time.UnixMilli(int64(5000+i))
		if r.SenderID == "" {
			r.SenderID = liAccount
		}
		if err := sess.br.DB.Reaction.Upsert(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := sess.Unreact(ctx, slChannel, *root, unused); !core.IsNotSent(err) {
		t.Errorf("unreact with an emoji the account has no reaction with: %v", err)
	}
	if got := conn.seen(); len(got) != 0 {
		t.Fatalf("a refused unreact reached the Network: %v", got)
	}
	for _, c := range []struct{ emoji, want string }{
		{party, "$fixture-party"},
		{other, "$fixture-other"},
		{"👍", "$fixture-thumbs"},
	} {
		took, err := sess.Unreact(ctx, slChannel, *root, c.emoji)
		if err != nil || took != c.want {
			t.Errorf("unreact %s took back %q, %v; want %s", c.emoji, took, err, c.want)
		}
		if r, err := sess.br.DB.Reaction.GetByMXID(ctx, id.EventID(c.want)); err != nil || r != nil {
			t.Errorf("bridgev2 still keeps %s: %+v %v", c.want, r, err)
		}
	}
	if r, err := sess.br.DB.Reaction.GetByMXID(ctx, "$fixture-their-party"); err != nil || r == nil {
		t.Errorf("someone else's reaction went: %v", err)
	}

	// With no emoji, the account's one reaction goes, whichever it is.
	ref, err := sess.React(ctx, slChannel, *root, "+")
	if err != nil {
		t.Fatal(err)
	}
	if took, err := sess.Unreact(ctx, slChannel, *root, ""); err != nil || took != ref {
		t.Errorf("unreact with no emoji took back %q, %v; want %s", took, err, ref)
	}
}

// A custom emoji's key names a reaction kept with its own key only when
// both are of the same workspace and emoji, and one kept with only a name
// by that name: another workspace's emoji of the same name is another.
func TestSlackSameReactionReadsACustomKeysWorkspace(t *testing.T) {
	party := slEmojiKey(slTeam, "invented-party")
	elsewhere := slEmojiKey("T0ELSEWHERE", "invented-party")
	for _, c := range []struct {
		name string
		r    *database.Reaction
		want bool
	}{
		{"added through the bridge", &database.Reaction{EmojiID: "invented-party"}, true},
		{"sent by Slack with the same key", &database.Reaction{EmojiID: "invented-party", Emoji: party}, true},
		{"another workspace's of the same name", &database.Reaction{EmojiID: "invented-party", Emoji: elsewhere}, false},
		{"another emoji", &database.Reaction{EmojiID: "invented-other"}, false},
		{"a Unicode emoji under the name", &database.Reaction{EmojiID: "invented-party", Emoji: "🎉"}, false},
	} {
		if got := (Slack{}).SameReaction(party, c.r); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	// A key naming a standard emoji, which no custom emoji may, is not 👍.
	if (Slack{}).SameReaction(slEmojiKey(slTeam, "+1"), &database.Reaction{EmojiID: "+1"}) {
		t.Error("a custom key named +1 matches the 👍 reaction")
	}
}

// A variation selector doesn't keep an unreact from finding its reaction:
// a Network may keep ❤️ with one and the store without, or the other way.
func TestSameReactionIgnoresVariationSelectors(t *testing.T) {
	sess := &Session{ad: WhatsApp{}}
	if !sess.sameReaction("❤", &database.Reaction{Emoji: "❤️"}) || !sess.sameReaction("❤️", &database.Reaction{Emoji: "❤"}) {
		t.Error("❤ and ❤️ name different reactions")
	}
	if sess.sameReaction("❤️", &database.Reaction{Emoji: "👍"}) {
		t.Error("❤️ names 👍")
	}
}
