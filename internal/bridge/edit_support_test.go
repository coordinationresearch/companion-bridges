package bridge

import (
	"path/filepath"
	"testing"

	linkedin "go.mau.fi/mautrix-linkedin/pkg/connector"
	"go.mau.fi/mautrix-meta/pkg/igconnector"
	slack "go.mau.fi/mautrix-slack/pkg/connector"
	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	whatsapp "go.mau.fi/mautrix-whatsapp/pkg/connector"
	"maunium.net/go/mautrix/bridgev2"
)

// Every connector the program runs handles edits and removals, as bridgev2
// asks it to. A connector that drops either fails to build here, and the
// table in the pull request that added delete goes out of date.
var (
	_ bridgev2.EditHandlingNetworkAPI      = (*whatsapp.WhatsAppClient)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI = (*whatsapp.WhatsAppClient)(nil)
	_ bridgev2.EditHandlingNetworkAPI      = (*igconnector.IGClient)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI = (*igconnector.IGClient)(nil)
	_ bridgev2.EditHandlingNetworkAPI      = (*slack.SlackClient)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI = (*slack.SlackClient)(nil)
	_ bridgev2.EditHandlingNetworkAPI      = (*linkedin.LinkedInClient)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI = (*linkedin.LinkedInClient)(nil)
	_ bridgev2.EditHandlingNetworkAPI      = (*twitter.TwitterClient)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI = (*twitter.TwitterClient)(nil)
)

// A Session takes edits and deletes when its signed-in connector handles
// them. Core asks before it uses a key, so a Network whose connector handles
// neither answers unsupported, not not_done.
func TestTakesEditsAndDeletesFollowTheConnector(t *testing.T) {
	f := newIGFake()
	ig, _ := openIG(t, igAdapter{Instagram: NewInstagram(), f: f}, filepath.Join(t.TempDir(), igMain), igMain)
	defer ig.Close()
	if !ig.TakesEdits() || !ig.TakesDeletes() {
		t.Errorf("a connector that handles both: edits %v, deletes %v", ig.TakesEdits(), ig.TakesDeletes())
	}
	// The LinkedIn fixture's client handles neither.
	li, _, _ := openLinkedIn(t)
	if li.TakesEdits() || li.TakesDeletes() {
		t.Errorf("a connector that handles neither: edits %v, deletes %v", li.TakesEdits(), li.TakesDeletes())
	}
}
