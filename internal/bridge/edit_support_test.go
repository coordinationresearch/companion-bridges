package bridge

import "testing"

// Only Instagram takes edits. Core asks before it uses an edit's key, so
// WhatsApp, LinkedIn and X answer unsupported, not not_done.
func TestOnlyInstagramTakesEdits(t *testing.T) {
	for _, ad := range []Adapter{WhatsApp{}, LinkedIn{}, X{}} {
		if (&Session{ad: ad}).TakesEdits() {
			t.Errorf("%s takes edits", ad.Name())
		}
	}
	if !(&Session{ad: NewInstagram()}).TakesEdits() {
		t.Error("Instagram takes no edits")
	}
}
