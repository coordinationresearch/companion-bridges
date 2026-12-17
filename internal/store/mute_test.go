package store

import (
	"path/filepath"
	"testing"
)

// A mute is recorded only on a stored Chat: one that isn't stored, such as
// a Chat deleted while its mute waited, is an error, so chats.mute never
// answers done with no row holding the mute.
func TestSetChatMutedNeedsAStoredChat(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.SetChatMuted("15555550123@fixture", MutedForever); err == nil {
		t.Error("a mute of a Chat the store doesn't hold was taken")
	}
	if err := s.EnsureChat("15555550123@fixture", "", "dm"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetChatMuted("15555550123@fixture", MutedForever); err != nil {
		t.Errorf("a mute of a stored Chat: %v", err)
	}
	if c, err := s.GetChat("15555550123@fixture"); err != nil || c == nil || c.MutedUntil != MutedForever {
		t.Errorf("the stored Chat: %+v %v", c, err)
	}
}
