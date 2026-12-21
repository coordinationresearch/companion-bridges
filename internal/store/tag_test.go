package store

import (
	"path/filepath"
	"testing"
)

// A tag is recorded only on a stored Chat: one that isn't stored, such as a
// Chat deleted while its tag waited, is an error, so chats.tag never
// answers done with no row holding the tag.
func TestSetChatTagNeedsAStoredChat(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.SetChatTag("15555550123@fixture", TagPinned); err == nil {
		t.Error("a tag of a Chat the store doesn't hold was taken")
	}
	if err := s.EnsureChat("15555550123@fixture", "", "dm"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetChatTag("15555550123@fixture", TagPinned); err != nil {
		t.Errorf("a tag of a stored Chat: %v", err)
	}
	if c, err := s.GetChat("15555550123@fixture"); err != nil || c == nil || c.Tag != TagPinned {
		t.Errorf("the stored Chat: %+v %v", c, err)
	}
}
