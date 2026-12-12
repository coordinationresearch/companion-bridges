package connector

import (
	"context"
	"errors"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

// A custom emoji whose picture the client doesn't know in the Chat is
// surely not sent: Roam would take a bare name as a reaction with no
// picture. The refusal is certain, so the program answers not_done.
func TestReactionWithAnUnknownCustomEmojiIsNotSent(t *testing.T) {
	c := &RoamClient{meta: &UserLoginMetadata{}}
	c.meta.CustomEmoji.learn("chat-b", 1, map[string]string{":invented:": fileB})
	msg := &bridgev2.MatrixReaction{}
	msg.Portal = &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "chat-a"}}}
	msg.Content = &event.ReactionEventContent{RelatesTo: event.RelatesTo{Key: ":invented:"}}
	_, err := c.HandleMatrixReaction(context.Background(), msg)
	var ms bridgev2.MessageStatus
	if !errors.As(err, &ms) || !ms.IsCertain {
		t.Fatalf("a custom emoji with no picture in the Chat: %v", err)
	}
	if code := c.emojiCode("chat-b", ":invented:"); code != ":invented::"+fileB+":" {
		t.Errorf("the code where the Chat knows the picture: %q", code)
	}
}
