package bridge

import (
	"context"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// OwnMessageReactions is an Adapter for a Network where the account owns no
// Chat and the one write allowed is a reaction, or its removal, on a
// message the account sent itself. LinkedIn is one.
type OwnMessageReactions interface {
	ReactsOnOwnMessages() bool
}

func reactsOnOwnMessages(ad Adapter) bool {
	r, ok := ad.(OwnMessageReactions)
	return ok && r.ReactsOnOwnMessages()
}

// IsOwnMessage implements core.OwnMessages. It reads bridgev2's own record
// of the message, which holds the sender the Network gave, and asks the
// connector whether that sender is the account. A Chat the store does not
// hold, or a message bridgev2 does not know, is never the account's.
func (s *Session) IsOwnMessage(ctx context.Context, chat string, target store.Message) bool {
	if !reactsOnOwnMessages(s.ad) || chat == "" {
		return false
	}
	login := s.login()
	if login == nil || login.Client == nil {
		return false
	}
	c, err := s.st.GetChat(chat)
	if err != nil || c == nil {
		return false
	}
	key := networkid.PortalKey{ID: networkid.PortalID(chat), Receiver: networkid.UserLoginID(c.Receiver)}
	row, err := s.br.DB.Message.GetPartByID(ctx, login.ID, networkid.MessageID(target.ID), networkid.PartID(target.Part))
	return err == nil && ownMessageRow(ctx, login, key, row) && !s.messageRequest(ctx, key)
}

// ownMessageRow reports whether row is a message in the portal key that the
// account sent itself.
func ownMessageRow(ctx context.Context, login *bridgev2.UserLogin, key networkid.PortalKey, row *database.Message) bool {
	return row != nil && row.Room == key && row.SenderID != "" && login.Client.IsThisUser(ctx, row.SenderID)
}

// reactionOnOwnMessage is deliver's half of the rule: evt is a reaction in
// the portal key on a message the account sent, or the removal of the
// account's own reaction on such a message. Anything else, an edit, a
// removal of a message and a read mark among them, is not.
func (s *Session) reactionOnOwnMessage(ctx context.Context, login *bridgev2.UserLogin, key networkid.PortalKey, evt *event.Event) bool {
	if !reactsOnOwnMessages(s.ad) || login == nil || login.Client == nil || s.br == nil {
		return false
	}
	switch evt.Type {
	case event.EventReaction:
		content, ok := evt.Content.Parsed.(*event.ReactionEventContent)
		if !ok || content.RelatesTo.Type != event.RelAnnotation || content.RelatesTo.EventID == "" || !core.IsReactionEmoji(content.RelatesTo.Key) {
			return false
		}
		row, err := s.br.DB.Message.GetPartByMXID(ctx, content.RelatesTo.EventID)
		return err == nil && ownMessageRow(ctx, login, key, row)
	case event.EventRedaction:
		if evt.Redacts == "" {
			return false
		}
		r, err := s.br.DB.Reaction.GetByMXID(ctx, evt.Redacts)
		if err != nil || r == nil || r.Room != key || !login.Client.IsThisUser(ctx, r.SenderID) {
			return false
		}
		row, err := s.br.DB.Message.GetPartByID(ctx, login.ID, r.MessageID, r.MessagePartID)
		return err == nil && ownMessageRow(ctx, login, key, row)
	}
	return false
}
