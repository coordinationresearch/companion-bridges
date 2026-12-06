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
// Chat. A reaction, or its removal, on a message the account sent itself
// passes in any Chat that isn't a message request, and in a Chat the Network
// sent fitsSentChat says what else does. LinkedIn and X are the two.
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

// fitsSentChat is what deliver lets into a Chat the Network sent, besides
// what the Chat's own rules allow. On LinkedIn and X that is a message, a
// reaction of one emoji on a message in that Chat, the removal of the
// account's own reaction there, and a read mark. An edit or a removal of a
// message is not (the Owner's decision of 2026-12-06 opened marking read,
// replies and reactions). Every other Network takes any event.
func (s *Session) fitsSentChat(ctx context.Context, login *bridgev2.UserLogin, key networkid.PortalKey, evt *event.Event) bool {
	if !reactsOnOwnMessages(s.ad) {
		return true
	}
	switch evt.Type {
	case event.EventMessage:
		content, ok := evt.Content.Parsed.(*event.MessageEventContent)
		return ok && content.NewContent == nil && content.RelatesTo.GetReplaceID() == ""
	case event.EventReaction:
		content, ok := evt.Content.Parsed.(*event.ReactionEventContent)
		if !ok || content.RelatesTo.Type != event.RelAnnotation || !core.IsReactionEmoji(content.RelatesTo.Key) {
			return false
		}
		row, err := s.br.DB.Message.GetPartByMXID(ctx, content.RelatesTo.EventID)
		return err == nil && row != nil && row.Room == key
	case event.EventRedaction:
		r, err := s.br.DB.Reaction.GetByMXID(ctx, evt.Redacts)
		return err == nil && r != nil && r.Room == key && login.Client != nil && login.Client.IsThisUser(ctx, r.SenderID)
	case event.EphemeralEventReceipt:
		return true
	}
	return false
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
