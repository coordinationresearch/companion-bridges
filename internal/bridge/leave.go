package bridge

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// ChatLeaver is an Adapter whose Network lets the account leave some of its
// Chats through chats.leave. WhatsApp, Instagram, LinkedIn, Slack and X are
// five; Roam is none yet.
type ChatLeaver interface {
	// Leavable reports whether the account may leave portal, a Chat the
	// Network sent, by the Network's own rule. The Session has already
	// refused a message request, and a one-to-one Chat unless the Adapter is
	// a OneToOneLeaver.
	Leavable(portal *bridgev2.Portal) bool
	// Leave takes the account out of portal at the Network. It runs in the
	// portal's turn. A NotSent error says the Network surely did not take
	// it; any other error leaves the outcome unsure.
	Leave(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) error
}

func chatLeaver(ad Adapter) (ChatLeaver, bool) {
	l, ok := ad.(ChatLeaver)
	return l, ok
}

// OneToOneLeaver is a ChatLeaver whose Network lets the account leave a
// one-to-one Chat too: X, where the leave deletes the conversation for the
// account alone (the Owner's decision of 2026-12-10). Every other Network
// leaves groups and channels only.
type OneToOneLeaver interface {
	LeavesOneToOne() bool
}

func leavesOneToOne(ad Adapter) bool {
	l, ok := ad.(OneToOneLeaver)
	return ok && l.LeavesOneToOne()
}

// Leaves implements core.LeaveScope.
func (n *Network) Leaves() bool {
	_, ok := chatLeaver(n.Adapter)
	return ok
}

// CanLeave implements core.Leaver. The store must hold chat, not marked
// left, and bridgev2 must hold its portal with a room under the same key,
// which it makes when the Network sends the Chat: a portal that is no
// message request, no one-to-one Chat unless the Adapter leaves those
// (OneToOneLeaver), and that the Adapter's rule lets the account leave.
//
// It is its own gate, not deliver's (allows): a leave is no message, and on
// LinkedIn and X fitsSentChat lets only messages, reactions and read marks
// into a Chat the Network sent.
//
// It also asks what Leave does before it reaches the Network: that this
// sign-in is the one bridgev2 counts in the Chat (readLogin). A room the
// stand-in made a moment ago counts, as for writable (heldPortal), so the
// event that announces a new Chat says it can be left.
func (s *Session) CanLeave(chat string) bool {
	login := s.login()
	if login == nil || chat == "" {
		return false
	}
	ctx := context.Background()
	portal, ok := s.leavePortal(ctx, chat, true)
	if !ok {
		return false
	}
	if s.st.MayHaveLeft(chat) {
		return false
	}
	_, err := s.readLogin(ctx, login, portal)
	return err == nil
}

// leavePortal is CanLeave's check, and the portal it found. made lets a
// portal whose room the stand-in made a moment ago count before bridgev2
// records the room (heldPortal); Leave itself needs the room recorded.
func (s *Session) leavePortal(ctx context.Context, chat string, made bool) (*bridgev2.Portal, bool) {
	lv, ok := chatLeaver(s.ad)
	if !ok || s.st == nil {
		return nil, false
	}
	c, err := s.st.GetChat(chat)
	if err != nil || c == nil || (c.Kind != "group" && c.Kind != "dm") {
		return nil, false
	}
	key, _ := s.storedKey(chat)
	portal := s.exactPortal(ctx, key)
	if portal == nil && made && s.heldPortal(ctx, key) {
		portal = s.keyedPortal(ctx, key)
	}
	if portal == nil || portal.MessageRequest {
		return nil, false
	}
	if (c.Kind == "dm" || portal.RoomType == database.RoomTypeDM) && !leavesOneToOne(s.ad) {
		return nil, false
	}
	return portal, lv.Leavable(portal)
}

// Leave implements core.Leaver. It holds the Chat's leave gate for
// writing (chatLock), so every write waits for it (gated), and runs in the
// portal's turn of bridgev2's queue (inTurn), as Delete does, so the
// Network's own events about the Chat come before or after it, never
// between. The Chat's leave mark lives whole in that turn: made just before
// the Adapter takes the leave, through the sign-in bridgev2 counts in the
// Chat (readLogin), then confirmed with gone once, cleared after a sure
// refusal of a leave that made it, or timed to now when the answer was
// lost. The lock order is always the gate, then the turn.
//
// It never goes through bridgev2's own membership handling, which drops a
// leave the bridge's settings don't bridge, nor its chat delete, which
// deletes the portal and the room, and with the room the Chat's history.
// bridgev2's portal stays: the Network's own report of the leave updates it.
func (s *Session) Leave(ctx context.Context, chat string) error {
	lv, ok := chatLeaver(s.ad)
	if !ok {
		return core.NotSent(errors.New("this Network leaves no Chat"))
	}
	login, err := s.ready()
	if err != nil {
		return err
	}
	lock := s.chatLock(chat)
	lock.Lock()
	defer lock.Unlock()
	portal, ok := s.leavePortal(ctx, chat, false)
	if !ok {
		return core.NotSent(errors.New("the account may not leave this Chat"))
	}
	// Checked before the turn too: queueing the turn records the sign-in
	// in the portal, which is what this check reads.
	if _, err := s.readLogin(ctx, login, portal); err != nil {
		return core.NotSent(err)
	}
	return s.inTurn(login, portal, func(ctx context.Context, portal *bridgev2.Portal) error {
		if p, ok := s.leavePortal(ctx, chat, false); !ok || p.PortalKey != portal.PortalKey {
			return core.NotSent(errors.New("the account may not leave this Chat"))
		}
		if _, err := s.readLogin(ctx, login, portal); err != nil {
			return core.NotSent(err)
		}
		state, _, err := s.st.LeaveMark(chat)
		switch {
		case err != nil:
			return core.NotSent(fmt.Errorf("the leave mark can't be read: %w", err))
		case state == store.Left:
			return core.NotSent(errors.New("the account already left this Chat"))
		}
		// A Leaving mark is an earlier leave whose answer was lost; this one
		// tries again under it, and leaves it as it is on a refusal.
		made, err := s.st.MarkLeaving(chat, time.Now().UnixMilli())
		if err != nil {
			// Without the mark a delete the Network reports could take the
			// Chat's history, so nothing goes out.
			return core.NotSent(err)
		}
		err = lv.Leave(ctx, login, portal)
		switch {
		case err == nil:
			was, err := s.st.ConfirmLeave(chat, time.Now().UnixMilli())
			if err != nil {
				// The Network took the leave, so the answer is still done.
				// The Chat stays marked leaving and listed: the Network's
				// report of the leave, or another leave, stores it.
				s.mx.calls.hit("leave not stored")
			} else if was == store.Leaving {
				s.mx.sink.ChatGone(chat)
			}
		case core.IsNotSent(err):
			if made {
				s.st.ClearLeaving(chat)
			}
		default:
			// Only evidence newer than this try brings the Chat back.
			s.st.TouchLeaving(chat, time.Now().UnixMilli())
		}
		return err
	})
}

// leaveEvents numbers the events selfEvent makes.
var leaveEvents atomic.Uint64

// selfEvent is an event from the Owner in portal's room, for a connector
// call that reads one. The program sends it nowhere.
func selfEvent(portal *bridgev2.Portal, typ event.Type, content any) *event.Event {
	stateKey := ownerMXID.String()
	return &event.Event{
		Type: typ, ID: id.EventID(fmt.Sprintf("$leave%d-%d", time.Now().UnixNano(), leaveEvents.Add(1))),
		RoomID: portal.MXID, Sender: ownerMXID, StateKey: &stateKey,
		Timestamp: time.Now().UnixMilli(), Content: event.Content{Parsed: content},
	}
}

// leaveByMembership hands the connector the account's own leave, as
// bridgev2's membership handling would with BridgeMatrixLeave set: the
// Owner leaving the room, with the sign-in as the target. LinkedIn, Slack,
// a WhatsApp Channel and Instagram take a leave this way.
func leaveByMembership(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) error {
	api, ok := login.Client.(bridgev2.MembershipHandlingNetworkAPI)
	if !ok {
		return core.NotSent(errors.New("the connector takes no membership change"))
	}
	content := &event.MemberEventContent{Membership: event.MembershipLeave}
	_, err := api.HandleMatrixMembership(ctx, &bridgev2.MatrixMembershipChange{
		MatrixRoomMeta: bridgev2.MatrixRoomMeta[*event.MemberEventContent]{
			MatrixEventBase: bridgev2.MatrixEventBase[*event.MemberEventContent]{
				Event: selfEvent(portal, event.StateMember, content), Content: content, Portal: portal,
			},
			PrevContent: &event.MemberEventContent{Membership: event.MembershipJoin},
		},
		Target: login,
		Type:   bridgev2.Leave,
	})
	return networkError(err)
}

// leaveByDeleteChat hands the connector a delete of the Chat for the account
// alone, as bridgev2's chat delete would, without bridgev2 then deleting the
// portal and the room. X leaves a group this way.
func leaveByDeleteChat(ctx context.Context, login *bridgev2.UserLogin, portal *bridgev2.Portal) error {
	api, ok := login.Client.(bridgev2.DeleteChatHandlingNetworkAPI)
	if !ok {
		return core.NotSent(errors.New("the connector takes no chat delete"))
	}
	content := &event.BeeperChatDeleteEventContent{DeleteForEveryone: false}
	evt := selfEvent(portal, event.BeeperDeleteChat, content)
	evt.StateKey = nil
	return networkError(api.HandleMatrixDeleteChat(ctx, &bridgev2.MatrixDeleteChat{Event: evt, Content: content, Portal: portal}))
}
