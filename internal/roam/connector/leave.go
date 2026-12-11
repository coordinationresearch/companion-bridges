package connector

import (
	"context"
	"errors"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// ErrLeaveRefused wraps every leave Roam surely did not take: the Chat is
// no channel this account can leave, the call never went out, or Roam
// answered it with a refusal.
var ErrLeaveRefused = errors.New("roam: the leave was not taken")

// Channel reports the group of chatID when the Chat this account holds is
// a plain channel with its one group address, read from what Roam has sent
// this session alone. A meeting or magicast Chat, a group DM, and a Chat
// not yet sent are none: Roam's app offers Leave only for a channel.
func (c *RoamClient) Channel(chatID string) (groupID string, ok bool) {
	c.mu.Lock()
	chat, found := c.chats[chatID]
	c.mu.Unlock()
	return channelGroup(chat, found)
}

func channelGroup(chat roam.Chat, found bool) (string, bool) {
	if !found || chat.ChatType != roam.ChatTypeChannel || len(chat.SortedAddressIDs) != 1 || chat.SortedAddressIDs[0] == "" {
		return "", false
	}
	return chat.SortedAddressIDs[0], true
}

// LeaveChannel takes the account out of a channel through Roam's own Leave
// Channel call (crpc_grp_LeaveGroup), which leaves the channel and its
// other members as they are.
//
// An error that wraps ErrLeaveRefused says Roam surely did not take the
// leave: the Chat is no plain channel, no socket is open or the socket had
// closed before the call was written, or the call was held back as
// throttled. Any other error leaves the outcome unsure: a write that failed
// (the socket gives no word of how much of the frame went out), a socket
// that closed or a call that timed out after the write, any error answer,
// and an answer that doesn't say the account is out of the group. An error
// answer stays unsure because nothing in it tells Roam's refusal from the
// relay's report of a backend that may have taken the leave and then timed
// out: Roam's app shows each as "Error leaving channel".
func (c *RoamClient) LeaveChannel(ctx context.Context, chatID string) error {
	chat, err := c.chat(ctx, chatID)
	if err != nil {
		return errors.Join(ErrLeaveRefused, err)
	}
	group, ok := channelGroup(chat, true)
	if !ok {
		return errors.Join(ErrLeaveRefused, errorf("not a channel"))
	}
	resp, err := c.api().LeaveGroup(ctx, group)
	if err != nil {
		if leaveNotTaken(err) {
			return errors.Join(ErrLeaveRefused, err)
		}
		return err
	}
	switch left, known := resp.Left(group); {
	case !known:
		return errorf("the leave's answer does not say the account is out")
	case !left:
		return errorf("the leave's answer says the account is still in the channel")
	}
	return nil
}

// leaveNotTaken holds for an error after which Roam surely has not taken
// the call: a throttle that held the call back, or no socket to send it on.
func leaveNotTaken(err error) bool {
	var throttled *roam.ThrottledError
	return errors.As(err, &throttled) || errors.Is(err, roam.ErrNotConnected) || errors.Is(err, roam.ErrNotSent)
}
