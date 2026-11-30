package bridge

import (
	"context"
	"testing"

	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// A Chat whose stored key is not the one bridgev2 holds is shut: the store
// says the channel is the account's own (a receiver kept history filled in)
// while Slack sent it with none. bridgev2's lookup falls back from the one key
// to the other, so the check must name the exact key, and the write must go
// to that same portal and never make one under the stored key.
func TestSlackWritesNeedTheExactKey(t *testing.T) {
	ctx := context.Background()
	sess, conn, st := openSlack(t)
	if err := st.EnsureChat(slChannel, slAccount, ""); err != nil {
		t.Fatal(err)
	}
	if sess.CanWrite(slChannel) {
		t.Error("a Chat stored under a key Slack never sent is writable")
	}
	if _, err := sess.Send(ctx, slChannel, core.Outgoing{Text: "invented"}); !core.IsNotSent(err) {
		t.Errorf("send under the wrong key: want a sure refusal, got %v", err)
	}
	if got := conn.seen(); len(got) != 0 {
		t.Errorf("the Network saw %v", got)
	}
	if p, err := sess.br.DB.Portal.GetByKey(ctx, networkid.PortalKey{ID: slChannel, Receiver: slAccount}); err != nil || p != nil {
		t.Errorf("a portal was made under the stored key: %v %v", p, err)
	}
}
