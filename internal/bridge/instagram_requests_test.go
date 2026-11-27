package bridge

import (
	"context"
	"path/filepath"
	"testing"

	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// An Instagram Chat bridgev2 holds as a message request is shut: no write
// reaches the Network (review of agent#6815).
func TestInstagramRequestIsShut(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	f := newIGFake()
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	main, _ := openIG(t, ad, filepath.Join(base, igMain), igMain)
	defer main.Close()
	addChat(t, main, igPerson)
	login := main.login()
	portal, err := main.br.GetExistingPortalByKey(ctx, networkid.PortalKey{ID: networkid.PortalID(igPerson), Receiver: login.ID})
	if err != nil || portal == nil {
		t.Fatalf("portal: %v %v", portal, err)
	}
	portal.MessageRequest = true
	if err := portal.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if main.CanWrite(igPerson) {
		t.Errorf("CanWrite true for a message request")
	}
	if _, err := main.Send(ctx, igPerson, core.Outgoing{Text: "fixture text"}); !core.IsNotSent(err) {
		t.Errorf("send into a request: %v", err)
	}
	if got := f.written(); len(got) != 0 {
		t.Errorf("reached the Network: %v", got)
	}
}

// A Chat the store holds but bridgev2 has no portal for, as a kept history
// joined into a new sign-in leaves it, is shut: nothing says whether it is a
// request, so no portal is made for it and no write reaches the Network.
func TestInstagramStoredChatWithNoPortalIsShut(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	f := newIGFake()
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	main, _ := openIG(t, ad, filepath.Join(base, igMain), igMain)
	defer main.Close()
	login := main.login()
	if err := main.st.EnsureChat(igPerson2, string(login.ID), ""); err != nil {
		t.Fatal(err)
	}
	if p, _ := main.br.GetExistingPortalByKey(ctx, networkid.PortalKey{ID: networkid.PortalID(igPerson2), Receiver: login.ID}); p != nil {
		t.Fatalf("fixture: a portal exists")
	}
	if main.CanWrite(igPerson2) {
		t.Error("CanWrite true with no portal")
	}
	if _, err := main.Send(ctx, igPerson2, core.Outgoing{Text: "fixture text"}); !core.IsNotSent(err) {
		t.Errorf("send with no portal: %v", err)
	}
	if p, _ := main.br.GetExistingPortalByKey(ctx, networkid.PortalKey{ID: networkid.PortalID(igPerson2), Receiver: login.ID}); p != nil {
		t.Error("the send made a portal")
	}
	if len(f.written()) != 0 {
		t.Errorf("a Chat bridgev2 holds no portal for reached the Network: %v", f.written())
	}
}
