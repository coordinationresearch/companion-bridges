package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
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

// Through the public API after a restart: chats.get says writable false for
// a Chat the store holds with no portal and true for one the Network sent,
// and a send to the first is refused before it reaches the Network.
func TestInstagramChatWithNoPortalReadsShutThroughTheAPI(t *testing.T) {
	ctx := context.Background()
	data := t.TempDir()
	f := newIGFake()
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	sess, st := openIG(t, ad, filepath.Join(data, "instagram", igMain), igMain)
	addChat(t, sess, igPerson)
	if err := st.EnsureChat(igPerson2, string(sess.login().ID), ""); err != nil {
		t.Fatal(err)
	}
	sess.Close()
	st.Close()

	svc, err := core.New(data, core.Build{}, protocol.NewWriter(&bytes.Buffer{}), nil, &Network{Adapter: ad})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	call := func(method string, params map[string]any) (map[string]any, string) {
		t.Helper()
		raw, _ := json.Marshal(params)
		res, err := svc.Handle(ctx, method, raw)
		if err != nil {
			return nil, protocol.CodeOf(err)
		}
		b, _ := json.Marshal(res)
		out := map[string]any{}
		json.Unmarshal(b, &out)
		return out, ""
	}
	writable := func(chat string) any {
		t.Helper()
		got, code := call("chats.get", map[string]any{"chat": "instagram##" + igMain + "##" + chat})
		if code != "" {
			t.Fatalf("chats.get %s: %s", chat, code)
		}
		return got["chat"].(map[string]any)["writable"]
	}
	if w := writable(igPerson); w != true {
		t.Errorf("a Chat the Network sent reads writable %v", w)
	}
	if w := writable(igPerson2); w != false {
		t.Errorf("a Chat with no portal reads writable %v", w)
	}
	if _, code := call("send", map[string]any{"chat": "instagram##" + igMain + "##" + igPerson2, "key": "k-noportal", "text": "fixture text"}); code == "" {
		t.Error("a send to a Chat with no portal was taken")
	}
	if got := f.written(); len(got) != 0 {
		t.Errorf("reached the Network: %v", got)
	}
}

// A typing notice from a Chat with no portal leaves a bare portal row, with
// no room and no message request flag. That row doesn't open writes (second
// review of agent#6815).
func TestInstagramBarePortalFromTypingStaysShut(t *testing.T) {
	ctx := context.Background()
	f := newIGFake()
	ad := igAdapter{Instagram: NewInstagram(), f: f}
	main, _ := openIG(t, ad, filepath.Join(t.TempDir(), igMain), igMain)
	defer main.Close()
	login := main.login()
	if err := main.st.EnsureChat(igPerson2, string(login.ID), ""); err != nil {
		t.Fatal(err)
	}
	key := networkid.PortalKey{ID: networkid.PortalID(igPerson2), Receiver: login.ID}
	main.br.QueueRemoteEvent(login, &simplevent.Typing{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventTyping, PortalKey: key, Timestamp: time.Now()},
		Timeout:   time.Second,
	})
	if p, _ := main.br.GetExistingPortalByKey(ctx, key); p == nil || p.MXID != "" {
		t.Fatalf("fixture: want a bare portal row, got %+v", p)
	}
	if main.CanWrite(igPerson2) {
		t.Error("CanWrite true after only a typing notice")
	}
	if _, err := main.Send(ctx, igPerson2, core.Outgoing{Text: "fixture text"}); !core.IsNotSent(err) {
		t.Errorf("send after only a typing notice: %v", err)
	}
	if got := f.written(); len(got) != 0 {
		t.Errorf("reached the Network: %v", got)
	}
}
