package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// A group DM Slack sent passes the service's own write gate (guardChat),
// not only the Session's: a send there through the program's protocol is
// done and reaches the Network, and the Chat is listed writable. A group
// DM the store holds that Slack never sent this sign-in is refused before
// the Network sees it.
func TestSlackSendInASyncedGroupDMPassesTheService(t *testing.T) {
	ctx := context.Background()
	data := t.TempDir()
	sess, conn, st := openSlackIn(t, filepath.Join(data, "slack", slAccount), &recSink{})
	login := sess.login()
	group := database.RoomTypeGroupDM
	conn.chatType = &group
	portal, err := sess.br.GetPortalByKey(ctx, networkid.PortalKey{ID: slGroupDM, Receiver: login.ID})
	if err != nil {
		t.Fatal(err)
	}
	if err := portal.CreateMatrixRoom(ctx, login, nil); err != nil {
		t.Fatal(err)
	}
	const unsent = slTeam + "-G0NEVERSENT"
	if err := st.EnsureChat(unsent, slAccount, "group"); err != nil {
		t.Fatal(err)
	}
	sess.Close()
	st.Close()

	svc, err := core.New(data, core.Build{}, protocol.NewWriter(&bytes.Buffer{}), nil, &Network{Adapter: slFixture{conn: conn}})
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
	chat := "slack##" + slAccount + "##" + slGroupDM
	got, code := call("chats.get", map[string]any{"chat": chat})
	if code != "" || got["chat"].(map[string]any)["writable"] != true {
		t.Errorf("the group DM: %v %s", got, code)
	}
	before := len(conn.seen())
	if _, code := call("send", map[string]any{"chat": "slack##" + slAccount + "##" + unsent, "key": "k-unsent", "text": "invented"}); code != protocol.CodeNotOwnChat {
		t.Errorf("send in a group DM Slack never sent answered %q", code)
	}
	if got := conn.seen(); len(got) != before {
		t.Fatalf("the refused send reached the Network: %v", got[before:])
	}
	res, code := call("send", map[string]any{"chat": chat, "key": "k-group", "text": "invented"})
	if code != "" || res["status"] != core.StatusDone {
		t.Fatalf("send in the group DM: %v %s", res, code)
	}
	if got := conn.seen(); len(got) != before+1 || got[before] != "send" {
		t.Errorf("the Network saw %v", got[before:])
	}
}
