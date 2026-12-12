package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/bridge"
	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	roam "github.com/coordinationresearch/companion-bridges/internal/roam/connector"
	"github.com/coordinationresearch/companion-bridges/internal/roam/roamtest"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// The Roam fixture: the account, one friend, a DM, a group DM, a channel
// and a meeting Chat, all invented.
const (
	roSelf     = roamtest.SelfAddress
	roEmail    = roamtest.SelfEmail
	roFriend   = "00000000-0000-4000-8000-00000000a002"
	roThird    = "00000000-0000-4000-8000-00000000a003"
	roGroup    = "00000000-0000-4000-8000-00000000b001"
	roMeetGrp  = "00000000-0000-4000-8000-00000000b002"
	roDM       = "00000000-0000-4000-8000-00000000c001"
	roGroupDM  = "00000000-0000-4000-8000-00000000c002"
	roChannel  = "00000000-0000-4000-8000-00000000c003"
	roMeeting  = "00000000-0000-4000-8000-00000000c004"
	roAccount  = "roam:" + roEmail
	roFriendNm = "Invented Friend"
)

func roJWT() string {
	claims, _ := json.Marshal(map[string]any{"addressId": roSelf, "email": roEmail})
	return "eyJhbGciOiJIUzI1NiJ9." + base64.RawURLEncoding.EncodeToString(claims) + ".fixture-signature"
}

func roChatID(id string) string { return "roam##" + roEmail + "##" + id }

// roWorld is the fake's data and its answers.
type roWorld struct {
	fake *roamtest.Server
	now  int64

	mu      sync.Mutex
	history map[string][]map[string]any
	// threads holds each thread's replies, by its first message's time.
	threads map[int64][]map[string]any
	sentTS  int64
	// inbox and pages are the fake's answers to ListInboxEntries and
	// GetChatMessages, for a test to wrap.
	inbox roamtest.Handler
	pages roamtest.Handler
}

func (w *roWorld) msg(chat, id, from, text string, ts int64) map[string]any {
	return map[string]any{"chatId": chat, "messageId": id, "addressId": from, "timestamp": ts, "version": 1,
		"content": map[string]any{"contentType": "text", "text": text}}
}

func newRoWorld(t *testing.T) *roWorld {
	fake := roamtest.New(t)
	now := time.Now().UnixMicro()
	w := &roWorld{fake: fake, now: now, history: map[string][]map[string]any{}, threads: map[int64][]map[string]any{}, sentTS: now}
	hour := int64(time.Hour / time.Microsecond)
	w.history[roDM] = []map[string]any{
		w.msg(roDM, "m-1", roFriend, "invented one", now-5*hour),
		w.msg(roDM, "m-2", roSelf, "invented two", now-4*hour),
		w.msg(roDM, "m-3", roFriend, "invented three <!<@friend@@example.invalid|||Invented Friend>!>", now-3*hour),
	}
	addrs := []map[string]any{
		{"addressId": roSelf, "targetType": "email", "email": roEmail, "displayName": "Invented Owner"},
		{"addressId": roFriend, "targetType": "email", "email": "friend@example.invalid", "displayName": roFriendNm},
		{"addressId": roThird, "targetType": "email", "email": "third@example.invalid", "displayName": "Invented Third"},
		{"addressId": roGroup, "targetType": "group", "displayName": "invented-channel"},
		{"addressId": roMeetGrp, "targetType": "group", "displayName": "Invented Meeting"},
	}
	chats := map[string]map[string]any{
		roDM:      {"id": roDM, "chatType": "address", "sortedAddressIds": []string{roSelf, roFriend}, "clientAddressIds": []string{roSelf}},
		roGroupDM: {"id": roGroupDM, "chatType": "address", "sortedAddressIds": []string{roSelf, roFriend, roThird}, "clientAddressIds": []string{roSelf}},
		roChannel: {"id": roChannel, "chatType": "channel", "sortedAddressIds": []string{roGroup}, "clientAddressIds": []string{roSelf}},
		roMeeting: {"id": roMeeting, "chatType": "meetingChannel", "sortedAddressIds": []string{roMeetGrp}, "clientAddressIds": []string{roSelf}},
	}
	status := func(id string, last int64) map[string]any {
		return map[string]any{"chatId": id, "lastMessageTime": last, "clientReadThrough": last, "unreadCount": 0}
	}
	fake.Handle("crpc_auth_StartElectronLogin", func(json.RawMessage) (any, error) {
		return map[string]any{"loginUrl": "https://ro.am/r/#/login/desktop?ela=invented"}, nil
	})
	fake.Handle("crpc_add_GetChatSenderAddresses", func(json.RawMessage) (any, error) {
		return map[string]any{"senderAddresses": addrs[:1]}, nil
	})
	fake.Handle("crpc_add_GetAddresses", func(json.RawMessage) (any, error) {
		return map[string]any{"addresses": addrs}, nil
	})
	fake.Handle("crpc_push_CheckMailbox", func(json.RawMessage) (any, error) {
		return map[string]any{"mailboxId": "mailbox-1", "entries": []any{}, "addressIds": []string{roSelf}, "highestDelivered": 0}, nil
	})
	// The chats list comes in two pages, the others in one.
	w.inbox = func(raw json.RawMessage) (any, error) {
		var req struct {
			Requests []struct {
				ListMode        string `json:"listMode"`
				BeforeTimestamp int64  `json:"beforeTimestamp"`
			} `json:"requests"`
		}
		json.Unmarshal(raw, &req)
		r := req.Requests[0]
		out := map[string]any{"addresses": addrs, "threadSummaries": []any{}}
		next := []map[string]any{{"listMode": r.ListMode, "unread": false}}
		switch {
		case r.ListMode == "chats" && r.BeforeTimestamp == 0:
			out["chats"] = []any{chats[roDM]}
			out["statuses"] = []any{status(roDM, now-3*hour)}
			next[0]["nextBeforeTimestamp"] = now - 3*hour
		case r.ListMode == "chats":
			out["chats"] = []any{chats[roGroupDM]}
			out["statuses"] = []any{status(roGroupDM, now-6*hour)}
		case r.ListMode == "groups":
			out["chats"] = []any{chats[roChannel]}
			out["statuses"] = []any{status(roChannel, now-48*hour)}
		case r.ListMode == "meetings":
			out["chats"] = []any{chats[roMeeting]}
			out["statuses"] = []any{status(roMeeting, now-48*hour)}
		default:
			out["chats"] = []any{}
		}
		out["nextBeforeTimestamps"] = next
		return out, nil
	}
	fake.Handle("crpc_chat_ListInboxEntries", w.inbox)
	fake.Handle("crpc_chat_GetChatsById", func(raw json.RawMessage) (any, error) {
		var req struct {
			ChatIDs []string `json:"chatIds"`
		}
		json.Unmarshal(raw, &req)
		var out []any
		for _, id := range req.ChatIDs {
			if c, ok := chats[id]; ok {
				out = append(out, c)
			}
		}
		return map[string]any{"chats": out, "addresses": addrs}, nil
	})
	// History: the newest two of the DM, then the first before them.
	w.pages = func(raw json.RawMessage) (any, error) {
		var req struct {
			ChatID          string `json:"chatId"`
			ThreadTimestamp int64  `json:"threadTimestamp"`
			Timestamp       int64  `json:"timestamp"`
			Direction       string `json:"direction"`
		}
		json.Unmarshal(raw, &req)
		w.mu.Lock()
		all := append([]map[string]any(nil), w.history[req.ChatID]...)
		if req.ThreadTimestamp != 0 {
			all = append([]map[string]any(nil), w.threads[req.ThreadTimestamp]...)
		}
		var summaries []any
		for ts, replies := range w.threads {
			summaries = append(summaries, map[string]any{"chatId": req.ChatID, "threadTimestamp": ts, "messageCount": len(replies)})
		}
		w.mu.Unlock()
		var page []map[string]any
		start := any("first")
		switch {
		case req.Direction == "onOrAfter":
			for _, m := range all {
				if m["timestamp"].(int64) >= req.Timestamp {
					page = append(page, m)
				}
			}
			start = req.Timestamp
		case req.Timestamp == 0 && len(all) > 2:
			page = all[len(all)-2:]
			start = page[0]["timestamp"]
		default:
			for _, m := range all {
				if req.Timestamp == 0 || m["timestamp"].(int64) < req.Timestamp {
					page = append(page, m)
				}
			}
		}
		if page == nil {
			page = []map[string]any{}
		}
		return map[string]any{"chatId": req.ChatID, "threadTimestamp": req.ThreadTimestamp, "messages": page, "reactions": []any{},
			"threadSummaries": summaries, "timestampRange": map[string]any{"start": start, "end": "last"}}, nil
	}
	fake.Handle("crpc_msg_GetChatMessages", w.pages)
	// A send is echoed back with the time Roam gives it.
	fake.Handle("crpc_msg_SendMessage", func(raw json.RawMessage) (any, error) {
		var req struct {
			Message map[string]any `json:"message"`
		}
		json.Unmarshal(raw, &req)
		w.mu.Lock()
		w.sentTS += 10
		req.Message["timestamp"] = w.sentTS
		w.mu.Unlock()
		req.Message["sendStatus"] = "sent"
		go fake.Notify(0, map[string]any{"kind": "srv_not_ChatMessage", "message": req.Message, "senderAddress": addrs[0], "listModes": []string{"chats"}})
		return map[string]any{}, nil
	})
	fake.Handle("crpc_asset_CreateAsset", func(json.RawMessage) (any, error) {
		return map[string]any{"assetId": "asset-1", "uploadToken": "upload-token-1"}, nil
	})
	fake.Handle("crpc_item_CreateItem", func(raw json.RawMessage) (any, error) {
		var req struct {
			Item map[string]any `json:"item"`
		}
		json.Unmarshal(raw, &req)
		req.Item["status"] = "Uploading"
		return map[string]any{"item": req.Item}, nil
	})
	return w
}

type roRun struct {
	*signinRun
	world *roWorld
	logw  *lockedWriter
	// debug is the libraries' full log, which may hold IDs.
	debug *lockedWriter
	cfg   roam.Config
}

// call is signinRun.call without its copy to the wire, which events
// written in the background share.
func (r *roRun) call(method string, params any) (map[string]any, string) {
	r.t.Helper()
	raw, _ := json.Marshal(params)
	result, err := r.svc.Handle(context.Background(), method, raw)
	if err != nil {
		return nil, protocol.CodeOf(err)
	}
	out := map[string]any{}
	b, _ := json.Marshal(result)
	if err := json.Unmarshal(b, &out); err != nil {
		r.t.Fatalf("%s result is not an object: %s", method, b)
	}
	return out, ""
}

func (r *roRun) ok(method string, params any) map[string]any {
	r.t.Helper()
	out, code := r.call(method, params)
	if code != "" {
		r.t.Fatalf("%s failed with %s", method, code)
	}
	return out
}

// logText is what the program has written to its stderr so far.
func (r *roRun) logText() string {
	r.logw.mu.Lock()
	defer r.logw.mu.Unlock()
	return r.logs.String()
}

func (r *roRun) debugText() string {
	r.debug.mu.Lock()
	defer r.debug.mu.Unlock()
	return r.debug.w.(*bytes.Buffer).String()
}

func newRoRun(t *testing.T) *roRun { return newRoRunWith(t, nil) }

// newRoRunWith starts the program with the fake's config, which tune may
// change first.
func newRoRunWith(t *testing.T, tune func(*roam.Config)) *roRun {
	t.Helper()
	w := newRoWorld(t)
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	r := &roRun{signinRun: &signinRun{t: t, dir: dir, wire: &bytes.Buffer{}, logs: &bytes.Buffer{}}, world: w}
	r.logw = &lockedWriter{w: r.logs}
	r.debug = &lockedWriter{w: &bytes.Buffer{}}
	r.cfg = roam.Config{
		SocketURL: w.fake.SocketURL(), WebURL: w.fake.WebURL(), UploadURL: w.fake.UploadURL(), HTTPClient: w.fake.Client(),
		HistoryGap: time.Millisecond, PingInterval: time.Second, SubmitWait: 3 * time.Second,
	}
	if tune != nil {
		tune(&r.cfg)
	}
	r.start()
	t.Cleanup(func() { closeService(r.svc) })
	return r
}

func (r *roRun) start() {
	r.t.Helper()
	network := &bridge.Network{Adapter: bridge.Roam{Config: r.cfg}, CallLog: r.logw, DebugLog: r.debug}
	svc, err := core.New(r.dir, core.Build{Version: "test"}, protocol.NewWriter(&lockedWriter{w: r.wire}), r.logw, network)
	if err != nil {
		r.t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		r.t.Fatal(err)
	}
	r.svc = svc
}

// restart closes the program and starts it again on the same folder, as
// a quit and a relaunch do.
func (r *roRun) restart() {
	r.t.Helper()
	closeService(r.svc)
	r.start()
}

// signIn runs the roam flow: the cookies step, the tokens pushed to the
// sign-in's own socket, and the submit that finishes on them.
func (r *roRun) signIn() map[string]any {
	r.t.Helper()
	started := r.ok("login.start", map[string]any{"network": "roam", "flow": "roam"})
	step := started["step"].(map[string]any)
	cookies, _ := step["cookies"].(map[string]any)
	if step["type"] != core.StepCookies || cookies == nil {
		r.t.Fatalf("first step %v", step)
	}
	if cookies["url"] != "https://ro.am/r/#/login/desktop?ela=invented" || cookies["wait_for_url_pattern"] != roam.SuccessURLPattern {
		r.t.Errorf("cookies step %v", cookies)
	}
	if f, ok := cookies["fields"].([]any); !ok || len(f) != 0 {
		r.t.Errorf("the step's fields %v, want an empty list", cookies["fields"])
	}
	r.world.fake.WaitKind("crpc_auth_StartElectronLogin", 1, 2*time.Second)
	if up := r.world.fake.Upgrades(); len(up) != 1 || up[0].Header.Get("Roam-Address-Email-Tokens") != "" {
		r.t.Fatalf("the sign-in's socket: %v", up)
	}
	r.world.fake.Push(map[string]any{"kind": "srv_auth_AddTokens", "addressEmailTokens": map[string]string{roEmail: roJWT()}})
	done := r.ok("login.submit", map[string]any{"login": started["login"], "fields": map[string]string{}})
	return done["step"].(map[string]any)
}

func (r *roRun) waitFor(what string, cond func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (r *roRun) chats() map[string]map[string]any {
	out := map[string]map[string]any{}
	res, code := r.call("chats.list", map[string]any{"account": roAccount, "limit": 50})
	if code != "" {
		return out
	}
	list, _ := res["chats"].([]any)
	for _, c := range list {
		m := c.(map[string]any)
		out[m["id"].(string)] = m
	}
	return out
}

func (r *roRun) messages(chat string) []map[string]any {
	res, code := r.call("messages.page", map[string]any{"chat": roChatID(chat), "limit": 50})
	if code != "" {
		return nil
	}
	var out []map[string]any
	list, _ := res["messages"].([]any)
	for _, m := range list {
		out = append(out, m.(map[string]any))
	}
	return out
}

func (r *roRun) message(chat, id string) map[string]any {
	for _, m := range r.messages(chat) {
		if m["id"] == id {
			return m
		}
	}
	return nil
}

// accountDB opens one of the program's SQLite files for the account,
// messages.db or bridge.db, beside the program.
func (r *roRun) accountDB(name string) *sql.DB {
	r.t.Helper()
	var path string
	filepath.WalkDir(r.dir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && d.Name() == name {
			path = p
		}
		return nil
	})
	if path == "" {
		r.t.Fatalf("no %s under the data folder", name)
	}
	db, err := store.OpenDB(path)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { db.Close() })
	return db
}

// poison makes the store refuse to save a message with this text, as a
// full disk would, until the func it gives runs.
func (r *roRun) poison(text string) func() {
	r.t.Helper()
	db := r.accountDB("messages.db")
	q := strings.ReplaceAll(text, "'", "''")
	if _, err := db.Exec(`CREATE TRIGGER poison_insert BEFORE INSERT ON messages WHEN NEW.text = '` + q + `' BEGIN SELECT RAISE(ABORT, 'injected'); END;
		CREATE TRIGGER poison_update BEFORE UPDATE ON messages WHEN NEW.text = '` + q + `' BEGIN SELECT RAISE(ABORT, 'injected'); END;`); err != nil {
		r.t.Fatal(err)
	}
	return func() {
		if _, err := db.Exec(`DROP TRIGGER poison_insert; DROP TRIGGER poison_update`); err != nil {
			r.t.Fatal(err)
		}
	}
}

func body(t *testing.T, raw json.RawMessage) map[string]any {
	t.Helper()
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// Sign-in finishes on the tokens Roam pushes to the sign-in's socket, and
// the account is named by its email. The account's own socket then carries
// the token in its header, reads its sender addresses and its mailbox, and
// lists every Chat across the chats, groups and meetings lists, paging the
// chats list. Channels and meeting Chats are marked channels; DMs and
// group DMs are not. A DM's history comes in page by page, oldest last.
func TestRoamSignInListsChatsAndHistory(t *testing.T) {
	r := newRoRun(t)
	done := r.signIn()
	if done["type"] != core.StepComplete || done["account"] != roAccount {
		t.Fatalf("after the tokens: %v", done)
	}
	fake := r.world.fake
	r.waitFor("the account's socket", func() bool { return len(fake.Upgrades()) >= 2 })
	if got := fake.Upgrades()[1].Header.Get("Roam-Address-Email-Tokens"); got != roJWT() {
		t.Errorf("the account's socket sent token %q", got)
	}
	fake.WaitKind("crpc_add_GetChatSenderAddresses", 1, 5*time.Second)
	mb := body(t, fake.WaitKind("crpc_push_CheckMailbox", 1, 5*time.Second))
	if mb["resetMailbox"] != true {
		t.Errorf("the first mailbox read %v, want a reset", mb)
	}
	r.waitFor("four Chats", func() bool { return len(r.chats()) == 4 })
	chats := r.chats()
	for id, want := range map[string]bool{roDM: false, roGroupDM: false, roChannel: true, roMeeting: true} {
		c := chats[roChatID(id)]
		if c == nil {
			t.Fatalf("Chat %s missing from %v", id, chats)
		}
		got, _ := c["channel"].(bool)
		if got != want {
			t.Errorf("Chat %s channel = %v, want %v (%v)", id, got, want, c)
		}
	}
	if chats[roChatID(roChannel)]["name"] != "invented-channel" {
		t.Errorf("the channel's row %v", chats[roChatID(roChannel)])
	}
	if chats[roChatID(roDM)]["kind"] == chats[roChatID(roGroupDM)]["kind"] {
		t.Errorf("a DM and a group DM share kind %v", chats[roChatID(roDM)]["kind"])
	}
	var modes []string
	paged := false
	for _, raw := range fake.Of("crpc_chat_ListInboxEntries") {
		req := body(t, raw)["requests"].([]any)[0].(map[string]any)
		modes = append(modes, req["listMode"].(string))
		if req["listMode"] == "chats" && req["beforeTimestamp"] != nil {
			paged = true
		}
	}
	if !paged || !strings.Contains(strings.Join(modes, ","), "groups") || !strings.Contains(strings.Join(modes, ","), "meetings") {
		t.Errorf("inbox lists read: %v (paged %v)", modes, paged)
	}
	r.waitFor("the DM's newest page", func() bool { return len(r.messages(roDM)) == 2 })
	older := r.ok("messages.page", map[string]any{"chat": roChatID(roDM), "limit": 50, "older": true})
	if older["fetched_older"] != true || older["start"] != true {
		t.Errorf("the older page %v", older)
	}
	msgs := r.messages(roDM)
	byID := map[string]map[string]any{}
	for _, m := range msgs {
		byID[m["id"].(string)] = m
	}
	if m := byID["m-3"]; m == nil || m["text"] != "invented three @Invented Friend" || m["from_me"] == true {
		t.Errorf("m-3 %v", m)
	}
	if m := byID["m-2"]; m == nil || m["from_me"] != true {
		t.Errorf("m-2 %v", m)
	}
	var before []float64
	for _, raw := range fake.Of("crpc_msg_GetChatMessages") {
		b := body(t, raw)
		if b["chatId"] == roDM && b["direction"] == "before" {
			ts, _ := b["timestamp"].(float64)
			before = append(before, ts)
		}
	}
	if len(before) < 2 || before[0] != 0 || before[1] == 0 {
		t.Errorf("the DM's history pages asked before %v", before)
	}
}

// Live pushes: a new message that mentions the account, its edit (a
// higher version), and a removal (content "deleted"), in mailbox order.
func TestRoamLivePushes(t *testing.T) {
	r := newRoRun(t)
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake := r.world.fake
	ts := time.Now().UnixMicro()
	m4 := r.world.msg(roDM, "m-4", roFriend, "invented live", ts)
	m4["mentionedAddressIds"] = []string{roSelf}
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage", "message": m4, "senderAddress": friend, "listModes": []string{"chats"}})
	r.waitFor("the live message", func() bool { m := r.message(roDM, "m-4"); return m != nil && m["text"] == "invented live" })
	if m := r.message(roDM, "m-4"); m["mentions_me"] != true {
		t.Errorf("a message mentioning the account: %v", m)
	}
	edited := r.world.msg(roDM, "m-4", roFriend, "invented edited", ts)
	edited["version"] = 2
	fake.Notify(2, map[string]any{"kind": "srv_not_ChatMessage", "message": edited, "senderAddress": friend, "listModes": []string{"chats"}})
	r.waitFor("the edit", func() bool { m := r.message(roDM, "m-4"); return m != nil && m["text"] == "invented edited" })
	// A push the mailbox already gave is dropped.
	fake.Notify(2, map[string]any{"kind": "srv_not_ChatMessage", "message": r.world.msg(roDM, "m-9", roFriend, "invented repeat", ts+5), "senderAddress": friend})
	removed := r.world.msg(roDM, "m-4", roFriend, "", ts)
	removed["content"] = map[string]any{"contentType": "deleted"}
	removed["version"] = 3
	fake.Notify(3, map[string]any{"kind": "srv_not_ChatMessage", "message": removed, "senderAddress": friend})
	r.waitFor("the removal", func() bool { m := r.message(roDM, "m-4"); return m == nil || m["gone"] == true })
	if r.message(roDM, "m-9") != nil {
		t.Errorf("a repeated sequence was delivered")
	}
}

// Writes go out in Roam's own shapes: a send, a thread reply, a reaction
// and its removal, a read mark with the Chat's own addresses, and a file
// through an asset, an item and tus.
func TestRoamWrites(t *testing.T) {
	r := newRoRun(t)
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake := r.world.fake
	m3ts := r.world.history[roDM][2]["timestamp"].(int64)

	res := r.ok("send", map[string]any{"chat": roChatID(roDM), "key": "k-1", "text": "invented send"})
	if res["status"] != core.StatusDone {
		t.Fatalf("send %v", res)
	}
	sent := body(t, fake.Of("crpc_msg_SendMessage")[0])["message"].(map[string]any)
	if sent["chatId"] != roDM || sent["addressId"] != roSelf || sent["version"] != float64(1) || sent["threadTimestamp"] != nil ||
		sent["content"].(map[string]any)["text"] != "invented send" || sent["content"].(map[string]any)["contentType"] != "text" {
		t.Errorf("send body %v", sent)
	}
	if id, _ := sent["messageId"].(string); len(id) != 36 || id[14] != '7' {
		t.Errorf("message ID %q is not a UUIDv7", id)
	}

	r.ok("send", map[string]any{"chat": roChatID(roDM), "key": "k-2", "text": "invented reply", "reply_to": "m-3"})
	reply := body(t, fake.Of("crpc_msg_SendMessage")[1])["message"].(map[string]any)
	if reply["threadTimestamp"] != float64(m3ts) {
		t.Errorf("reply threadTimestamp %v, want %d", reply["threadTimestamp"], m3ts)
	}

	r.ok("react", map[string]any{"chat": roChatID(roDM), "key": "k-3", "message": "m-3", "emoji": "👍"})
	add := body(t, fake.WaitKind("crpc_react_AddReaction", 1, 2*time.Second))
	if add["chatId"] != roDM || add["messageTimestamp"] != float64(m3ts) || add["emojiText"] != "👍" {
		t.Errorf("reaction %v", add)
	}
	r.ok("unreact", map[string]any{"chat": roChatID(roDM), "key": "k-4", "message": "m-3", "emoji": "👍"})
	rm := body(t, fake.WaitKind("crpc_react_RemoveReaction", 1, 2*time.Second))
	if rm["messageTimestamp"] != float64(m3ts) || rm["emojiText"] != "👍" {
		t.Errorf("reaction removal %v", rm)
	}

	r.ok("markRead", map[string]any{"chat": roChatID(roDM), "key": "k-5", "up_to": "m-3"})
	mark := body(t, fake.WaitKind("cli_chat_UpdateReadThrough", 1, 2*time.Second))
	if mark["chatId"] != roDM || mark["clientReadThrough"] != float64(m3ts) {
		t.Errorf("read mark %v", mark)
	}
	if ids, _ := mark["addressIds"].([]any); len(ids) != 1 || ids[0] != roSelf {
		t.Errorf("read mark addresses %v", mark["addressIds"])
	}

	file := filepath.Join(t.TempDir(), "invented.txt")
	os.WriteFile(file, []byte("invented file"), 0o600)
	res = r.ok("send", map[string]any{"chat": roChatID(roDM), "key": "k-6", "file": map[string]any{"path": file, "name": "invented.txt", "mime": "text/plain"}})
	if res["status"] != core.StatusDone {
		t.Fatalf("file send %v", res)
	}
	asset := body(t, fake.Of("crpc_asset_CreateAsset")[0])
	if asset["name"] != "invented.txt" || asset["ownerAddressId"] != roSelf {
		t.Errorf("asset %v", asset)
	}
	item := body(t, fake.Of("crpc_item_CreateItem")[0])
	it := item["item"].(map[string]any)
	if it["itemType"] != "asset" || it["data"].(map[string]any)["assetId"] != "asset-1" || item["addressId"] != roSelf {
		t.Errorf("item %v", item)
	}
	if got := fake.Uploaded()["upload-1"]; string(got) != "invented file" {
		t.Errorf("uploaded %q", got)
	}
	fileMsg := body(t, fake.Of("crpc_msg_SendMessage")[2])["message"].(map[string]any)
	items, _ := fileMsg["content"].(map[string]any)["items"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["itemId"] != it["id"] {
		t.Errorf("file message %v", fileMsg)
	}
	// Roam refuses an asset item named "asset" in a message, and a text
	// content with no text field (live, 2026-12-07).
	if items[0].(map[string]any)["itemType"] != "blob" {
		t.Errorf("file message item type %v, want blob", items[0])
	}
	if text, ok := fileMsg["content"].(map[string]any)["text"]; !ok || text != "" {
		t.Errorf("file message text %v (present %v), want an empty string", text, ok)
	}
}

// Close code 4002 stops the account with no reconnect, and says Roam
// changed its protocol; 4003 is a temporary ban.
func TestRoamCloseCodes(t *testing.T) {
	for _, tc := range []struct {
		code  int
		state string
	}{
		{4002, core.StateCodeStoppedByNetwork},
		{4003, core.StateCodeTemporarilyBanned},
	} {
		t.Run(tc.state, func(t *testing.T) {
			r := newRoRun(t)
			r.signIn()
			fake := r.world.fake
			r.waitFor("the account's socket", func() bool { return fake.Open() == 1 && len(fake.Upgrades()) == 2 })
			fake.WaitKind("crpc_push_CheckMailbox", 1, 5*time.Second)
			fake.CloseAll(tc.code)
			var acct map[string]any
			r.waitFor("the account's state", func() bool {
				res := r.ok("accounts", map[string]any{})
				for _, a := range res["accounts"].([]any) {
					acct = a.(map[string]any)
				}
				return acct != nil && acct["state"] == core.StateError && acct["code"] == tc.state
			})
			time.Sleep(200 * time.Millisecond)
			if n := len(fake.Upgrades()); n != 2 {
				t.Errorf("%d sockets after a fatal close, want 2", n)
			}
		})
	}
}

// The program's stderr carries no token, email, message text or name.
// The libraries' full log, written only with --debug-log, holds IDs, the
// account's email among them as its login ID, but never the token, an
// upload token or a message's text.
func TestRoamLogsKeepSecretsOut(t *testing.T) {
	r := newRoRun(t)
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	r.ok("send", map[string]any{"chat": roChatID(roDM), "key": "k-1", "text": "invented secret send"})
	file := filepath.Join(t.TempDir(), "invented.txt")
	os.WriteFile(file, []byte("invented file"), 0o600)
	r.ok("send", map[string]any{"chat": roChatID(roDM), "key": "k-2", "file": map[string]any{"path": file, "name": "invented.txt", "mime": "text/plain"}})
	time.Sleep(100 * time.Millisecond)
	stderr, debug := r.logText(), r.debugText()
	if debug == "" {
		t.Fatal("no debug log to check")
	}
	secrets := []string{roJWT(), "fixture-signature", "upload-token-1", "invented three", "invented secret send", "client-data-jwt", "session-jwt"}
	for _, secret := range secrets {
		if strings.Contains(stderr, secret) || strings.Contains(debug, secret) {
			t.Errorf("a log carries %q", secret)
		}
	}
	for _, secret := range []string{roEmail, "friend@example.invalid", roFriendNm, "Invented Owner"} {
		if strings.Contains(stderr, secret) {
			t.Errorf("stderr carries %q", secret)
		}
	}
}

// Reactions reach the program only through a Chat's live stream. The
// program opens one for each Chat with a message in the last day, here the
// DM and the group DM, and a reaction update there lands on its message.
func TestRoamStreamReactions(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	m3ts := r.world.history[roDM][2]["timestamp"].(int64)
	send := make(chan func(any), 4)
	fake.HandleStream("crpc_msg_GetChatMessagesAndSubscribe", func(id string, req json.RawMessage, s func(any)) {
		var b struct {
			ChatID string `json:"chatId"`
		}
		json.Unmarshal(req, &b)
		if b.ChatID == roDM {
			send <- s
		}
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	var stream func(any)
	select {
	case stream = <-send:
	case <-time.After(5 * time.Second):
		t.Fatal("no stream opened for the DM")
	}
	stream(map[string]any{"kind": "cresp_msg_GetChatMessagesAndSubscribe", "update": map[string]any{
		"kind": "ReactionUpdate",
		"reactions": []any{map[string]any{"chatId": roDM, "messageTimestamp": m3ts, "reactions": []any{
			map[string]any{"reactionData": map[string]any{"type": "emoji", "code": "heart", "emojiText": "❤️"},
				"reactors": []any{map[string]any{"addressId": roFriend}}},
		}}},
	}})
	r.waitFor("the reaction", func() bool {
		m := r.message(roDM, "m-3")
		rs, _ := m["reactions"].([]any)
		return len(rs) == 1 && rs[0].(map[string]any)["emoji"] == "❤️"
	})
	for _, raw := range fake.Of("crpc_msg_GetChatMessagesAndSubscribe") {
		if id := body(t, raw)["chatId"]; id == roChannel || id == roMeeting {
			t.Errorf("a stream opened for %v, whose last message is two days old", id)
		}
	}
}

// A sign-out while a call is out, here the Chat list, leaves no call on a
// client that is gone. Run with -race, which catches the client being read
// as the sign-out clears it.
func TestRoamLogoutDuringACall(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	fake.Handle("crpc_chat_ListInboxEntries", func(json.RawMessage) (any, error) {
		once.Do(func() { close(held) })
		<-release
		return map[string]any{"chats": []any{}}, nil
	})
	r.signIn()
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the Chat list was never asked for")
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		close(release)
	}()
	r.ok("logout", map[string]any{"account": roAccount})
	for _, a := range r.ok("accounts", map[string]any{})["accounts"].([]any) {
		if st := a.(map[string]any)["state"]; st != core.StateSignedOut {
			t.Fatalf("after logout the account is %v", st)
		}
	}
}

// A mailbox read on a reconnect follows Roam's continuation until nothing
// remains, from the sequence after the last one it holds. A push Roam does
// not wrap in srv_not_PushMessage, such as a calendar change, is passed
// over.
func TestRoamMailboxBacklog(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	now := time.Now().UnixMicro()
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	entry := func(seq int64, id string, ts int64) map[string]any {
		return map[string]any{"pushId": fmt.Sprintf("push-%d", seq), "sequence": seq, "payload": map[string]any{
			"kind": "srv_not_ChatMessage", "message": r.world.msg(roDM, id, roFriend, "invented backlog", ts), "senderAddress": friend}}
	}
	fake.Handle("crpc_push_CheckMailbox", func(raw json.RawMessage) (any, error) {
		var req struct {
			AfterSequence *int64 `json:"afterSequence"`
		}
		json.Unmarshal(raw, &req)
		out := map[string]any{"mailboxId": "mailbox-1", "addressIds": []string{roSelf}, "highestDelivered": 0,
			"entries": []any{}, "remainingEntries": "none"}
		switch {
		case req.AfterSequence == nil:
		case *req.AfterSequence == 0:
			out["entries"] = []any{entry(1, "m-b1", now-2000)}
			out["remainingEntries"] = "low"
		case *req.AfterSequence == 1:
			out["entries"] = []any{entry(2, "m-b2", now-1000)}
		}
		return out, nil
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake.Push(map[string]any{"kind": "srv_cal_CalendarEventsChanged"})
	fake.CloseAll(1001)
	r.waitFor("the backlog's second page", func() bool { return r.message(roDM, "m-b2") != nil })
	if r.message(roDM, "m-b1") == nil {
		t.Errorf("the backlog's first page is missing")
	}
}

// A confidential Chat, whose messages Roam does not keep, stays out when
// a live message arrives in it, as it does from the Chat list.
func TestRoamConfidentialLiveMessage(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	const secret = "00000000-0000-4000-8000-00000000c0f1"
	fake.Handle("crpc_chat_GetChatsById", func(json.RawMessage) (any, error) {
		return map[string]any{"chats": []any{map[string]any{"id": secret, "chatType": "confidential",
			"sortedAddressIds": []string{roSelf, roFriend}, "clientAddressIds": []string{roSelf}}}}, nil
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	now := time.Now().UnixMicro()
	fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage", "message": r.world.msg(secret, "m-s1", roFriend, "invented confidential", now), "senderAddress": friend})
	fake.Notify(2, map[string]any{"kind": "srv_not_ChatMessage", "message": r.world.msg(roDM, "m-after", roFriend, "invented after", now+1), "senderAddress": friend})
	r.waitFor("the DM's message after it", func() bool { return r.message(roDM, "m-after") != nil })
	time.Sleep(100 * time.Millisecond)
	if c := r.chats()[roChatID(secret)]; c != nil {
		t.Errorf("the confidential Chat was made: %v", c)
	}
	if msgs := r.messages(secret); len(msgs) != 0 {
		t.Errorf("the confidential Chat holds %d messages", len(msgs))
	}
}

// The mailbox's place is saved only once the push before it was handled.
// A quit while one is being handled leaves the place before it, so the
// next start reads that push again.
func TestRoamMailboxPlaceFollowsHandling(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	const other = "00000000-0000-4000-8000-00000000c0a1"
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	asked := make(chan struct{}, 1)
	fake.Handle("crpc_chat_GetChatsById", func(raw json.RawMessage) (any, error) {
		if strings.Contains(string(raw), other) {
			asked <- struct{}{}
			<-hold
		}
		return map[string]any{"chats": []any{}}, nil
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage", "message": r.world.msg(other, "m-o1", roFriend, "invented held", time.Now().UnixMicro()), "senderAddress": friend})
	select {
	case <-asked:
	case <-time.After(5 * time.Second):
		t.Fatal("the push was never handled")
	}
	time.Sleep(100 * time.Millisecond)
	n := len(fake.Of("crpc_push_CheckMailbox"))
	r.restart()
	var req struct {
		AfterSequence *int64 `json:"afterSequence"`
	}
	json.Unmarshal(fake.WaitKind("crpc_push_CheckMailbox", n+1, 10*time.Second), &req)
	if req.AfterSequence == nil {
		t.Fatal("the next start read the mailbox from no place")
	}
	if *req.AfterSequence != 0 {
		t.Errorf("the next start read the mailbox after %d, want after 0", *req.AfterSequence)
	}
}

// A new mailbox's first read can hold pushes at or below the sequence it
// says was delivered. Its place is saved past them only once they were
// handled: a quit while the first is being handled leaves the place before
// it.
func TestRoamFreshMailboxPlaceFollowsHandling(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	const other = "00000000-0000-4000-8000-00000000c0a1"
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	asked := make(chan struct{}, 1)
	fake.Handle("crpc_chat_GetChatsById", func(raw json.RawMessage) (any, error) {
		if strings.Contains(string(raw), other) {
			asked <- struct{}{}
			<-hold
		}
		return map[string]any{"chats": []any{}}, nil
	})
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	now := time.Now().UnixMicro()
	fake.Handle("crpc_push_CheckMailbox", func(raw json.RawMessage) (any, error) {
		out := map[string]any{"mailboxId": "mailbox-1", "addressIds": []string{roSelf}, "highestDelivered": 2,
			"entries": []any{}, "remainingEntries": "none"}
		if strings.Contains(string(raw), `"resetMailbox":true`) {
			out["entries"] = []any{
				map[string]any{"pushId": "push-1", "sequence": 1, "payload": map[string]any{
					"kind": "srv_not_ChatMessage", "message": r.world.msg(other, "m-o1", roFriend, "invented held", now), "senderAddress": friend}},
				map[string]any{"pushId": "push-2", "sequence": 2, "payload": map[string]any{
					"kind": "srv_not_ChatMessage", "message": r.world.msg(roDM, "m-o2", roFriend, "invented after", now+1), "senderAddress": friend}},
			}
		}
		return out, nil
	})
	r.signIn()
	select {
	case <-asked:
	case <-time.After(5 * time.Second):
		t.Fatal("the mailbox's first push was never handled")
	}
	time.Sleep(100 * time.Millisecond)
	n := len(fake.Of("crpc_push_CheckMailbox"))
	r.restart()
	var req struct {
		AfterSequence *int64 `json:"afterSequence"`
	}
	json.Unmarshal(fake.WaitKind("crpc_push_CheckMailbox", n+1, 10*time.Second), &req)
	if req.AfterSequence == nil {
		t.Fatal("the next start read the mailbox from no place")
	}
	if *req.AfterSequence != 0 {
		t.Errorf("the next start read the mailbox after %d, want after 0", *req.AfterSequence)
	}
}

// A push whose handling fails, here an edit the store could not save,
// keeps the mailbox's saved place before it, so the next start reads it
// again and the edit lands.
func TestRoamFailedPushIsReadAgain(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	ts := time.Now().UnixMicro()
	edit := r.world.msg(roDM, "m-e", roFriend, "invented poisoned", ts)
	edit["version"] = 2
	next := r.world.msg(roDM, "m-next", roFriend, "invented next", ts+10)
	fake.Handle("crpc_push_CheckMailbox", func(raw json.RawMessage) (any, error) {
		out := map[string]any{"mailboxId": "mailbox-1", "addressIds": []string{roSelf}, "highestDelivered": 0,
			"entries": []any{}, "remainingEntries": "none"}
		if strings.Contains(string(raw), `"afterSequence":1`) {
			out["entries"] = []any{
				map[string]any{"pushId": "push-2", "sequence": 2, "payload": map[string]any{"kind": "srv_not_ChatMessage", "message": edit, "senderAddress": friend}},
				map[string]any{"pushId": "push-3", "sequence": 3, "payload": map[string]any{"kind": "srv_not_ChatMessage", "message": next, "senderAddress": friend}},
			}
		}
		return out, nil
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage", "message": r.world.msg(roDM, "m-e", roFriend, "invented first", ts), "senderAddress": friend})
	r.waitFor("the message", func() bool { return r.message(roDM, "m-e") != nil })
	undo := r.poison("invented poisoned")
	fake.Notify(2, map[string]any{"kind": "srv_not_ChatMessage", "message": edit, "senderAddress": friend})
	fake.Notify(3, map[string]any{"kind": "srv_not_ChatMessage", "message": next, "senderAddress": friend})
	r.waitFor("the message after the edit", func() bool { return r.message(roDM, "m-next") != nil })
	if got := r.message(roDM, "m-e")["text"]; got != "invented first" {
		t.Fatalf("the poisoned edit was saved: %q", got)
	}
	undo()
	n := len(fake.Of("crpc_push_CheckMailbox"))
	r.restart()
	var req struct {
		AfterSequence *int64 `json:"afterSequence"`
	}
	json.Unmarshal(fake.WaitKind("crpc_push_CheckMailbox", n+1, 10*time.Second), &req)
	if req.AfterSequence == nil {
		t.Fatal("the next start read the mailbox from no place")
	}
	if *req.AfterSequence != 1 {
		t.Fatalf("the next start read the mailbox after %d, want after 1", *req.AfterSequence)
	}
	r.waitFor("the edit read again", func() bool { return r.message(roDM, "m-e")["text"] == "invented poisoned" })
}

// When Roam signs the account out everywhere, the socket closes and stays
// closed, the account reads as signed out by the Network, and a send
// reaches nothing.
func TestRoamLogoutAllEmails(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake.Push(map[string]any{"kind": "srv_auth_LogoutAllEmails"})
	r.waitFor("the account's state", func() bool {
		for _, a := range r.ok("accounts", map[string]any{})["accounts"].([]any) {
			if a.(map[string]any)["state"] == core.StateSignedOutByNetwork {
				return true
			}
		}
		return false
	})
	r.waitFor("the socket to close", func() bool { return fake.Open() == 0 })
	ups := len(fake.Upgrades())
	sends := len(fake.Of("crpc_msg_SendMessage"))
	r.call("send", map[string]any{"chat": roChatID(roDM), "key": "k-1", "text": "invented after sign-out"})
	time.Sleep(300 * time.Millisecond)
	if n := len(fake.Upgrades()); n != ups {
		t.Errorf("%d sockets opened after Roam signed the account out", n-ups)
	}
	if n := len(fake.Of("crpc_msg_SendMessage")); n != sends {
		t.Errorf("a send reached Roam after it signed the account out")
	}
}

// Roam's sign-out while a reconnect is still reading the mailbox stays:
// the reconnect does not report the account connected after it.
func TestRoamSignOutDuringConnect(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	var mu sync.Mutex
	calls := 0
	held := make(chan struct{})
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	fake.Handle("crpc_push_CheckMailbox", func(json.RawMessage) (any, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 2 {
			close(held)
			<-hold
		}
		return map[string]any{"mailboxId": "mailbox-1", "entries": []any{}, "addressIds": []string{roSelf}, "highestDelivered": 0}, nil
	})
	state := func() any {
		for _, a := range r.ok("accounts", map[string]any{})["accounts"].([]any) {
			return a.(map[string]any)["state"]
		}
		return nil
	}
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake.CloseAll(1001)
	select {
	case <-held:
	case <-time.After(10 * time.Second):
		t.Fatal("the reconnect never read the mailbox")
	}
	fake.Push(map[string]any{"kind": "srv_auth_LogoutAllEmails"})
	r.waitFor("the socket to close", func() bool { return fake.Open() == 0 })
	time.Sleep(200 * time.Millisecond)
	if st := state(); st != core.StateSignedOutByNetwork {
		t.Errorf("after Roam signed the account out during a reconnect it is %v", st)
	}
}

// An account Roam signed out still reads as signed out by the Network
// after a restart, and opens no socket.
func TestRoamNetworkSignOutSurvivesRestart(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	state := func() any {
		for _, a := range r.ok("accounts", map[string]any{})["accounts"].([]any) {
			return a.(map[string]any)["state"]
		}
		return nil
	}
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake.Push(map[string]any{"kind": "srv_auth_LogoutAllEmails"})
	r.waitFor("the account's state", func() bool { return state() == core.StateSignedOutByNetwork })
	r.waitFor("the socket to close", func() bool { return fake.Open() == 0 })
	ups := len(fake.Upgrades())
	r.restart()
	r.waitFor("the account's state after a restart", func() bool { return state() == core.StateSignedOutByNetwork })
	if n := len(fake.Upgrades()); n != ups {
		t.Errorf("%d sockets opened after the restart", n-ups)
	}
}

// A file read while Roam signs the account out reads the token the
// sign-out clears under the same lock. Run with -race, which catches the
// token read bare as the sign-out clears it.
func TestRoamDownloadDuringSignOut(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	fake.Asset("asset-v", []byte("invented voice"))
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	voice := r.world.msg(roDM, "m-v", roFriend, "", time.Now().UnixMicro())
	voice["content"] = map[string]any{"contentType": "voice", "assetId": "asset-v", "duration": 3}
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage", "message": voice, "senderAddress": friend})
	r.waitFor("the voice message", func() bool { return r.message(roDM, "m-v") != nil })
	r.ok("file.get", map[string]any{"chat": roChatID(roDM), "id": "m-v"})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				r.call("file.get", map[string]any{"chat": roChatID(roDM), "id": "m-v"})
			}
		}()
	}
	fake.Push(map[string]any{"kind": "srv_auth_LogoutAllEmails"})
	r.waitFor("the account's state", func() bool {
		for _, a := range r.ok("accounts", map[string]any{})["accounts"].([]any) {
			if a.(map[string]any)["state"] == core.StateSignedOutByNetwork {
				return true
			}
		}
		return false
	})
	close(stop)
	wg.Wait()
}

// A thread under a message that comes in with history comes in with it:
// bridgev2 asks for the thread before it has stored the first message.
func TestRoamThreadInHistory(t *testing.T) {
	r := newRoRun(t)
	w := r.world
	m3 := w.history[roDM][2]
	m3ts := m3["timestamp"].(int64)
	for i, id := range []string{"r-1", "r-2"} {
		reply := w.msg(roDM, id, roFriend, "invented reply", m3ts+int64(i+1)*1000)
		reply["threadTimestamp"] = m3ts
		w.threads[m3ts] = append(w.threads[m3ts], reply)
	}
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) >= 2 })
	r.waitFor("the thread's replies", func() bool {
		_, code := r.call("messages.get", map[string]any{"chat": roChatID(roDM), "id": "r-2"})
		return code == ""
	})
}

// A busy thread that comes in with history brings in the configured
// number of replies, not the whole thread, so its Chat does not wait on
// it.
func TestRoamThreadHistoryKeepsItsLimit(t *testing.T) {
	r := newRoRun(t)
	w := r.world
	m3ts := w.history[roDM][2]["timestamp"].(int64)
	for i := 1; i <= 120; i++ {
		reply := w.msg(roDM, fmt.Sprintf("r-%d", i), roFriend, "invented reply", m3ts+int64(i)*1000)
		reply["threadTimestamp"] = m3ts
		w.threads[m3ts] = append(w.threads[m3ts], reply)
	}
	var mu sync.Mutex
	threadPages := 0
	w.fake.Handle("crpc_msg_GetChatMessages", func(raw json.RawMessage) (any, error) {
		var req struct {
			ChatID          string `json:"chatId"`
			ThreadTimestamp int64  `json:"threadTimestamp"`
			Timestamp       int64  `json:"timestamp"`
		}
		json.Unmarshal(raw, &req)
		if req.ThreadTimestamp == 0 {
			return w.pages(raw)
		}
		mu.Lock()
		threadPages++
		mu.Unlock()
		// Pages of ten from the time asked for on.
		w.mu.Lock()
		replies := append([]map[string]any(nil), w.threads[req.ThreadTimestamp]...)
		w.mu.Unlock()
		from := 0
		for from < len(replies) && replies[from]["timestamp"].(int64) < req.Timestamp {
			from++
		}
		to := min(from+10, len(replies))
		page := replies[from:to]
		var end any = "last"
		if to < len(replies) {
			end = page[len(page)-1]["timestamp"]
		}
		return map[string]any{"chatId": req.ChatID, "threadTimestamp": req.ThreadTimestamp, "messages": page, "reactions": []any{},
			"timestampRange": map[string]any{"start": req.Timestamp, "end": end}}, nil
	})
	r.signIn()
	r.waitFor("the thread's replies", func() bool {
		_, code := r.call("messages.get", map[string]any{"chat": roChatID(roDM), "id": "r-50"})
		return code == ""
	})
	time.Sleep(300 * time.Millisecond)
	mu.Lock()
	n := threadPages
	mu.Unlock()
	if n > 6 {
		t.Errorf("the thread's history took %d pages, want at most 6 for its first 50 replies", n)
	}
}

// A page of the Chat list that fails is asked for again, and the sign-in's
// list counts as read only once every page came.
func TestRoamInboxPageRetried(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	var mu sync.Mutex
	failed := false
	fake.Handle("crpc_chat_ListInboxEntries", func(raw json.RawMessage) (any, error) {
		if strings.Contains(string(raw), `"listMode":"chats"`) && strings.Contains(string(raw), "beforeTimestamp") {
			mu.Lock()
			first := !failed
			failed = true
			mu.Unlock()
			if first {
				return nil, errors.New("internal")
			}
		}
		return r.world.inbox(raw)
	})
	r.signIn()
	r.waitFor("the group DM from the list's second page", func() bool { return r.chats()[roChatID(roGroupDM)] != nil })
}

// A page of the Chat list that fails every try gives up at once after the
// last one: no backoff follows a try that is not made.
func TestRoamLastTryDoesNotWait(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	var mu sync.Mutex
	var lastFail, groups time.Time
	fake.Handle("crpc_chat_ListInboxEntries", func(raw json.RawMessage) (any, error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case strings.Contains(string(raw), `"listMode":"chats"`) && strings.Contains(string(raw), "beforeTimestamp"):
			lastFail = time.Now()
			return nil, errors.New("internal")
		case strings.Contains(string(raw), `"listMode":"groups"`) && groups.IsZero():
			groups = time.Now()
		}
		return r.world.inbox(raw)
	})
	r.signIn()
	r.waitFor("the next list", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return !groups.IsZero()
	})
	mu.Lock()
	gap := groups.Sub(lastFail)
	mu.Unlock()
	if gap > 500*time.Millisecond {
		t.Errorf("the next list came %v after the last try failed", gap)
	}
}

// A full read of the Chat list that a new mailbox asks for and that fails
// partway is read whole again at the next connect, though the mailbox is
// the same by then.
func TestRoamFailedFullListReadAgain(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	var mu sync.Mutex
	mailbox, failing := "mailbox-1", false
	fake.Handle("crpc_push_CheckMailbox", func(json.RawMessage) (any, error) {
		mu.Lock()
		defer mu.Unlock()
		return map[string]any{"mailboxId": mailbox, "entries": []any{}, "addressIds": []string{roSelf}, "highestDelivered": 0}, nil
	})
	secondPage := func(raw string) bool {
		return strings.Contains(raw, `"listMode":"chats"`) && strings.Contains(raw, "beforeTimestamp")
	}
	fake.Handle("crpc_chat_ListInboxEntries", func(raw json.RawMessage) (any, error) {
		mu.Lock()
		fail := failing && secondPage(string(raw))
		mu.Unlock()
		if fail {
			return nil, errors.New("internal")
		}
		return r.world.inbox(raw)
	})
	count := func(match func(string) bool) int {
		n := 0
		for _, raw := range fake.Of("crpc_chat_ListInboxEntries") {
			if match(string(raw)) {
				n++
			}
		}
		return n
	}
	meetings := func(raw string) bool { return strings.Contains(raw, `"listMode":"meetings"`) }
	r.signIn()
	r.waitFor("the sign-in's list", func() bool { return count(meetings) == 1 })
	mu.Lock()
	mailbox, failing = "mailbox-2", true
	mu.Unlock()
	fake.CloseAll(1001)
	r.waitFor("the new mailbox's full list", func() bool { return count(meetings) == 2 })
	mu.Lock()
	failing = false
	mu.Unlock()
	before := count(secondPage)
	fake.CloseAll(1001)
	r.waitFor("the next connect's list", func() bool { return count(meetings) == 3 })
	if count(secondPage) == before {
		t.Errorf("the next connect read only the list's first page after a full read failed")
	}
}

// A page of history that holds only removed messages still moves the
// cursor back: the messages before it come in too.
func TestRoamHistoryPastRemovedMessages(t *testing.T) {
	r := newRoRun(t)
	w := r.world
	hour := int64(time.Hour / time.Microsecond)
	gone := func(id string, ts int64) map[string]any {
		m := w.msg(roDM, id, roFriend, "", ts)
		m["content"] = map[string]any{"contentType": "deleted"}
		return m
	}
	all := []map[string]any{
		w.msg(roDM, "o-1", roFriend, "invented old one", w.now-9*hour),
		w.msg(roDM, "o-2", roFriend, "invented old two", w.now-8*hour),
		gone("d-1", w.now-7*hour),
		gone("d-2", w.now-6*hour),
	}
	w.mu.Lock()
	w.history[roDM] = append(all, w.history[roDM]...)
	w.mu.Unlock()
	// Pages of two, newest first.
	w.fake.Handle("crpc_msg_GetChatMessages", func(raw json.RawMessage) (any, error) {
		var req struct {
			ChatID    string `json:"chatId"`
			Timestamp int64  `json:"timestamp"`
			Direction string `json:"direction"`
		}
		json.Unmarshal(raw, &req)
		w.mu.Lock()
		hist := append([]map[string]any(nil), w.history[req.ChatID]...)
		w.mu.Unlock()
		end := len(hist)
		if req.Direction != "onOrAfter" && req.Timestamp != 0 {
			end = 0
			for end < len(hist) && hist[end]["timestamp"].(int64) < req.Timestamp {
				end++
			}
		}
		var page []map[string]any
		var start any = "first"
		if req.Direction == "onOrAfter" {
			page = []map[string]any{}
		} else {
			from := max(end-2, 0)
			page = hist[from:end]
			if from > 0 {
				start = hist[from]["timestamp"]
			}
		}
		return map[string]any{"chatId": req.ChatID, "messages": page, "reactions": []any{},
			"timestampRange": map[string]any{"start": start, "end": "last"}}, nil
	})
	r.signIn()
	r.waitFor("the DM's newest page", func() bool { return len(r.messages(roDM)) >= 2 })
	r.waitFor("the messages before the removed ones", func() bool {
		r.call("messages.page", map[string]any{"chat": roChatID(roDM), "limit": 50, "older": true})
		_, code := r.call("messages.get", map[string]any{"chat": roChatID(roDM), "id": "o-1"})
		return code == ""
	})
}

// A catch-up after a time away brings in the whole gap, however many
// messages it holds, before anything newer: bridgev2 asks once per
// resync, and keeps nothing older than its newest message after that.
func TestRoamCatchUpBringsTheWholeGap(t *testing.T) {
	r := newRoRun(t)
	w := r.world
	const pageSize = 100
	w.fake.Handle("crpc_msg_GetChatMessages", func(raw json.RawMessage) (any, error) {
		var req struct {
			ChatID    string `json:"chatId"`
			Timestamp int64  `json:"timestamp"`
			Direction string `json:"direction"`
		}
		json.Unmarshal(raw, &req)
		w.mu.Lock()
		hist := append([]map[string]any(nil), w.history[req.ChatID]...)
		w.mu.Unlock()
		var page []map[string]any
		var start, end any = "first", "last"
		if req.Direction == "onOrAfter" {
			from := 0
			for from < len(hist) && hist[from]["timestamp"].(int64) < req.Timestamp {
				from++
			}
			to := min(from+pageSize, len(hist))
			page, start = hist[from:to], req.Timestamp
			if to < len(hist) {
				end = hist[to-1]["timestamp"]
			}
		} else {
			to := len(hist)
			if req.Timestamp != 0 {
				to = 0
				for to < len(hist) && hist[to]["timestamp"].(int64) < req.Timestamp {
					to++
				}
			}
			from := max(to-pageSize, 0)
			page = hist[from:to]
			if from > 0 {
				start = hist[from]["timestamp"]
			}
		}
		if page == nil {
			page = []map[string]any{}
		}
		return map[string]any{"chatId": req.ChatID, "messages": page, "reactions": []any{},
			"timestampRange": map[string]any{"start": start, "end": end}}, nil
	})
	// The DM's status names its newest message.
	w.fake.Handle("crpc_chat_ListInboxEntries", func(raw json.RawMessage) (any, error) {
		out, err := w.inbox(raw)
		w.mu.Lock()
		hist := w.history[roDM]
		last := hist[len(hist)-1]["timestamp"].(int64)
		w.mu.Unlock()
		for _, st := range out.(map[string]any)["statuses"].([]any) {
			if m := st.(map[string]any); m["chatId"] == roDM {
				m["lastMessageTime"], m["clientReadThrough"] = last, last
			}
		}
		return out, err
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return r.message(roDM, "m-3") != nil })
	m3ts := w.history[roDM][2]["timestamp"].(int64)
	w.mu.Lock()
	for i := 1; i <= 650; i++ {
		w.history[roDM] = append(w.history[roDM], w.msg(roDM, fmt.Sprintf("g-%d", i), roFriend, "invented gap", m3ts+int64(i)*1000))
	}
	w.mu.Unlock()
	w.fake.CloseAll(1001)
	r.waitFor("the gap's newest message", func() bool { return r.message(roDM, "g-650") != nil })
	if _, code := r.call("messages.get", map[string]any{"chat": roChatID(roDM), "id": "g-1"}); code != "" {
		t.Errorf("the gap's oldest message is missing: %s", code)
	}
}

// A send whose echo comes after the send gave up waiting still learns its
// time for good: after a restart, a reaction to it reaches Roam.
func TestRoamLateEchoIsKept(t *testing.T) {
	r := newRoRunWith(t, func(c *roam.Config) { c.EchoWait = 50 * time.Millisecond })
	fake := r.world.fake
	sent := make(chan map[string]any, 1)
	fake.Handle("crpc_msg_SendMessage", func(raw json.RawMessage) (any, error) {
		var req struct {
			Message map[string]any `json:"message"`
		}
		json.Unmarshal(raw, &req)
		sent <- req.Message
		return map[string]any{}, nil
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	if res := r.ok("send", map[string]any{"chat": roChatID(roDM), "key": "k-1", "text": "invented late"}); res["status"] != core.StatusDone {
		t.Fatalf("send %v", res)
	}
	echo := <-sent
	ts := time.Now().UnixMicro()
	echo["timestamp"], echo["sendStatus"] = ts, "sent"
	self := map[string]any{"addressId": roSelf, "targetType": "email", "displayName": "Invented Owner"}
	fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage", "message": echo, "senderAddress": self})
	// A message after the echo shows the echo was handled.
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	fake.Notify(2, map[string]any{"kind": "srv_not_ChatMessage", "message": r.world.msg(roDM, "m-next", roFriend, "invented next", ts+10), "senderAddress": friend})
	r.waitFor("the message after the echo", func() bool { return r.message(roDM, "m-next") != nil })
	r.restart()
	r.waitFor("the account to connect again", func() bool {
		for _, a := range r.ok("accounts", map[string]any{})["accounts"].([]any) {
			if a.(map[string]any)["state"] == core.StateConnected {
				return true
			}
		}
		return false
	})
	id, _ := echo["messageId"].(string)
	if _, code := r.call("react", map[string]any{"chat": roChatID(roDM), "key": "k-2", "message": id, "emoji": "👍"}); code != "" {
		t.Fatalf("react failed with %s", code)
	}
	add := body(t, fake.WaitKind("crpc_react_AddReaction", 1, 5*time.Second))
	if add["messageTimestamp"] != float64(ts) {
		t.Errorf("the reaction's messageTimestamp %v, want %d", add["messageTimestamp"], ts)
	}
}

// An echo that comes after the send gave up waiting but before bridgev2
// saved the send's row still gives the row its time: after a restart, a
// reaction to it reaches Roam.
func TestRoamEchoBeforeTheSendIsSaved(t *testing.T) {
	r := newRoRunWith(t, func(c *roam.Config) { c.EchoWait = 50 * time.Millisecond })
	fake := r.world.fake
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	// A write lock on bridge.db holds the send's row back until the echo
	// has come.
	ctx := context.Background()
	conn, err := r.accountDB("bridge.db").Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	sent := make(chan map[string]any, 1)
	fake.Handle("crpc_msg_SendMessage", func(raw json.RawMessage) (any, error) {
		var req struct {
			Message map[string]any `json:"message"`
		}
		json.Unmarshal(raw, &req)
		if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			t.Error(err)
		}
		sent <- req.Message
		return map[string]any{}, nil
	})
	done := make(chan map[string]any, 1)
	go func() {
		res, _ := r.call("send", map[string]any{"chat": roChatID(roDM), "key": "k-1", "text": "invented held"})
		done <- res
	}()
	echo := <-sent
	time.Sleep(200 * time.Millisecond)
	ts := time.Now().UnixMicro()
	echo["timestamp"], echo["sendStatus"] = ts, "sent"
	self := map[string]any{"addressId": roSelf, "targetType": "email", "displayName": "Invented Owner"}
	fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage", "message": echo, "senderAddress": self})
	time.Sleep(200 * time.Millisecond)
	if _, err := conn.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if res := <-done; res["status"] != core.StatusDone {
		t.Fatalf("send %v", res)
	}
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	fake.Notify(2, map[string]any{"kind": "srv_not_ChatMessage", "message": r.world.msg(roDM, "m-next", roFriend, "invented next", ts+10), "senderAddress": friend})
	r.waitFor("the message after the echo", func() bool { return r.message(roDM, "m-next") != nil })
	r.restart()
	r.waitFor("the account to connect again", func() bool {
		for _, a := range r.ok("accounts", map[string]any{})["accounts"].([]any) {
			if a.(map[string]any)["state"] == core.StateConnected {
				return true
			}
		}
		return false
	})
	id, _ := echo["messageId"].(string)
	if _, code := r.call("react", map[string]any{"chat": roChatID(roDM), "key": "k-2", "message": id, "emoji": "👍"}); code != "" {
		t.Fatalf("react failed with %s", code)
	}
	add := body(t, fake.WaitKind("crpc_react_AddReaction", 1, 5*time.Second))
	if add["messageTimestamp"] != float64(ts) {
		t.Errorf("the reaction's messageTimestamp %v, want %d", add["messageTimestamp"], ts)
	}
}

// A live thread reply whose first message is not stored yet still goes
// in its thread, and a reply to it goes under the same first message.
func TestRoamLiveReplyBeforeItsRoot(t *testing.T) {
	r := newRoRun(t)
	w := r.world
	// History before the newest page never comes, so m-1 stays unstored.
	w.fake.Handle("crpc_msg_GetChatMessages", func(raw json.RawMessage) (any, error) {
		if strings.Contains(string(raw), `"direction":"before"`) && strings.Contains(string(raw), `"timestamp"`) {
			return nil, errors.New("unavailable")
		}
		return w.pages(raw)
	})
	m1ts := w.history[roDM][0]["timestamp"].(int64)
	r.signIn()
	r.waitFor("the DM's newest page", func() bool { return r.message(roDM, "m-3") != nil })
	reply := w.msg(roDM, "r-live", roFriend, "invented live reply", time.Now().UnixMicro())
	reply["threadTimestamp"] = m1ts
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	w.fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage", "message": reply, "senderAddress": friend})
	r.waitFor("the live reply", func() bool { return r.message(roDM, "r-live") != nil })
	// A reply kept in its thread leaves the Chat read, as on Slack.
	if u := r.chats()[roChatID(roDM)]["unread"]; u != float64(0) {
		t.Errorf("the Chat's unread is %v after a reply in a thread", u)
	}
	r.ok("send", map[string]any{"chat": roChatID(roDM), "key": "k-1", "text": "invented answer", "reply_to": "r-live"})
	sent := body(t, w.fake.WaitKind("crpc_msg_SendMessage", 1, 5*time.Second))["message"].(map[string]any)
	if sent["threadTimestamp"] != float64(m1ts) {
		t.Errorf("the answer went under %v, want the thread's first message at %d", sent["threadTimestamp"], m1ts)
	}
	found := false
	for _, m := range r.messages(roDM) {
		if m["text"] == "invented answer" {
			found = true
			if m["reply_to"] != "m-1" {
				t.Errorf("the answer is stored under %v, want under the thread's first message m-1", m["reply_to"])
			}
		}
	}
	if !found {
		t.Error("the answer is not stored")
	}
}

// An edit older than the one already applied, as a mailbox gap read late
// gives, leaves the newer text in place.
func TestRoamStaleEditIgnored(t *testing.T) {
	r := newRoRun(t)
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake := r.world.fake
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	ts := time.Now().UnixMicro()
	version := func(seq int64, text string, v int) {
		m := r.world.msg(roDM, "m-e", roFriend, text, ts)
		m["version"] = v
		fake.Notify(seq, map[string]any{"kind": "srv_not_ChatMessage", "message": m, "senderAddress": friend})
	}
	version(1, "invented first", 1)
	r.waitFor("the message", func() bool { return r.message(roDM, "m-e") != nil })
	version(3, "invented third", 3)
	r.waitFor("the newer edit", func() bool { return r.message(roDM, "m-e")["text"] == "invented third" })
	version(2, "invented second", 2)
	fake.Notify(4, map[string]any{"kind": "srv_not_ChatMessage", "message": r.world.msg(roDM, "m-next", roFriend, "invented next", ts+10), "senderAddress": friend})
	r.waitFor("the message after the late edit", func() bool { return r.message(roDM, "m-next") != nil })
	time.Sleep(100 * time.Millisecond)
	if got := r.message(roDM, "m-e")["text"]; got != "invented third" {
		t.Errorf("after a late older edit the text is %q", got)
	}
}

// An edit that adds a caption to a file adds the text, one that takes
// the caption away removes it, and one that adds it again shows it again.
func TestRoamEditAddsAndRemovesText(t *testing.T) {
	r := newRoRun(t)
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake := r.world.fake
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	ts := time.Now().UnixMicro()
	version := func(seq int64, text string, v int) {
		m := r.world.msg(roDM, "m-f", roFriend, text, ts)
		m["version"] = v
		m["content"].(map[string]any)["items"] = []any{map[string]any{"contentType": "item", "itemId": "item-1", "itemType": "asset"}}
		fake.Notify(seq, map[string]any{"kind": "srv_not_ChatMessage", "message": m, "senderAddress": friend})
	}
	text := func() (string, bool) {
		for _, m := range r.messages(roDM) {
			if m["id"] == "m-f" && (m["part"] == nil || m["part"] == "") {
				g, _ := m["gone"].(bool)
				return m["text"].(string), !g
			}
		}
		return "", false
	}
	version(1, "", 1)
	r.waitFor("the file", func() bool { return r.message(roDM, "m-f") != nil })
	version(2, "invented caption", 2)
	r.waitFor("the added caption", func() bool { got, ok := text(); return ok && got == "invented caption" })
	version(3, "", 3)
	r.waitFor("the caption's removal", func() bool { _, ok := text(); return !ok })
	version(4, "invented again", 4)
	r.waitFor("the caption added again", func() bool { got, ok := text(); return ok && got == "invented again" })
}

// An edit that bridgev2 applied to some parts of a message and not others
// is finished when the same edit comes again.
func TestRoamPartlyAppliedEditFinishes(t *testing.T) {
	r := newRoRun(t)
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake := r.world.fake
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	ts := time.Now().UnixMicro()
	version := func(seq int64, text string, v int) {
		m := r.world.msg(roDM, "m-f", roFriend, text, ts)
		m["version"] = v
		m["content"].(map[string]any)["items"] = []any{map[string]any{"contentType": "item", "itemId": "item-1", "itemType": "asset"}}
		fake.Notify(seq, map[string]any{"kind": "srv_not_ChatMessage", "message": m, "senderAddress": friend})
	}
	text := func() any {
		for _, m := range r.messages(roDM) {
			if m["id"] == "m-f" && (m["part"] == nil || m["part"] == "") {
				return m["text"]
			}
		}
		return nil
	}
	version(1, "invented first", 1)
	r.waitFor("the message", func() bool { return text() == "invented first" })
	undo := r.poison("invented second")
	version(2, "invented second", 2)
	fake.Notify(3, map[string]any{"kind": "srv_not_ChatMessage", "message": r.world.msg(roDM, "m-next", roFriend, "invented next", ts+10), "senderAddress": friend})
	r.waitFor("the message after the edit", func() bool { return r.message(roDM, "m-next") != nil })
	if got := text(); got != "invented first" {
		t.Fatalf("the poisoned part was saved: %v", got)
	}
	undo()
	version(4, "invented second", 2)
	r.waitFor("the edit finished", func() bool { return text() == "invented second" })
}

// A stream a live message opens while the Chat list is still being read
// stays the Chat's only stream once the list is done.
func TestRoamStreamOpenedDuringListStays(t *testing.T) {
	r := newRoRun(t)
	w := r.world
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	w.fake.Handle("crpc_chat_ListInboxEntries", func(raw json.RawMessage) (any, error) {
		if strings.Contains(string(raw), `"listMode":"meetings"`) {
			once.Do(func() { close(held) })
			<-release
		}
		return w.inbox(raw)
	})
	streams := func(chat string) int {
		n := 0
		for _, raw := range w.fake.Of("crpc_msg_GetChatMessagesAndSubscribe") {
			if body(t, raw)["chatId"] == chat {
				n++
			}
		}
		return n
	}
	r.signIn()
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the meetings list was never asked for")
	}
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	w.fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage", "message": w.msg(roDM, "m-live", roFriend, "invented live", time.Now().UnixMicro()), "senderAddress": friend})
	r.waitFor("the DM's stream", func() bool { return streams(roDM) == 1 })
	close(release)
	r.waitFor("the group DM's stream after the list", func() bool { return streams(roGroupDM) == 1 })
	time.Sleep(100 * time.Millisecond)
	if n := streams(roDM); n != 1 {
		t.Errorf("the DM's stream opened %d times", n)
	}
}

// A change to the account's own name reaches the account's profile at
// once, not at the next connect.
func TestRoamOwnNameChange(t *testing.T) {
	r := newRoRun(t)
	r.signIn()
	name := func() any {
		for _, a := range r.ok("accounts", map[string]any{})["accounts"].([]any) {
			return a.(map[string]any)["name"]
		}
		return nil
	}
	r.waitFor("the account's name", func() bool { return name() == "Invented Owner" })
	// The Chat list names the account's address too, with the old name in
	// this fake, so the rename comes after the list's four pages.
	r.world.fake.WaitKind("crpc_chat_ListInboxEntries", 4, 5*time.Second)
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	r.world.fake.Notify(1, map[string]any{"kind": "srv_not_ChatControlMessage", "message": map[string]any{
		"messageType": "addressUpdated",
		"address":     map[string]any{"addressId": roSelf, "targetType": "email", "email": roEmail, "displayName": "Invented Renamed"},
	}})
	r.waitFor("the new name", func() bool { return name() == "Invented Renamed" })
}

// Pushes that come live while a reconnect still reads the mailbox wait
// for it, so they apply in sequence after the pushes the read brings: a
// removal and an edit that overtake their messages are not lost.
func TestRoamLivePushesWaitForTheMailboxRead(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	ts := time.Now().UnixMicro()
	push := func(m map[string]any) map[string]any {
		return map[string]any{"kind": "srv_not_ChatMessage", "message": m, "senderAddress": friend}
	}
	doomed := r.world.msg(roDM, "m-doomed", roFriend, "invented doomed", ts)
	first := r.world.msg(roDM, "m-edited", roFriend, "invented first", ts+1)
	removed := r.world.msg(roDM, "m-doomed", roFriend, "", ts)
	removed["content"] = map[string]any{"contentType": "deleted"}
	removed["version"] = 2
	second := r.world.msg(roDM, "m-edited", roFriend, "invented second", ts+1)
	second["version"] = 2
	entry := func(seq int64, m map[string]any) map[string]any {
		return map[string]any{"pushId": fmt.Sprintf("push-%d", seq), "sequence": seq, "payload": push(m)}
	}
	var mu sync.Mutex
	replayed := false
	fake.Handle("crpc_push_CheckMailbox", func(raw json.RawMessage) (any, error) {
		var req struct {
			AfterSequence *int64 `json:"afterSequence"`
		}
		json.Unmarshal(raw, &req)
		out := map[string]any{"mailboxId": "mailbox-1", "addressIds": []string{roSelf}, "highestDelivered": 0,
			"entries": []any{}, "remainingEntries": "none"}
		mu.Lock()
		replay := req.AfterSequence != nil && *req.AfterSequence == 0 && !replayed
		replayed = replayed || replay
		mu.Unlock()
		if replay {
			// The removal and the edit come live before the read answers.
			fake.Notify(3, push(removed))
			fake.Notify(4, push(second))
			time.Sleep(100 * time.Millisecond)
			out["entries"] = []any{entry(1, doomed), entry(2, first), entry(3, removed), entry(4, second)}
		}
		return out, nil
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake.CloseAll(1001)
	r.waitFor("the replayed messages", func() bool { return r.message(roDM, "m-edited") != nil })
	fake.Notify(5, push(r.world.msg(roDM, "m-next", roFriend, "invented next", ts+10)))
	r.waitFor("the message after them", func() bool { return r.message(roDM, "m-next") != nil })
	if m := r.message(roDM, "m-doomed"); m != nil && m["gone"] != true {
		t.Errorf("a message removed while the mailbox was read: %v", m)
	}
	if got := r.message(roDM, "m-edited")["text"]; got != "invented second" {
		t.Errorf("a message edited while the mailbox was read reads %q", got)
	}
}

// An edit that adds a mention of the account to a file's caption marks the
// message as mentioning the account, and one that takes it away clears it:
// the file's own part does not undo the caption's.
func TestRoamCaptionEditMentions(t *testing.T) {
	r := newRoRun(t)
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake := r.world.fake
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	ts := time.Now().UnixMicro()
	version := func(seq int64, text string, v int, mention bool) {
		m := r.world.msg(roDM, "m-f", roFriend, text, ts)
		m["version"] = v
		m["content"].(map[string]any)["items"] = []any{map[string]any{"contentType": "item", "itemId": "item-1", "itemType": "asset"}}
		if mention {
			m["mentionedAddressIds"] = []string{roSelf}
		}
		fake.Notify(seq, map[string]any{"kind": "srv_not_ChatMessage", "message": m, "senderAddress": friend})
	}
	caption := func() map[string]any {
		for _, m := range r.messages(roDM) {
			if m["id"] == "m-f" && (m["part"] == nil || m["part"] == "") {
				return m
			}
		}
		return nil
	}
	version(1, "invented caption", 1, false)
	r.waitFor("the file", func() bool { return caption() != nil })
	version(2, "invented caption <!<@owner@@example.invalid|||Invented Owner>!>", 2, true)
	r.waitFor("the edited caption", func() bool { m := caption(); return m != nil && m["text"] == "invented caption @Invented Owner" })
	if m := caption(); m["mentions_me"] != true {
		t.Errorf("a caption edited to mention the account: %v", m)
	}
	version(3, "invented caption", 3, false)
	r.waitFor("the caption edited back", func() bool { m := caption(); return m != nil && m["text"] == "invented caption" })
	if m := caption(); m["mentions_me"] == true {
		t.Errorf("a caption edited to mention no one: %v", m)
	}
}

// A file the account sends is stored under the part Roam's own copy of it
// takes, so an edit from Roam's app that adds a caption, or the same
// message read again from history, leaves one file and not two.
func TestRoamSentFileKeepsRoamsPart(t *testing.T) {
	r := newRoRun(t)
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake := r.world.fake
	file := filepath.Join(t.TempDir(), "invented.txt")
	os.WriteFile(file, []byte("invented file"), 0o600)
	if res := r.ok("send", map[string]any{"chat": roChatID(roDM), "key": "k-f", "file": map[string]any{"path": file, "name": "invented.txt", "mime": "text/plain"}}); res["status"] != core.StatusDone {
		t.Fatalf("file send %v", res)
	}
	sent := body(t, fake.Of("crpc_msg_SendMessage")[0])["message"].(map[string]any)
	id := sent["messageId"].(string)
	itemID := sent["content"].(map[string]any)["items"].([]any)[0].(map[string]any)["itemId"].(string)
	parts := func() (files, texts int) {
		for _, m := range r.messages(roDM) {
			if m["id"] != id || m["gone"] == true {
				continue
			}
			if m["kind"] == "file" {
				files++
			} else if m["text"] != "" {
				texts++
			}
		}
		return
	}
	if files, _ := parts(); files != 1 {
		t.Fatalf("the sent file is stored as %d files", files)
	}
	self := map[string]any{"addressId": roSelf, "targetType": "email", "displayName": "Invented Owner"}
	edited := r.world.msg(roDM, id, roSelf, "invented caption", int64(sent["clientTimestamp"].(float64)))
	r.world.mu.Lock()
	edited["timestamp"] = r.world.sentTS
	r.world.mu.Unlock()
	edited["version"] = 2
	edited["content"].(map[string]any)["items"] = []any{map[string]any{"contentType": "item", "itemId": itemID, "itemType": "asset"}}
	fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage", "message": edited, "senderAddress": self})
	r.waitFor("the added caption", func() bool {
		for _, m := range r.messages(roDM) {
			if m["id"] == id && m["text"] == "invented caption" {
				return true
			}
		}
		return false
	})
	time.Sleep(100 * time.Millisecond)
	if files, texts := parts(); files != 1 || texts != 1 {
		t.Errorf("after a caption was added in Roam's app the sent file is %d files and %d captions", files, texts)
	}
}

// A chat file downloads from the signed link Roam gives for its asset, as
// Roam's app downloads one, never with the account's token; with no link,
// the asset's own path with the token is tried.
func TestRoamFileFromSignedLink(t *testing.T) {
	r := newRoRun(t)
	fake := r.world.fake
	fake.Asset("asset-s", []byte("invented picture"))
	fake.Asset("asset-u", []byte("invented other"))
	fake.Handle("crpc_asset_GetFileUrl", func(raw json.RawMessage) (any, error) {
		var req struct{ AssetID, FileName string }
		json.Unmarshal(raw, &req)
		if req.AssetID != "asset-s" || req.FileName != "content" {
			return map[string]any{}, nil
		}
		return map[string]any{"url": fake.SignedURL(req.AssetID)}, nil
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	friend := map[string]any{"addressId": roFriend, "targetType": "email", "displayName": roFriendNm}
	for i, m := range []struct{ id, asset string }{{"m-s", "asset-s"}, {"m-u", "asset-u"}} {
		msg := r.world.msg(roDM, m.id, roFriend, "", time.Now().UnixMicro())
		msg["content"] = map[string]any{"contentType": "voice", "assetId": m.asset, "duration": 3}
		fake.Notify(int64(i+1), map[string]any{"kind": "srv_not_ChatMessage", "message": msg, "senderAddress": friend})
		r.waitFor("the file message", func() bool { return r.message(roDM, m.id) != nil })
		r.ok("file.get", map[string]any{"chat": roChatID(roDM), "id": m.id})
	}
	paths := strings.Join(fake.Paths(), "\n")
	if !strings.Contains(paths, "GET /signed/asset-s") || strings.Contains(paths, "with token") || strings.Contains(paths, "/assets/asset-s") {
		t.Errorf("the signed file's requests:\n%s", paths)
	}
	if !strings.Contains(paths, "GET /assets/asset-u") {
		t.Errorf("a file with no signed link wasn't tried at its own path:\n%s", paths)
	}
}

// A custom emoji reaction keeps its emojiText, ":invented:", as its key,
// and draws as a picture: messages name it and its image, and file.get
// downloads the asset its code or Roam's list of custom emoji names. A
// code known only from a reaction draws too, and the account's own custom
// reaction is taken back by its emojiText with its code, as Roam's app
// sends it. The codes are kept on the login, so after a restart a picture
// still draws while Roam's list doesn't answer.
func TestRoamCustomEmojiReactions(t *testing.T) {
	const (
		listed = "00000000-0000-4000-8000-0000000e0001"
		seen   = "00000000-0000-4000-8000-0000000e0002"
	)
	webp := []byte("RIFF\x10\x00\x00\x00WEBPVP8 invented")
	// Two more emoji whose assets are no picture to keep: a page, and a
	// picture past 4 MB.
	const (
		page = "00000000-0000-4000-8000-0000000e0003"
		huge = "00000000-0000-4000-8000-0000000e0004"
		// later's picture is first asked for after Roam signs out.
		later = "00000000-0000-4000-8000-0000000e0005"
	)
	r := newRoRun(t)
	fake := r.world.fake
	fake.Asset(listed, webp)
	fake.Asset(seen, webp)
	fake.Asset(page, []byte("<!doctype html><title>invented</title>"))
	fake.Asset(huge, append(append([]byte{}, webp...), make([]byte, 4<<20)...))
	fake.Asset(later, webp)
	var mu sync.Mutex
	listFails := false
	fake.Handle("crpc_customEmoji_ListCustomEmoji", func(json.RawMessage) (any, error) {
		mu.Lock()
		defer mu.Unlock()
		if listFails {
			return nil, errors.New("invented refusal")
		}
		return map[string]any{"emoji": []any{
			// Roam lists codes with no colons (live, 2026-12-10).
			map[string]any{"code": "invented", "fileId": listed},
			map[string]any{"code": "invented", "fileId": seen},
			map[string]any{"code": ":bad/name:", "fileId": seen},
			map[string]any{"code": ":badid:", "fileId": "../escape"},
		}}, nil
	})
	m3ts := r.world.history[roDM][2]["timestamp"].(int64)
	send := make(chan func(any), 4)
	fake.HandleStream("crpc_msg_GetChatMessagesAndSubscribe", func(id string, req json.RawMessage, s func(any)) {
		var b struct {
			ChatID string `json:"chatId"`
		}
		json.Unmarshal(req, &b)
		if b.ChatID == roDM {
			send <- s
		}
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake.WaitKind("crpc_customEmoji_ListCustomEmoji", 1, 5*time.Second)
	var stream func(any)
	select {
	case stream = <-send:
	case <-time.After(5 * time.Second):
		t.Fatal("no stream opened for the DM")
	}
	stream(map[string]any{"kind": "cresp_msg_GetChatMessagesAndSubscribe", "update": map[string]any{
		"kind": "ReactionUpdate",
		"reactions": []any{map[string]any{"chatId": roDM, "messageTimestamp": m3ts, "reactions": []any{
			map[string]any{"reactionData": map[string]any{"type": "emoji", "code": ":invented::" + listed + ":", "emojiText": ":invented:"},
				"reactors": []any{map[string]any{"addressId": roFriend}}},
			map[string]any{"reactionData": map[string]any{"type": "emoji", "code": ":seen::" + seen + ":", "emojiText": ":seen:"},
				"reactors": []any{map[string]any{"addressId": roSelf}}},
			map[string]any{"reactionData": map[string]any{"type": "emoji", "code": ":page::" + page + ":", "emojiText": ":page:"},
				"reactors": []any{map[string]any{"addressId": roFriend}}},
			map[string]any{"reactionData": map[string]any{"type": "emoji", "code": ":huge::" + huge + ":", "emojiText": ":huge:"},
				"reactors": []any{map[string]any{"addressId": roFriend}}},
			map[string]any{"reactionData": map[string]any{"type": "emoji", "code": ":later::" + later + ":", "emojiText": ":later:"},
				"reactors": []any{map[string]any{"addressId": roFriend}}},
		}}},
	}})
	byKey := func() map[string]map[string]any {
		out := map[string]map[string]any{}
		rs, _ := r.message(roDM, "m-3")["reactions"].([]any)
		for _, x := range rs {
			m := x.(map[string]any)
			out[m["emoji"].(string)] = m
		}
		return out
	}
	r.waitFor("the reactions with pictures", func() bool {
		got := byKey()
		return len(got) == 5 && got[":later:"]["image"] != nil && got[":invented:"]["image"] != nil && got[":seen:"]["image"] != nil && got[":page:"]["image"] != nil && got[":huge:"]["image"] != nil
	})
	got := byKey()
	if got[":invented:"]["name"] != "invented" || got[":seen:"]["name"] != "seen" {
		t.Errorf("names: %v", got)
	}
	// A page and a picture past 4 MB are refused, and nothing of them is kept.
	kept := func() int {
		n := 0
		filepath.WalkDir(r.dir, func(p string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && filepath.Base(filepath.Dir(p)) == "files" {
				n++
			}
			return nil
		})
		return n
	}
	files := kept()
	for _, key := range []string{":page:", ":huge:"} {
		if f, code := r.call("file.get", map[string]any{"chat": roChatID(roDM), "emoji": key, "image": got[key]["image"]}); code == "" {
			t.Errorf("file.get of %s answered %v", key, f)
		}
	}
	if after := kept(); after != files {
		t.Errorf("the files folder went from %d to %d files", files, after)
	}
	delete(got, ":page:")
	delete(got, ":huge:")
	laterImage := got[":later:"]["image"]
	delete(got, ":later:")
	for key, rx := range got {
		f := r.ok("file.get", map[string]any{"chat": roChatID(roDM), "emoji": key, "image": rx["image"]})
		if f["mime"] != "image/webp" || f["size"] != float64(len(webp)) {
			t.Errorf("file.get of %s: %v", key, f)
		}
	}
	// The stored key is the emojiText, as Roam keys the reaction.
	var stored int
	r.accountDB("messages.db").QueryRow(`SELECT COUNT(*) FROM reactions WHERE emoji IN (':invented:', ':seen:')`).Scan(&stored)
	if stored != 2 {
		t.Errorf("%d reactions stored under their emojiText, want 2", stored)
	}

	r.ok("unreact", map[string]any{"chat": roChatID(roDM), "key": "k-1", "message": "m-3"})
	rm := body(t, fake.WaitKind("crpc_react_RemoveReaction", 1, 2*time.Second))
	if rm["emojiText"] != ":seen:" || rm["code"] != ":seen::"+seen+":" || rm["messageTimestamp"] != float64(m3ts) {
		t.Errorf("the removal: %v", rm)
	}

	mu.Lock()
	listFails = true
	mu.Unlock()
	reads := len(fake.Of("crpc_push_CheckMailbox"))
	r.restart()
	r.waitFor("the picture after a restart", func() bool {
		rx := byKey()[":invented:"]
		return rx != nil && rx["image"] == got[":invented:"]["image"]
	})
	// The sign-out below is pushed to the restart's own socket, once it
	// is open.
	fake.WaitKind("crpc_push_CheckMailbox", reads+1, 10*time.Second)

	// Once Roam signs the account out, a picture fetched before is still
	// served, and one never fetched answers not_signed_in with nothing
	// asked of Roam.
	fake.Push(map[string]any{"kind": "srv_auth_LogoutAllEmails"})
	r.waitFor("the account's state", func() bool {
		for _, a := range r.ok("accounts", map[string]any{})["accounts"].([]any) {
			if a.(map[string]any)["state"] == core.StateSignedOutByNetwork {
				return true
			}
		}
		return false
	})
	asked := len(fake.Paths())
	r.ok("file.get", map[string]any{"chat": roChatID(roDM), "emoji": ":invented:", "image": got[":invented:"]["image"]})
	if _, code := r.call("file.get", map[string]any{"chat": roChatID(roDM), "emoji": ":later:", "image": laterImage}); code != protocol.CodeNotSignedIn {
		t.Errorf("file.get of a picture never fetched, signed out: %q", code)
	}
	if n := len(fake.Paths()); n != asked {
		t.Errorf("%d file requests reached Roam after it signed the account out", n-asked)
	}
}

// Roam takes the socket but not the token: the account reads as signed
// out by the Network with its token kept, and a custom emoji's picture
// never fetched answers not_signed_in with nothing asked of Roam.
func TestRoamCustomEmojiAfterRoamRefusesTheToken(t *testing.T) {
	const asset = "00000000-0000-4000-8000-0000000e0011"
	r := newRoRun(t)
	fake := r.world.fake
	fake.Asset(asset, []byte("RIFF\x10\x00\x00\x00WEBPVP8 invented"))
	m3ts := r.world.history[roDM][2]["timestamp"].(int64)
	send := make(chan func(any), 4)
	fake.HandleStream("crpc_msg_GetChatMessagesAndSubscribe", func(id string, req json.RawMessage, s func(any)) {
		var b struct {
			ChatID string `json:"chatId"`
		}
		json.Unmarshal(req, &b)
		if b.ChatID == roDM {
			send <- s
		}
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	var stream func(any)
	select {
	case stream = <-send:
	case <-time.After(5 * time.Second):
		t.Fatal("no stream opened for the DM")
	}
	stream(map[string]any{"kind": "cresp_msg_GetChatMessagesAndSubscribe", "update": map[string]any{
		"kind": "ReactionUpdate",
		"reactions": []any{map[string]any{"chatId": roDM, "messageTimestamp": m3ts, "reactions": []any{
			map[string]any{"reactionData": map[string]any{"type": "emoji", "code": ":invented::" + asset + ":", "emojiText": ":invented:"},
				"reactors": []any{map[string]any{"addressId": roFriend}}},
		}}},
	}})
	var image any
	r.waitFor("the reaction with its picture", func() bool {
		rs, _ := r.message(roDM, "m-3")["reactions"].([]any)
		for _, x := range rs {
			if m := x.(map[string]any); m["emoji"] == ":invented:" {
				image = m["image"]
			}
		}
		return image != nil
	})

	fake.ConnectData = func(string) map[string]any {
		return map[string]any{"addressIds": []string{}, "confirmedEmails": []string{}}
	}
	fake.CloseAll(1001)
	r.waitFor("the account's state", func() bool {
		for _, a := range r.ok("accounts", map[string]any{})["accounts"].([]any) {
			if a.(map[string]any)["state"] == core.StateSignedOutByNetwork {
				return true
			}
		}
		return false
	})
	asked := len(fake.Paths())
	if _, code := r.call("file.get", map[string]any{"chat": roChatID(roDM), "emoji": ":invented:", "image": image}); code != protocol.CodeNotSignedIn {
		t.Errorf("file.get of a picture never fetched, after Roam refused the token: %q", code)
	}
	if n := len(fake.Paths()); n != asked {
		t.Errorf("%d file requests reached Roam after it refused the token", n-asked)
	}
}

// react takes a Roam custom emoji by its name, ":invented:", and sends it
// as Roam's app does: emojiText with the name and code with the picture's
// asset, from Roam's list of the account's custom emoji. A name the
// connector doesn't know, or a link, answers bad_request and sends
// nothing. unreact names one custom reaction among several and takes back
// only that one, with its code. file.get with no image gives a listed
// emoji's picture before any reaction has it, and hello says Roam takes
// custom emoji.
func TestRoamReactsWithACustomEmoji(t *testing.T) {
	const (
		invented = "00000000-0000-4000-8000-0000000e0011"
		other    = "00000000-0000-4000-8000-0000000e0012"
		unused   = "00000000-0000-4000-8000-0000000e0013"
	)
	webp := []byte("RIFF\x10\x00\x00\x00WEBPVP8 invented")
	r := newRoRun(t)
	fake := r.world.fake
	fake.Asset(unused, webp)
	fake.Handle("crpc_customEmoji_ListCustomEmoji", func(json.RawMessage) (any, error) {
		return map[string]any{"emoji": []any{
			map[string]any{"code": "invented", "fileId": invented},
			map[string]any{"code": "other", "fileId": other},
			map[string]any{"code": "unused", "fileId": unused},
		}}, nil
	})
	r.signIn()
	r.waitFor("the DM's history", func() bool { return len(r.messages(roDM)) == 2 })
	fake.WaitKind("crpc_customEmoji_ListCustomEmoji", 1, 5*time.Second)
	m3ts := r.world.history[roDM][2]["timestamp"].(int64)

	nets, _ := r.ok("hello", nil)["networks"].([]any)
	for _, n := range nets {
		if n := n.(map[string]any); n["id"] == "roam" && n["custom_emoji"] != true {
			t.Errorf("hello's roam entry: %v", n)
		}
	}

	for i, emoji := range []string{":invented-unknown:", "mxc://companion.local/0b54304e56454e544544", ":Invented:"} {
		key := "x-" + string(rune('1'+i))
		if _, code := r.call("react", map[string]any{"chat": roChatID(roDM), "key": key, "message": "m-3", "emoji": emoji}); code != protocol.CodeBadRequest {
			t.Errorf("react %q answered %q, want bad_request", emoji, code)
		}
	}
	if n := len(fake.Of("crpc_react_AddReaction")); n != 0 {
		t.Fatalf("%d refused reactions reached Roam", n)
	}

	for i, c := range []struct{ emoji, file string }{{":invented:", invented}, {":other:", other}} {
		res := r.ok("react", map[string]any{"chat": roChatID(roDM), "key": "c-" + string(rune('1'+i)), "message": "m-3", "emoji": c.emoji})
		if res["status"] != core.StatusDone {
			t.Fatalf("react %s: %v", c.emoji, res)
		}
		add := body(t, fake.WaitKind("crpc_react_AddReaction", i+1, 2*time.Second))
		if add["chatId"] != roDM || add["messageTimestamp"] != float64(m3ts) || add["emojiText"] != c.emoji || add["code"] != c.emoji+":"+c.file+":" {
			t.Errorf("the reaction with %s: %v", c.emoji, add)
		}
	}
	mine := func() map[string]bool {
		out := map[string]bool{}
		rs, _ := r.message(roDM, "m-3")["reactions"].([]any)
		for _, x := range rs {
			if m := x.(map[string]any); m["from_me"] == true {
				out[m["emoji"].(string)] = true
			}
		}
		return out
	}
	if got := mine(); !got[":invented:"] || !got[":other:"] {
		t.Errorf("the account's reactions: %v", got)
	}

	r.ok("unreact", map[string]any{"chat": roChatID(roDM), "key": "u-1", "message": "m-3", "emoji": ":invented:"})
	rm := body(t, fake.WaitKind("crpc_react_RemoveReaction", 1, 2*time.Second))
	if rm["emojiText"] != ":invented:" || rm["code"] != ":invented::"+invented+":" || rm["messageTimestamp"] != float64(m3ts) {
		t.Errorf("the removal: %v", rm)
	}
	if got := mine(); got[":invented:"] || !got[":other:"] {
		t.Errorf("the account's reactions after the removal: %v", got)
	}

	f := r.ok("file.get", map[string]any{"chat": roChatID(roDM), "emoji": ":unused:"})
	if img, _ := f["image"].(string); !strings.HasPrefix(img, "e") || f["mime"] != "image/webp" || f["size"] != float64(len(webp)) {
		t.Errorf("file.get of a listed emoji with no image: %v", f)
	}
	if _, code := r.call("file.get", map[string]any{"chat": roChatID(roDM), "emoji": ":invented-unknown:"}); code != protocol.CodeNoFile {
		t.Errorf("file.get of an unknown name: %q", code)
	}
}
