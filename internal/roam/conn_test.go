package roam_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
	"github.com/coordinationresearch/companion-bridges/internal/roam/roamtest"
)

const fixtureToken = "header.eyJhZGRyZXNzSWQiOiJmaXh0dXJlIn0.signature"

func options(fake *roamtest.Server, token string) roam.Options {
	return roam.Options{
		URL: fake.SocketURL(), Token: token, ClientGUID: "00000000-0000-4000-8000-0000000000c1",
		ClientDataJWT: "client-data-jwt-0", HTTPClient: fake.Client(), TimeZone: "UTC",
		PingInterval: 20 * time.Millisecond,
	}
}

// The socket opens as Roam's desktop app opens it: the token in the
// header, the client's identity in the query, and the server's connect
// frame read before anything else.
func TestDialSendsTheHeaderAndReadsConnect(t *testing.T) {
	fake := roamtest.New(t)
	conn, data, err := roam.Dial(context.Background(), options(fake, fixtureToken), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if len(data.AddressIDs) != 1 || data.AddressIDs[0] != roamtest.SelfAddress || data.ClientDataJWT != "client-data-jwt-1" || data.SessionJWT != "session-jwt-1" {
		t.Errorf("connect data %+v", data)
	}
	up := fake.Upgrades()[0]
	if got := up.Header.Get(roam.TokenHeader); got != fixtureToken {
		t.Errorf("token header %q", got)
	}
	want := map[string]string{
		"clientGuid": "00000000-0000-4000-8000-0000000000c1", "clientPlatform": "electron",
		"clientProtocolVersion": "402", "clientVersion": roam.DefaultClientVersion,
		"clientTimeZone": "UTC", "clientDataJwt": "client-data-jwt-0", "browserName": "Chrome", "clientOSName": "macOS",
	}
	for k, v := range want {
		if got := up.Query.Get(k); got != v {
			t.Errorf("query %s = %q, want %q", k, got, v)
		}
	}
	for _, k := range []string{"clientStartTime", "clientTime"} {
		if up.Query.Get(k) == "" {
			t.Errorf("query %s missing", k)
		}
	}
	if up.Query.Get("sessionJwt") != "" {
		t.Errorf("a session JWT went out before the server gave one")
	}
	// An anonymous socket sends no token.
	anon, _, err := roam.Dial(context.Background(), options(fake, ""), nil)
	if err != nil {
		t.Fatal(err)
	}
	anon.Close()
	if fake.Upgrades()[1].Header.Get(roam.TokenHeader) != "" {
		t.Errorf("the anonymous socket sent a token")
	}
}

// A call goes relayed to the backends with its kind first, and its answer
// comes back from inside the relay's response.
func TestCallRoundTrip(t *testing.T) {
	fake := roamtest.New(t)
	fake.Handle("crpc_add_GetAddresses", func(req json.RawMessage) (any, error) {
		return map[string]any{"addresses": []map[string]any{{"addressId": "a-1", "targetType": "email", "displayName": "Invented Person"}}}, nil
	})
	conn, _, err := roam.Dial(context.Background(), options(fake, fixtureToken), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	got, err := roam.API{RPC: conn}.GetAddresses(context.Background(), []string{"a-1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].DisplayName != "Invented Person" || got[0].TargetType != "email" {
		t.Errorf("addresses %+v", got)
	}
	body := string(fake.Of("crpc_add_GetAddresses")[0])
	if body != `{"kind":"crpc_add_GetAddresses","addressIds":["a-1"]}` {
		t.Errorf("request body %s", body)
	}
	// A request with no fields is its kind alone.
	if err := (roam.API{RPC: conn}).ConnectAnyWorld(context.Background()); err != nil {
		t.Fatal(err)
	}
	if body := string(fake.Of("crpc_mid_ConnectAnyWorld")[0]); body != `{"kind":"crpc_mid_ConnectAnyWorld"}` {
		t.Errorf("empty request %s", body)
	}
}

// A refusal carries the server's reason, and its error text leaves the
// server's own message out.
func TestCallRefusal(t *testing.T) {
	fake := roamtest.New(t)
	fake.Handle("crpc_msg_SendMessage", func(json.RawMessage) (any, error) { return nil, errors.New("chatDisabled") })
	conn, _, err := roam.Dial(context.Background(), options(fake, fixtureToken), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = roam.API{RPC: conn}.SendMessage(context.Background(), roam.Message{ChatID: "c", MessageID: "m", AddressID: "a"})
	var re *roam.RPCError
	if !errors.As(err, &re) || re.Reason != "chatDisabled" || re.Kind != "crpc_msg_SendMessage" || !re.Refused {
		t.Fatalf("error %v", err)
	}
	if strings.Contains(err.Error(), "refused (chatDisabled)") == false || strings.Contains(err.Error(), re.Message) && re.Message != "" && re.Message != "refused" {
		t.Errorf("error text %q", err.Error())
	}
}

// An error answer Roam didn't shape as its refusal, with no status, another
// status, or no error object, is an RPCError not known to be a refusal.
func TestUnshapedErrorAnswerIsNoRefusal(t *testing.T) {
	for name, resp := range map[string]roamtest.Raw{
		"no status":   {"error": map[string]any{"message": "refused", "origin": "server"}},
		"odd status":  {"status": "pending"},
		"no error":    {"status": "error"},
		"empty error": {"status": "error", "error": map[string]any{}},
		"bare origin": {"status": "error", "error": map[string]any{"origin": "server"}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := roamtest.New(t)
			fake.Handle("crpc_grp_LeaveGroup", func(json.RawMessage) (any, error) { return nil, resp })
			conn, _, err := roam.Dial(context.Background(), options(fake, fixtureToken), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_, err = roam.API{RPC: conn}.LeaveGroup(context.Background(), "g")
			var re *roam.RPCError
			if !errors.As(err, &re) || re.Refused {
				t.Errorf("error %v", err)
			}
		})
	}
}

// A throttle frame stops that kind of call until it runs out, without the
// call reaching the server.
func TestThrottleIsHonoured(t *testing.T) {
	fake := roamtest.New(t)
	conn, _, err := roam.Dial(context.Background(), options(fake, fixtureToken), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	api := roam.API{RPC: conn}
	// The reader takes frames in order: once the list's throttle shows,
	// the read mark's, sent first, has been taken too.
	fake.Send(map[string]any{"kind": "throttle", "expiresIn": 60, "innerKind": "cli_chat_UpdateReadThrough"})
	fake.Send(map[string]any{"kind": "throttle", "expiresIn": 60, "innerKind": "crpc_chat_ListInboxEntries"})
	deadline := time.Now().Add(2 * time.Second)
	var terr *roam.ThrottledError
	for {
		_, err = api.ListInboxEntries(context.Background(), roam.InboxRequest{ListMode: roam.ListModeChats, Limit: 25})
		if errors.As(err, &terr) || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !errors.As(err, &terr) || terr.Kind != "crpc_chat_ListInboxEntries" || time.Until(terr.Until) < 50*time.Second {
		t.Fatalf("throttled call answered %v", err)
	}
	sent := len(fake.Of("crpc_chat_ListInboxEntries"))
	if _, err := api.ListInboxEntries(context.Background(), roam.InboxRequest{ListMode: roam.ListModeChats, Limit: 25}); !errors.As(err, &terr) {
		t.Errorf("second call %v", err)
	}
	if got := len(fake.Of("crpc_chat_ListInboxEntries")); got != sent {
		t.Errorf("a throttled call reached the server")
	}
	if err := api.UpdateReadThrough(context.Background(), roam.UpdateReadThrough{ChatID: "c"}); !errors.As(err, &terr) {
		t.Errorf("throttled read mark %v", err)
	}
	// Other kinds still go.
	if err := api.ConnectAnyWorld(context.Background()); err != nil {
		t.Errorf("an unthrottled kind: %v", err)
	}
}

// Close codes 4002, 4003 and 1008 each end the socket with their own
// error, and the Client stops reconnecting after them, as Roam's app does.
func TestCloseCodesAreFatal(t *testing.T) {
	for _, tc := range []struct {
		code int
		want error
	}{
		{roam.CloseObsolete, roam.ErrProtocolUpdated},
		{roam.CloseThrottled, roam.ErrThrottledClosed},
		{roam.CloseBlocked, roam.ErrBlocked},
	} {
		t.Run(tc.want.Error(), func(t *testing.T) {
			fake := roamtest.New(t)
			h := &handler{}
			c := roam.NewClient(options(fake, fixtureToken), h)
			c.SetBackoff(func(int) time.Duration { return time.Millisecond })
			done := make(chan error, 1)
			go func() { done <- c.Run(context.Background()) }()
			fake.WaitFor(2*time.Second, "a socket", func() bool { return fake.Open() == 1 })
			fake.CloseAll(tc.code)
			select {
			case err := <-done:
				if !errors.Is(err, tc.want) {
					t.Errorf("Run ended with %v, want %v", err, tc.want)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("Run went on after a fatal close")
			}
			if n := len(fake.Upgrades()); n != 1 {
				t.Errorf("%d upgrades, want 1", n)
			}
			if !roam.Fatal(tc.want) {
				t.Errorf("Fatal(%v) is false", tc.want)
			}
		})
	}
	if !strings.Contains(roam.ErrProtocolUpdated.Error(), "Roam updated its protocol") {
		t.Errorf("4002's text %q", roam.ErrProtocolUpdated)
	}
}

// Any other close reconnects, with the JWTs the last connect gave.
func TestReconnectsWithTheServersJWTs(t *testing.T) {
	fake := roamtest.New(t)
	h := &handler{}
	c := roam.NewClient(options(fake, fixtureToken), h)
	c.SetBackoff(func(int) time.Duration { return time.Millisecond })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	fake.WaitFor(2*time.Second, "a socket", func() bool { return fake.Open() == 1 })
	fake.CloseAll(1011)
	fake.WaitFor(3*time.Second, "a second socket", func() bool { return len(fake.Upgrades()) == 2 && fake.Open() == 1 })
	h.wait(t, 2)
	up := fake.Upgrades()[1]
	if up.Query.Get("clientDataJwt") != "client-data-jwt-1" || up.Query.Get("sessionJwt") != "session-jwt-1" {
		t.Errorf("second socket's query %v", up.Query)
	}
	if h.disconnects() != 1 {
		t.Errorf("%d disconnects", h.disconnects())
	}
	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run ended with %v", err)
	}
}

// An upgrade the server refuses with 401 is a refusal a retry cannot fix.
func TestRefusedUpgradeIsUnauthorized(t *testing.T) {
	fake := roamtest.New(t)
	fake.RejectUpgrades(1)
	_, _, err := roam.Dial(context.Background(), options(fake, fixtureToken), nil)
	if !errors.Is(err, roam.ErrUnauthorized) || !roam.Fatal(err) {
		t.Fatalf("refused upgrade %v", err)
	}
}

// The client pings on its interval, and the server's pushes reach the
// handler by kind.
func TestPingsAndPushes(t *testing.T) {
	fake := roamtest.New(t)
	var mu sync.Mutex
	var kinds []string
	conn, _, err := roam.Dial(context.Background(), options(fake, fixtureToken), func(kind string, payload json.RawMessage) {
		mu.Lock()
		kinds = append(kinds, kind)
		mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fake.WaitFor(2*time.Second, "two pings", func() bool { return len(fake.Of("ping")) >= 2 })
	fake.Notify(1, map[string]any{"kind": "srv_not_ChatMessage"})
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(kinds)
		mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(kinds) != 1 || kinds[0] != "srv_not_PushMessage" {
		t.Errorf("pushes %v", kinds)
	}
	select {
	case <-conn.Done():
		t.Errorf("the socket closed: %v", conn.Err())
	default:
	}
}

// A streaming call goes relayed as a stream, and each update comes back in
// order.
func TestStream(t *testing.T) {
	fake := roamtest.New(t)
	fake.HandleStream("crpc_msg_GetChatMessagesAndSubscribe", func(id string, req json.RawMessage, send func(any)) {
		send(map[string]any{"kind": "cresp_msg_GetChatMessagesAndSubscribe", "update": map[string]any{"kind": "FirstPage", "messages": []any{}, "reactions": []any{}}})
		send(map[string]any{"kind": "cresp_msg_GetChatMessagesAndSubscribe", "update": map[string]any{"kind": "TypingIndicatorUpdate",
			"typingIndicators": []map[string]any{{"addressId": "a-2", "timestamp": 1700000000000, "displayName": "Invented"}}}})
	})
	conn, _, err := roam.Dial(context.Background(), options(fake, fixtureToken), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	s, err := roam.API{RPC: conn}.Subscribe(context.Background(), "chat-1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var got []string
	for len(got) < 2 {
		raw, err := s.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		up, err := roam.DecodeSubscribeUpdate(raw)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, up.Kind)
		if up.Kind == "TypingIndicatorUpdate" && (len(up.TypingIndicators) != 1 || up.TypingIndicators[0].AddressID != "a-2") {
			t.Errorf("typing %+v", up.TypingIndicators)
		}
	}
	if got[0] != "FirstPage" || got[1] != "TypingIndicatorUpdate" {
		t.Errorf("updates %v", got)
	}
	var req map[string]any
	json.Unmarshal(fake.Of("crpc_msg_GetChatMessagesAndSubscribe")[0], &req)
	if req["streaming"] != true || req["chatId"] != "chat-1" || req["subscribeReactions"] != true || req["subscribeTypingIndicators"] != true {
		t.Errorf("subscribe request %v", req)
	}
	s.Close()
}

// A read mark goes as a client message inside cli_mid_ClientChatMessage.
func TestReadMarkShape(t *testing.T) {
	fake := roamtest.New(t)
	conn, _, err := roam.Dial(context.Background(), options(fake, fixtureToken), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = roam.API{RPC: conn}.UpdateReadThrough(context.Background(), roam.UpdateReadThrough{ChatID: "chat-1", ClientReadThrough: 1700000000000001, AddressIDs: []string{"a-1"}})
	if err != nil {
		t.Fatal(err)
	}
	body := fake.WaitKind("cli_chat_UpdateReadThrough", 1, 2*time.Second)
	if string(body) != `{"kind":"cli_chat_UpdateReadThrough","chatId":"chat-1","clientReadThrough":1700000000000001,"addressIds":["a-1"]}` {
		t.Errorf("read mark %s", body)
	}
}

// A file goes to the tus server: a creation request, then the bytes.
func TestUpload(t *testing.T) {
	fake := roamtest.New(t)
	data := []byte("invented file")
	if err := roam.Upload(context.Background(), fake.Client(), fake.UploadURL(), "upload-token", bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if got := fake.Uploaded()["upload-1"]; string(got) != string(data) {
		t.Errorf("uploaded %q", got)
	}
	if p := fake.Paths(); len(p) != 2 || p[0] != "POST /files" || p[1] != "PATCH /files/upload-1" {
		t.Errorf("requests %v", p)
	}
}

// Time ranges read both edges and times.
func TestRangeEnd(t *testing.T) {
	var r roam.GetChatMessagesResponse
	if err := json.Unmarshal([]byte(`{"timestampRange":{"start":"first","end":1700000000000001}}`), &r); err != nil {
		t.Fatal(err)
	}
	if !r.ReachedFirst() || r.TimestampRange.End.At != 1700000000000001 {
		t.Errorf("range %+v", r.TimestampRange)
	}
}

type handler struct {
	mu   sync.Mutex
	conn int
	disc int
}

func (h *handler) Connected(context.Context, *roam.ConnectData) {
	h.mu.Lock()
	h.conn++
	h.mu.Unlock()
}
func (h *handler) Disconnected(error) {
	h.mu.Lock()
	h.disc++
	h.mu.Unlock()
}
func (h *handler) Push(string, json.RawMessage) {}
func (h *handler) disconnects() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.disc
}
func (h *handler) wait(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		h.mu.Lock()
		got := h.conn
		h.mu.Unlock()
		if got >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d connects, want %d", got, n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The account's token goes only to the host it was meant for: a download
// that Roam redirects to another host follows the redirect without it.
func TestTokenStaysOffRedirects(t *testing.T) {
	fake := roamtest.New(t)
	fake.Asset("asset-1", []byte("invented file"))
	fake.RedirectAssets(fake.ElsewhereURL())
	resp, err := roam.Download(context.Background(), fake.Client(), roam.AssetURL(fake.WebURL(), "asset-1", "f.txt"), fixtureToken)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	away := fake.Elsewhere()
	if len(away) != 1 {
		t.Fatalf("the other host saw %d requests, want 1", len(away))
	}
	if away[0].Header.Get(roam.TokenHeader) != "" {
		t.Errorf("the download reached the other host with the token")
	}
}

// A socket upgrade that Roam redirects to another host is refused before
// it goes: its query carries the client's JWTs, which a redirect keeps.
func TestSocketRefusesRedirectElsewhere(t *testing.T) {
	fake := roamtest.New(t)
	fake.RedirectSocket(fake.ElsewhereURL())
	opts := options(fake, fixtureToken)
	opts.SessionJWT = "session-jwt-0"
	if _, _, err := roam.Dial(context.Background(), opts, nil); err == nil {
		t.Fatal("a socket opened on a host that is not a socket")
	}
	if away := fake.Elsewhere(); len(away) != 0 {
		t.Errorf("the other host received %d requests", len(away))
	}
}

// A tus Location on another origin, another host or a scheme other than
// the upload server's own, gets neither the file nor the upload token.
func TestUploadStaysOnTheUploadHost(t *testing.T) {
	fake := roamtest.New(t)
	fake.UploadLocation(fake.ElsewhereURL() + "/files/upload-1")
	data := []byte("invented file")
	if err := roam.Upload(context.Background(), fake.Client(), fake.UploadURL(), "upload-token", bytes.NewReader(data), int64(len(data))); err == nil {
		t.Errorf("an upload to another host went through")
	}
	if away := fake.Elsewhere(); len(away) != 0 {
		t.Errorf("the other host received %d requests", len(away))
	}
}

// A tus request that the upload server redirects to another host is
// refused before it goes, the creation and the PATCH with the file alike.
func TestUploadRefusesRedirectElsewhere(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPatch} {
		t.Run(method, func(t *testing.T) {
			fake := roamtest.New(t)
			fake.RedirectUploads(method, fake.ElsewhereURL())
			data := []byte("invented file")
			if err := roam.Upload(context.Background(), fake.Client(), fake.UploadURL(), "upload-token", bytes.NewReader(data), int64(len(data))); err == nil {
				t.Errorf("an upload redirected to another host went through")
			}
			if away := fake.Elsewhere(); len(away) != 0 {
				t.Errorf("the other host received %d requests, %d bytes in the first", len(away), away[0].Bytes)
			}
		})
	}
}

// A stream whose reader falls too far behind ends, and Roam is told to
// stop sending it.
func TestOverflowedStreamIsCancelled(t *testing.T) {
	fake := roamtest.New(t)
	ids := make(chan string, 1)
	fake.HandleStream("crpc_msg_GetChatMessagesAndSubscribe", func(id string, req json.RawMessage, send func(any)) {
		ids <- id
		for i := 0; i < 400; i++ {
			send(map[string]any{"kind": "cresp_msg_GetChatMessagesAndSubscribe", "update": map[string]any{"kind": "TypingIndicatorUpdate"}})
		}
	})
	conn, _, err := roam.Dial(context.Background(), options(fake, fixtureToken), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	s, err := roam.API{RPC: conn}.Subscribe(context.Background(), "chat-1")
	if err != nil {
		t.Fatal(err)
	}
	id := <-ids
	want, _ := json.Marshal(id)
	fake.WaitFor(2*time.Second, "the stream's cancel", func() bool {
		for _, c := range fake.Of("cancel streamingRpc") {
			if string(c) == string(want) {
				return true
			}
		}
		return false
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		if _, err := s.Next(ctx); err != nil {
			if !errors.Is(err, roam.ErrStreamOverflow) {
				t.Errorf("the stream ended with %v", err)
			}
			break
		}
	}
}

// A peer that stops reading makes writes block. The heartbeat's write
// gives up, and the socket closes, so the client reconnects; it does not
// wait for a call's own deadline.
func TestStalledPeerClosesTheSocket(t *testing.T) {
	fake := roamtest.New(t)
	opts := options(fake, fixtureToken)
	opts.CallTimeout = time.Minute
	conn, _, err := roam.Dial(context.Background(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fake.Stall()
	// A call big enough to fill the socket's buffers holds the writer.
	big := strings.Repeat("x", 48<<20)
	go roam.API{RPC: conn}.SendMessage(context.Background(), roam.Message{ChatID: "c", MessageID: "m", AddressID: "a", Content: roam.Content{ContentType: "text", Text: big}})
	select {
	case <-conn.Done():
		if !errors.Is(conn.Err(), roam.ErrPongTimeout) {
			t.Errorf("the socket closed with %v", conn.Err())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the socket stayed open on a stalled peer")
	}
}
