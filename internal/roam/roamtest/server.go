// Package roamtest is a fake of Roam's servers for tests: the messaging
// socket, the tus upload server and asset downloads, on one httptest
// server. It answers relayed calls by kind with handlers a test sets,
// records every request, and pushes or closes on demand. Nothing in it
// reaches ro.am.
package roamtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Handler answers one relayed call: its inner response (its kind is added
// as "cresp_..."), or an error, which the fake answers as the server's
// refusal with that text as its reason.
type Handler func(req json.RawMessage) (any, error)

// Raw is an error a Handler gives to answer with this response object
// whole, as the relay's "response", in place of a success or a refusal.
type Raw map[string]any

func (Raw) Error() string { return "raw answer" }

// StreamHandler answers a streaming call. send sends one update; the
// stream stays open until the client cancels it or the socket closes.
type StreamHandler func(id string, req json.RawMessage, send func(update any))

// Seen is one request the fake received. A cancel is "cancel rpc" or
// "cancel streamingRpc", its Body the request ID as a JSON string.
type Seen struct {
	Kind string
	Body json.RawMessage
	// Notify marks a fire-and-forget client message.
	Notify bool
}

// Upgrade is one socket's opening request.
type Upgrade struct {
	Header http.Header
	Query  url.Values
}

// Server is the fake.
type Server struct {
	t   testing.TB
	srv *httptest.Server

	mu       sync.Mutex
	handlers map[string]Handler
	streams  map[string]StreamHandler
	conns    []*websocket.Conn
	seen     []Seen
	upgrades []Upgrade
	changed  chan struct{}
	uploads  map[string][]byte
	assets   map[string][]byte
	reject   int
	paths    []string

	elsewhere *httptest.Server
	away      []Away
	assetsTo  string
	socketTo  string
	uploadsTo string
	tusTo     map[string]string
	stall     chan struct{}
	closed    chan struct{}

	// ConnectData is the connect frame's data for a socket opened with
	// the token header, or nil for the default: one address, one email.
	ConnectData func(token string) map[string]any
}

// Fixture IDs the default connect frame names.
const (
	SelfAddress = "00000000-0000-4000-8000-00000000a001"
	SelfEmail   = "owner@example.invalid"
)

// New starts the fake. It closes with the test.
func New(t testing.TB) *Server {
	s := &Server{t: t, handlers: map[string]Handler{}, streams: map[string]StreamHandler{}, changed: make(chan struct{}, 1),
		closed:  make(chan struct{}),
		uploads: map[string][]byte{}, assets: map[string][]byte{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/messaging", s.socket)
	mux.HandleFunc("/files/", s.tus)
	mux.HandleFunc("/files", s.tus)
	mux.HandleFunc("/assets/", s.asset)
	mux.HandleFunc("/signed/", s.signed)
	s.srv = httptest.NewServer(mux)
	s.elsewhere = httptest.NewServer(http.HandlerFunc(s.awayHandler))
	t.Cleanup(s.Close)
	return s
}

// Away is one request to the other host, which stands for anyone who is
// not Roam: a CDN a redirect names, or a host a tus Location names.
type Away struct {
	Method, Path string
	Header       http.Header
	Bytes        int
}

// ElsewhereURL is the other host's address.
func (s *Server) ElsewhereURL() string { return s.elsewhere.URL }

// Elsewhere lists the requests the other host received.
func (s *Server) Elsewhere() []Away {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Away(nil), s.away...)
}

func (s *Server) awayHandler(w http.ResponseWriter, r *http.Request) {
	n := 0
	b := make([]byte, 32<<10)
	for r.Body != nil {
		k, err := r.Body.Read(b)
		n += k
		if err != nil {
			break
		}
	}
	s.mu.Lock()
	s.away = append(s.away, Away{Method: r.Method, Path: r.URL.Path, Header: r.Header.Clone(), Bytes: n})
	s.mu.Unlock()
	s.note()
	switch r.Method {
	case http.MethodPatch:
		w.WriteHeader(http.StatusNoContent)
	default:
		w.Write([]byte("elsewhere"))
	}
}

// RedirectAssets sends every asset download to base plus the same path,
// with a 302.
func (s *Server) RedirectAssets(base string) {
	s.mu.Lock()
	s.assetsTo = base
	s.mu.Unlock()
}

// RedirectSocket answers every socket upgrade with a 307 to base plus the
// same path and query.
func (s *Server) RedirectSocket(base string) {
	s.mu.Lock()
	s.socketTo = base
	s.mu.Unlock()
}

// UploadLocation makes the tus server's creation answer name loc, an
// absolute link, in place of its own upload.
func (s *Server) UploadLocation(loc string) {
	s.mu.Lock()
	s.uploadsTo = loc
	s.mu.Unlock()
}

// RedirectUploads answers every tus request of one method, POST or
// PATCH, with a 307 to base plus the same path, which keeps the method
// and the body.
func (s *Server) RedirectUploads(method, base string) {
	s.mu.Lock()
	if s.tusTo == nil {
		s.tusTo = map[string]string{}
	}
	s.tusTo[method] = base
	s.mu.Unlock()
}

// SocketURL is the messaging socket's address.
func (s *Server) SocketURL() string {
	return "ws" + strings.TrimPrefix(s.srv.URL, "http") + "/messaging"
}

// WebURL is the web host's address, for asset downloads.
func (s *Server) WebURL() string { return s.srv.URL }

// UploadURL is the tus server's address.
func (s *Server) UploadURL() string { return s.srv.URL + "/files" }

// Client is an HTTP client for the fake.
func (s *Server) Client() *http.Client { return s.srv.Client() }

func (s *Server) Close() {
	s.mu.Lock()
	conns := s.conns
	s.conns = nil
	select {
	case <-s.closed:
	default:
		close(s.closed)
	}
	s.mu.Unlock()
	for _, c := range conns {
		c.Close(websocket.StatusGoingAway, "")
	}
	s.srv.Close()
	s.elsewhere.Close()
}

// Handle sets the answer to one call kind, such as crpc_add_GetAddresses.
func (s *Server) Handle(kind string, h Handler) {
	s.mu.Lock()
	s.handlers[kind] = h
	s.mu.Unlock()
}

// HandleStream sets the answer to one streaming kind.
func (s *Server) HandleStream(kind string, h StreamHandler) {
	s.mu.Lock()
	s.streams[kind] = h
	s.mu.Unlock()
}

// RejectUpgrades refuses the next n socket upgrades with 401.
func (s *Server) RejectUpgrades(n int) {
	s.mu.Lock()
	s.reject = n
	s.mu.Unlock()
}

// Stall stops reading every socket, as a peer that hangs does: the
// client's writes back up until they block.
func (s *Server) Stall() {
	s.mu.Lock()
	if s.stall == nil {
		s.stall = make(chan struct{})
	}
	s.mu.Unlock()
}

func (s *Server) stalled() {
	s.mu.Lock()
	st := s.stall
	s.mu.Unlock()
	if st != nil {
		<-s.closed
	}
}

// Asset sets the bytes an asset download gives.
func (s *Server) Asset(assetID string, data []byte) {
	s.mu.Lock()
	s.assets[assetID] = data
	s.mu.Unlock()
}

func (s *Server) note() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *Server) socket(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.upgrades = append(s.upgrades, Upgrade{Header: r.Header.Clone(), Query: r.URL.Query()})
	reject := s.reject > 0
	if reject {
		s.reject--
	}
	to := s.socketTo
	s.mu.Unlock()
	s.note()
	if to != "" {
		http.Redirect(w, r, to+r.URL.RequestURI(), http.StatusTemporaryRedirect)
		return
	}
	if reject {
		http.Error(w, "no", http.StatusUnauthorized)
		return
	}
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	ws.SetReadLimit(64 << 20)
	token := r.Header.Get("Roam-Address-Email-Tokens")
	data := map[string]any{"clientDataJwt": "client-data-jwt-1", "sessionJwt": "session-jwt-1", "addressIds": []string{}, "confirmedEmails": []string{}}
	if token != "" {
		data["addressIds"] = []string{SelfAddress}
		data["confirmedEmails"] = []string{SelfEmail}
	}
	if s.ConnectData != nil {
		data = s.ConnectData(token)
	}
	s.mu.Lock()
	s.conns = append(s.conns, ws)
	s.mu.Unlock()
	ctx := context.Background()
	s.write(ws, map[string]any{"kind": "connect", "connectionId": "conn-1", "data": data})
	for {
		s.stalled()
		_, raw, err := ws.Read(ctx)
		if err != nil {
			s.mu.Lock()
			for i, c := range s.conns {
				if c == ws {
					s.conns = append(s.conns[:i], s.conns[i+1:]...)
					break
				}
			}
			s.mu.Unlock()
			s.note()
			return
		}
		s.frame(ws, raw)
	}
}

func (s *Server) write(ws *websocket.Conn, v any) {
	b, _ := json.Marshal(v)
	ws.Write(context.Background(), websocket.MessageText, b)
}

type inner struct {
	Kind    string          `json:"kind"`
	ID      string          `json:"id"`
	Request json.RawMessage `json:"request"`
	Message json.RawMessage `json:"message"`
}

func (s *Server) frame(ws *websocket.Conn, raw []byte) {
	var f struct {
		Kind    string          `json:"kind"`
		Payload json.RawMessage `json:"payload"`
	}
	if json.Unmarshal(raw, &f) != nil {
		s.t.Errorf("roamtest: a frame that is not JSON")
		return
	}
	switch f.Kind {
	case "ping":
		s.mu.Lock()
		s.seen = append(s.seen, Seen{Kind: "ping"})
		s.mu.Unlock()
		s.write(ws, map[string]any{"kind": "pong"})
	case "pong":
	case "rpc", "streamingRpc":
		var p inner
		json.Unmarshal(f.Payload, &p)
		if p.Kind == "cancel" {
			var c struct {
				RequestID string `json:"requestId"`
			}
			json.Unmarshal(f.Payload, &c)
			b, _ := json.Marshal(c.RequestID)
			s.mu.Lock()
			s.seen = append(s.seen, Seen{Kind: "cancel " + f.Kind, Body: b})
			s.mu.Unlock()
			s.note()
			return
		}
		if p.Kind != "request" {
			return
		}
		var relay inner
		json.Unmarshal(p.Request, &relay)
		want := "rpc_mid_RelayRequestToBackend"
		if f.Kind == "streamingRpc" {
			want = "rpc_mid_RelayStreamingRequestToBackend"
		}
		if relay.Kind != want {
			s.t.Errorf("roamtest: %s relayed as %q", f.Kind, relay.Kind)
			return
		}
		var call inner
		json.Unmarshal(relay.Request, &call)
		s.mu.Lock()
		s.seen = append(s.seen, Seen{Kind: call.Kind, Body: relay.Request})
		h, sh := s.handlers[call.Kind], s.streams[call.Kind]
		s.mu.Unlock()
		s.note()
		if f.Kind == "streamingRpc" {
			if sh != nil {
				go sh(p.ID, relay.Request, func(update any) {
					s.write(ws, map[string]any{"kind": "streamingRpc", "payload": map[string]any{
						"requestIds": []string{p.ID},
						"response": map[string]any{"kind": "message", "message": map[string]any{
							"kind": "resp_mid_RelayStreamingRequestToBackend", "response": update}},
					}})
				})
			}
			return
		}
		go s.answer(ws, p.ID, call.Kind, relay.Request, h)
	case "message":
		var p inner
		json.Unmarshal(f.Payload, &p)
		var msg inner
		json.Unmarshal(p.Message, &msg)
		s.mu.Lock()
		s.seen = append(s.seen, Seen{Kind: msg.Kind, Body: p.Message, Notify: true})
		s.mu.Unlock()
		s.note()
	}
}

func (s *Server) answer(ws *websocket.Conn, id, kind string, req json.RawMessage, h Handler) {
	var out any = map[string]any{}
	var err error
	if h != nil {
		out, err = h(req)
	}
	var raw Raw
	if errors.As(err, &raw) {
		s.write(ws, map[string]any{"kind": "rpc", "payload": map[string]any{"requestId": id, "response": map[string]any(raw)}})
		return
	}
	if err != nil {
		s.write(ws, map[string]any{"kind": "rpc", "payload": map[string]any{"requestId": id, "response": map[string]any{
			"status": "error", "error": map[string]any{"message": "refused", "origin": "server", "metadata": map[string]any{"reason": err.Error()}},
		}}})
		return
	}
	b, _ := json.Marshal(out)
	var obj map[string]any
	json.Unmarshal(b, &obj)
	if obj == nil {
		obj = map[string]any{}
	}
	obj["kind"] = "cresp_" + strings.TrimPrefix(kind, "crpc_")
	s.write(ws, map[string]any{"kind": "rpc", "payload": map[string]any{"requestId": id, "response": map[string]any{
		"status": "success", "result": map[string]any{"kind": "resp_mid_RelayRequestToBackend", "response": obj},
	}}})
}

// Send writes one raw frame to every open socket.
func (s *Server) Send(frame any) {
	s.mu.Lock()
	conns := append([]*websocket.Conn(nil), s.conns...)
	s.mu.Unlock()
	for _, c := range conns {
		s.write(c, frame)
	}
}

// Push sends one server message: {"kind":"message","payload":payload}.
func (s *Server) Push(payload any) { s.Send(map[string]any{"kind": "message", "payload": payload}) }

// Notify pushes one account-wide event inside srv_not_PushMessage.
func (s *Server) Notify(seq int64, payload any) {
	p := map[string]any{"kind": "srv_not_PushMessage", "pushId": fmt.Sprintf("push-%d", seq), "payload": payload}
	if seq > 0 {
		p["sequence"] = map[string]any{"clientUuid": "client-1", "mailboxId": "mailbox-1", "sequence": seq}
	}
	s.Push(p)
}

// CloseAll closes every open socket with code.
func (s *Server) CloseAll(code int) {
	s.mu.Lock()
	conns := s.conns
	s.conns = nil
	s.mu.Unlock()
	for _, c := range conns {
		c.Close(websocket.StatusCode(code), "")
	}
}

// Seen lists every request so far.
func (s *Server) Seen() []Seen {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Seen(nil), s.seen...)
}

// Of lists the bodies of every request of one kind.
func (s *Server) Of(kind string) []json.RawMessage {
	var out []json.RawMessage
	for _, r := range s.Seen() {
		if r.Kind == kind {
			out = append(out, r.Body)
		}
	}
	return out
}

// Upgrades lists every socket's opening request.
func (s *Server) Upgrades() []Upgrade {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Upgrade(nil), s.upgrades...)
}

// Open counts the sockets open now.
func (s *Server) Open() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// Paths lists the HTTP requests other than the socket, as "METHOD path".
func (s *Server) Paths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.paths...)
}

// Uploaded is what the tus server received, by upload ID.
func (s *Server) Uploaded() map[string][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string][]byte{}
	for k, v := range s.uploads {
		out[k] = v
	}
	return out
}

// WaitFor waits until cond holds, checking after each change, and fails
// the test after timeout.
func (s *Server) WaitFor(timeout time.Duration, what string, cond func() bool) {
	s.t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			s.t.Fatalf("roamtest: timed out waiting for %s", what)
		}
		select {
		case <-s.changed:
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// WaitKind waits for the nth request of a kind (n from 1) and gives it.
func (s *Server) WaitKind(kind string, n int, timeout time.Duration) json.RawMessage {
	s.t.Helper()
	var got []json.RawMessage
	s.WaitFor(timeout, kind, func() bool { got = s.Of(kind); return len(got) >= n })
	return got[n-1]
}

func (s *Server) tus(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.paths = append(s.paths, r.Method+" "+r.URL.Path)
	to := s.tusTo[r.Method]
	s.mu.Unlock()
	s.note()
	if to != "" {
		http.Redirect(w, r, to+r.URL.Path, http.StatusTemporaryRedirect)
		return
	}
	if r.Header.Get("Tus-Resumable") != "1.0.0" || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		http.Error(w, "bad tus request", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodPost:
		s.mu.Lock()
		loc := s.uploadsTo
		s.mu.Unlock()
		if loc == "" {
			loc = "/files/upload-1"
		}
		w.Header().Set("Location", loc)
		w.WriteHeader(http.StatusCreated)
	case http.MethodPatch:
		if r.Header.Get("Upload-Offset") != "0" || r.Header.Get("Content-Type") != "application/offset+octet-stream" {
			http.Error(w, "bad patch", http.StatusBadRequest)
			return
		}
		buf := new(strings.Builder)
		b := make([]byte, 32<<10)
		for {
			n, err := r.Body.Read(b)
			buf.Write(b[:n])
			if err != nil {
				break
			}
		}
		s.mu.Lock()
		s.uploads[strings.TrimPrefix(r.URL.Path, "/files/")] = []byte(buf.String())
		s.mu.Unlock()
		s.note()
		w.Header().Set("Upload-Offset", fmt.Sprint(buf.Len()))
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "no", http.StatusMethodNotAllowed)
	}
}

// SignedURL is a signed link to an asset's file, as crpc_asset_GetFileUrl
// gives one: it needs no token, and Paths notes a request that sent one.
func (s *Server) SignedURL(assetID string) string { return s.srv.URL + "/signed/" + assetID }

func (s *Server) signed(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/signed/")
	s.mu.Lock()
	note := r.Method + " " + r.URL.Path
	if r.Header.Get("Roam-Address-Email-Tokens") != "" {
		note += " with token"
	}
	s.paths = append(s.paths, note)
	data, ok := s.assets[id]
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(data)
}

func (s *Server) asset(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/assets/"), "/")
	s.mu.Lock()
	s.paths = append(s.paths, r.Method+" "+r.URL.Path)
	data, ok := s.assets[parts[0]]
	to := s.assetsTo
	s.mu.Unlock()
	if to != "" {
		http.Redirect(w, r, to+r.URL.Path, http.StatusFound)
		return
	}
	if !ok || r.Header.Get("Roam-Address-Email-Tokens") == "" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(data)
}
