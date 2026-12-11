// Package roam speaks Roam's private client protocol: the JSON messaging
// socket at wss://ro.am/messaging that Roam's desktop app uses for chat,
// with its unary and streaming calls, server pushes, pings and throttles.
//
// Nothing here logs a token, message text, a name or an email. The debug
// log gets kinds, counts and close codes only.
package roam

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/rs/zerolog"
)

// Defaults from Roam's desktop app, 242.0.0-beta001.
const (
	DefaultURL             = "wss://ro.am/messaging"
	DefaultClientVersion   = "242.0.0-beta001"
	DefaultProtocolVersion = 402
	DefaultPingInterval    = 5 * time.Second
	DefaultCallTimeout     = 20 * time.Second
	connectTimeout         = 12 * time.Second
	readLimit              = 64 << 20
	streamBuffer           = 256
)

// TokenHeader carries the account's JWT on the socket's upgrade, as Roam's
// Electron main process adds it.
const TokenHeader = "Roam-Address-Email-Tokens"

// Options say how to open the socket.
type Options struct {
	// URL is the socket's address, DefaultURL when empty.
	URL string
	// Token is the account's JWT. Empty opens an anonymous socket, which
	// sign-in uses.
	Token string
	// ClientGUID is this client's persistent ID, one per account.
	ClientGUID    string
	ClientDataJWT string
	SessionJWT    string
	// StartTime is when this client started; the server sees it.
	StartTime time.Time
	TimeZone  string
	// HTTPClient makes the upgrade request. Nil is http.DefaultClient.
	HTTPClient *http.Client
	// PingInterval is DefaultPingInterval when zero.
	PingInterval time.Duration
	// CallTimeout bounds a call whose context has no deadline.
	CallTimeout time.Duration
	Log         zerolog.Logger
}

func (o Options) socketURL() (string, error) {
	base := o.URL
	if base == "" {
		base = DefaultURL
	}
	u, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	start := o.StartTime
	if start.IsZero() {
		start = time.Now()
	}
	tz := o.TimeZone
	if tz == "" {
		tz = time.Local.String()
		if tz == "Local" {
			tz = "UTC"
		}
	}
	q := u.Query()
	q.Set("browserName", "Chrome")
	q.Set("clientGuid", o.ClientGUID)
	q.Set("clientOSName", "macOS")
	q.Set("clientPlatform", "electron")
	q.Set("clientProtocolVersion", strconv.Itoa(DefaultProtocolVersion))
	q.Set("clientStartTime", strconv.FormatInt(start.UnixMilli(), 10))
	q.Set("clientTime", strconv.FormatInt(time.Now().UnixMilli(), 10))
	q.Set("clientTimeZone", tz)
	q.Set("clientVersion", DefaultClientVersion)
	if o.ClientDataJWT != "" {
		q.Set("clientDataJwt", o.ClientDataJWT)
	}
	if o.SessionJWT != "" {
		q.Set("sessionJwt", o.SessionJWT)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// ConnectData is the server's first frame: who the socket is signed in as.
type ConnectData struct {
	ConnectionID    string   `json:"-"`
	AddressIDs      []string `json:"addressIds"`
	ConfirmedEmails []string `json:"confirmedEmails"`
	ClientDataJWT   string   `json:"clientDataJwt,omitempty"`
	SessionJWT      string   `json:"sessionJwt,omitempty"`
	ChatOnlyAccess  bool     `json:"chatOnlyAccess,omitempty"`
}

// frame is the outer envelope of every socket message.
type frame struct {
	Kind         string          `json:"kind"`
	ConnectionID string          `json:"connectionId,omitempty"`
	Data         json.RawMessage `json:"data,omitempty"`
	Payload      json.RawMessage `json:"payload,omitempty"`
	ExpiresIn    float64         `json:"expiresIn,omitempty"`
	InnerKind    string          `json:"innerKind,omitempty"`
}

type rpcAnswer struct {
	RequestID string `json:"requestId"`
	Response  struct {
		Status string `json:"status"`
		Result struct {
			Kind     string          `json:"kind"`
			Response json.RawMessage `json:"response"`
		} `json:"result"`
		Error *struct {
			Message  string `json:"message"`
			Origin   string `json:"origin"`
			Metadata struct {
				Reason string `json:"reason"`
			} `json:"metadata"`
		} `json:"error"`
	} `json:"response"`
}

type streamFrame struct {
	RequestIDs []string `json:"requestIds"`
	RequestID  string   `json:"requestId"`
	Response   struct {
		Kind    string `json:"kind"`
		Message struct {
			Kind     string          `json:"kind"`
			Response json.RawMessage `json:"response"`
		} `json:"message"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	} `json:"response"`
}

type pushFrame struct {
	Kind string `json:"kind"`
}

type result struct {
	raw json.RawMessage
	err error
}

type pending struct {
	kind string
	ch   chan result
}

// Conn is one open socket. It does not reconnect; Client does.
type Conn struct {
	ws    *websocket.Conn
	opts  Options
	log   zerolog.Logger
	onMsg func(kind string, payload json.RawMessage)

	mu       sync.Mutex
	pending  map[string]*pending
	streams  map[string]*Stream
	throttle map[string]time.Time
	missed   int
	err      error
	done     chan struct{}
	once     sync.Once
}

// Dial opens a socket and waits for the server's connect frame. onPush
// receives each server message's payload kind and the payload whole; it
// runs on the socket's reader, so it must not block.
func Dial(ctx context.Context, opts Options, onPush func(kind string, payload json.RawMessage)) (*Conn, *ConnectData, error) {
	addr, err := opts.socketURL()
	if err != nil {
		return nil, nil, err
	}
	header := http.Header{}
	if opts.Token != "" {
		header.Set(TokenHeader, opts.Token)
	}
	dialCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	ws, resp, err := websocket.Dial(dialCtx, addr, &websocket.DialOptions{HTTPHeader: header, HTTPClient: sameOrigin(opts.HTTPClient)})
	if err != nil {
		if resp != nil && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
			return nil, nil, ErrUnauthorized
		}
		return nil, nil, fmt.Errorf("roam: the socket did not open: %w", stripURL(err))
	}
	ws.SetReadLimit(readLimit)
	c := &Conn{
		ws: ws, opts: opts, log: opts.Log, onMsg: onPush,
		pending: map[string]*pending{}, streams: map[string]*Stream{}, throttle: map[string]time.Time{},
		done: make(chan struct{}),
	}
	data, err := c.awaitConnect(dialCtx)
	if err != nil {
		c.shut(CloseNormal, err)
		return nil, nil, err
	}
	go c.readLoop()
	go c.pingLoop()
	return c, data, nil
}

// stripURL keeps the socket's address, which carries the client's JWTs as
// query parameters, out of an error.
func stripURL(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s: %w", ue.Op, ue.Err)
	}
	return err
}

func (c *Conn) awaitConnect(ctx context.Context) (*ConnectData, error) {
	for {
		typ, raw, err := c.ws.Read(ctx)
		if err != nil {
			return nil, c.readError(err)
		}
		if typ != websocket.MessageText {
			continue
		}
		var f frame
		if json.Unmarshal(raw, &f) != nil {
			continue
		}
		switch f.Kind {
		case "connect":
			data := &ConnectData{}
			if len(f.Data) > 0 {
				if err := json.Unmarshal(f.Data, data); err != nil {
					return nil, fmt.Errorf("roam: the connect frame did not parse")
				}
			}
			data.ConnectionID = f.ConnectionID
			return data, nil
		case "ping":
			c.write(ctx, []byte(`{"kind":"pong"}`))
		case "disconnect":
			return nil, ErrClosed
		}
	}
}

// Done is closed when the socket has closed.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err is why the socket closed, once Done is closed.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// Close closes the socket normally.
func (c *Conn) Close() { c.shut(CloseNormal, ErrClosed) }

func (c *Conn) shut(code int, why error) {
	c.once.Do(func() {
		c.mu.Lock()
		c.err = why
		calls, streams := c.pending, c.streams
		c.pending, c.streams = map[string]*pending{}, map[string]*Stream{}
		c.mu.Unlock()
		if code == ClosePongTimeout {
			// The peer stopped answering: a close handshake would wait on
			// it too.
			c.ws.CloseNow()
		} else {
			c.ws.Close(websocket.StatusCode(code), "")
		}
		for _, p := range calls {
			p.ch <- result{err: why}
		}
		for _, s := range streams {
			s.end(why)
		}
		close(c.done)
	})
}

func (c *Conn) readError(err error) error {
	code := int(websocket.CloseStatus(err))
	if mapped := closeError(code); mapped != nil {
		return mapped
	}
	if code > 0 {
		return fmt.Errorf("%w (code %d)", ErrClosed, code)
	}
	return fmt.Errorf("%w: %w", ErrClosed, stripURL(err))
}

func (c *Conn) write(ctx context.Context, b []byte) error {
	return c.ws.Write(ctx, websocket.MessageText, b)
}

// control writes a frame the client sends on its own, such as a ping or a
// cancel, within a bound: a write that cannot finish means the peer
// stopped reading, and the socket closes so the Client reconnects.
func (c *Conn) control(b []byte) {
	every := c.opts.PingInterval
	if every <= 0 {
		every = DefaultPingInterval
	}
	ctx, cancel := context.WithTimeout(context.Background(), max(2*every, time.Second))
	defer cancel()
	if err := c.write(ctx, b); err != nil {
		c.shut(ClosePongTimeout, ErrPongTimeout)
	}
}

func (c *Conn) readLoop() {
	ctx := context.Background()
	for {
		typ, raw, err := c.ws.Read(ctx)
		if err != nil {
			why := c.readError(err)
			c.log.Debug().Int("close_code", int(websocket.CloseStatus(err))).Msg("roam socket closed")
			c.shut(closeAbnormalNoFrame, why)
			return
		}
		if typ != websocket.MessageText {
			// Roam's app can send CBOR in binary frames; this client never
			// asks for them and the server has sent none to a JSON client.
			c.log.Debug().Int("bytes", len(raw)).Msg("roam binary frame dropped")
			continue
		}
		c.handle(raw)
	}
}

func (c *Conn) handle(raw []byte) {
	var f frame
	if err := json.Unmarshal(raw, &f); err != nil {
		c.log.Debug().Msg("roam frame did not parse")
		return
	}
	switch f.Kind {
	case "ping":
		go c.control([]byte(`{"kind":"pong"}`))
	case "pong":
		c.mu.Lock()
		c.missed = 0
		c.mu.Unlock()
	case "disconnect":
		go c.shut(closeGoingAway, ErrClosed)
	case "throttle":
		until := time.Now().Add(time.Duration(f.ExpiresIn * float64(time.Second)))
		c.mu.Lock()
		c.throttle[f.InnerKind] = until
		c.mu.Unlock()
		c.log.Debug().Str("kind", f.InnerKind).Float64("seconds", f.ExpiresIn).Msg("roam throttle")
	case "rpc":
		c.answer(f.Payload)
	case "streamingRpc":
		c.streamed(f.Payload)
	case "message", "channel":
		var p pushFrame
		if json.Unmarshal(f.Payload, &p) == nil && p.Kind != "" && c.onMsg != nil {
			c.onMsg(p.Kind, f.Payload)
		}
	}
}

func (c *Conn) answer(payload json.RawMessage) {
	var a rpcAnswer
	if json.Unmarshal(payload, &a) != nil || a.RequestID == "" {
		return
	}
	c.mu.Lock()
	p := c.pending[a.RequestID]
	delete(c.pending, a.RequestID)
	c.mu.Unlock()
	if p == nil {
		return
	}
	if a.Response.Status != "success" {
		e := &RPCError{Kind: p.kind}
		if a.Response.Error != nil {
			e.Message, e.Origin, e.Reason = a.Response.Error.Message, a.Response.Error.Origin, a.Response.Error.Metadata.Reason
		}
		e.Refused = a.Response.Status == "error" && (e.Message != "" || e.Reason != "")
		p.ch <- result{err: e}
		return
	}
	out := a.Response.Result.Response
	if len(out) == 0 {
		out = json.RawMessage(`{}`)
	}
	p.ch <- result{raw: out}
}

func (c *Conn) streamed(payload json.RawMessage) {
	var sf streamFrame
	if json.Unmarshal(payload, &sf) != nil {
		return
	}
	ids := sf.RequestIDs
	if sf.RequestID != "" {
		ids = append(ids, sf.RequestID)
	}
	for _, id := range ids {
		c.mu.Lock()
		s := c.streams[id]
		if s != nil && sf.Response.Kind == "close" {
			delete(c.streams, id)
		}
		c.mu.Unlock()
		if s == nil {
			continue
		}
		switch sf.Response.Kind {
		case "message":
			if !s.push(sf.Response.Message.Response) {
				c.mu.Lock()
				delete(c.streams, id)
				c.mu.Unlock()
				s.end(ErrStreamOverflow)
				// Roam would keep sending what nobody reads. The cancel
				// goes off the reader, which must not wait on a write.
				go c.cancelStream(id)
			}
		case "close":
			var err error
			if sf.Response.Error != nil {
				err = &RPCError{Kind: s.kind, Message: sf.Response.Error.Message}
			}
			s.end(err)
		}
	}
}

func (c *Conn) pingLoop() {
	every := c.opts.PingInterval
	if every <= 0 {
		every = DefaultPingInterval
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-tick.C:
		}
		c.mu.Lock()
		missed := c.missed
		c.missed++
		c.mu.Unlock()
		if missed >= 2 {
			c.shut(ClosePongTimeout, ErrPongTimeout)
			return
		}
		c.control([]byte(`{"kind":"ping"}`))
	}
}

// throttled is when kind may be sent again, if the server said to wait.
func (c *Conn) throttled(kind string) (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	until, ok := c.throttle[kind]
	if !ok {
		return time.Time{}, false
	}
	if time.Now().After(until) {
		delete(c.throttle, kind)
		return time.Time{}, false
	}
	return until, true
}

func newID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// Call makes one unary call, relayed to Roam's backends, and decodes the
// answer's inner response into resp (nil to drop it).
func (c *Conn) Call(ctx context.Context, req Request, resp any) error {
	kind := req.Kind()
	if until, ok := c.throttled(kind); ok {
		return &ThrottledError{Kind: kind, Until: until}
	}
	body, err := encode(req)
	if err != nil {
		return err
	}
	if _, ok := ctx.Deadline(); !ok {
		limit := c.opts.CallTimeout
		if limit <= 0 {
			limit = DefaultCallTimeout
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, limit)
		defer cancel()
	}
	id := newID()
	msg, _ := json.Marshal(map[string]any{
		"kind": "rpc",
		"payload": map[string]any{
			"kind": "request", "id": id,
			"request": map[string]any{"kind": "rpc_mid_RelayRequestToBackend", "request": body},
		},
	})
	p := &pending{kind: kind, ch: make(chan result, 1)}
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return c.err
	}
	c.pending[id] = p
	c.mu.Unlock()
	if err := c.write(ctx, msg); err != nil {
		c.drop(id)
		return fmt.Errorf("roam: %s did not go out: %w", kind, err)
	}
	select {
	case r := <-p.ch:
		if r.err != nil {
			return r.err
		}
		if resp == nil {
			return nil
		}
		if err := json.Unmarshal(r.raw, resp); err != nil {
			return fmt.Errorf("roam: the answer to %s did not parse", kind)
		}
		return nil
	case <-ctx.Done():
		c.drop(id)
		go c.control(mustJSON(map[string]any{"kind": "rpc", "payload": map[string]any{"kind": "cancel", "requestId": id}}))
		return fmt.Errorf("roam: %s: %w", kind, ctx.Err())
	}
}

func (c *Conn) drop(id string) {
	c.mu.Lock()
	delete(c.pending, id)
	c.mu.Unlock()
}

// Notify sends one fire-and-forget client chat message, such as a read
// mark, inside cli_mid_ClientChatMessage.
func (c *Conn) Notify(ctx context.Context, msg Request) error {
	kind := msg.Kind()
	if until, ok := c.throttled(kind); ok {
		return &ThrottledError{Kind: kind, Until: until}
	}
	if until, ok := c.throttled("cli_mid_ClientChatMessage"); ok {
		return &ThrottledError{Kind: kind, Until: until}
	}
	body, err := encode(msg)
	if err != nil {
		return err
	}
	out, _ := json.Marshal(map[string]any{
		"kind":    "message",
		"payload": map[string]any{"kind": "cli_mid_ClientChatMessage", "message": body},
	})
	return c.write(ctx, out)
}

// Stream opens a streaming call. Its messages are the inner responses.
func (c *Conn) Stream(ctx context.Context, req Request) (*Stream, error) {
	kind := req.Kind()
	if until, ok := c.throttled(kind); ok {
		return nil, &ThrottledError{Kind: kind, Until: until}
	}
	body, err := encode(req)
	if err != nil {
		return nil, err
	}
	id := newID()
	msg, _ := json.Marshal(map[string]any{
		"kind": "streamingRpc",
		"payload": map[string]any{
			"kind": "request", "id": id,
			"request": map[string]any{"kind": "rpc_mid_RelayStreamingRequestToBackend", "streaming": true, "request": body},
		},
	})
	s := &Stream{id: id, kind: kind, conn: c, msgs: make(chan json.RawMessage, streamBuffer), done: make(chan struct{})}
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return nil, c.err
	}
	c.streams[id] = s
	c.mu.Unlock()
	if err := c.write(ctx, msg); err != nil {
		c.mu.Lock()
		delete(c.streams, id)
		c.mu.Unlock()
		return nil, fmt.Errorf("roam: %s did not go out: %w", kind, err)
	}
	return s, nil
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

// Stream is one open streaming call.
type Stream struct {
	id, kind string
	conn     *Conn
	msgs     chan json.RawMessage
	done     chan struct{}
	once     sync.Once
	err      error
}

func (s *Stream) push(raw json.RawMessage) bool {
	select {
	case <-s.done:
		return true
	default:
	}
	select {
	case s.msgs <- raw:
		return true
	default:
		return false
	}
}

func (s *Stream) end(err error) {
	s.once.Do(func() {
		s.err = err
		close(s.done)
	})
}

// Next gives the stream's next message. It returns the stream's error, or
// nil and a nil message once the server closed the stream cleanly.
func (s *Stream) Next(ctx context.Context) (json.RawMessage, error) {
	select {
	case raw := <-s.msgs:
		return raw, nil
	default:
	}
	select {
	case raw := <-s.msgs:
		return raw, nil
	case <-s.done:
		select {
		case raw := <-s.msgs:
			return raw, nil
		default:
		}
		return nil, s.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Close cancels the stream at the server.
func (s *Stream) Close() {
	s.conn.mu.Lock()
	_, open := s.conn.streams[s.id]
	delete(s.conn.streams, s.id)
	s.conn.mu.Unlock()
	s.end(nil)
	if open {
		s.conn.cancelStream(s.id)
	}
}

// cancelStream tells Roam to stop a stream.
func (c *Conn) cancelStream(id string) {
	c.control(mustJSON(map[string]any{"kind": "streamingRpc", "payload": map[string]any{"kind": "cancel", "requestId": id}}))
}
