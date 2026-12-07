package roam

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"sync"
	"time"
)

// Handler hears what a Client's sockets do. Every method runs on the
// Client's own goroutines; Push runs on the socket's reader and must not
// block.
type Handler interface {
	// Connected is called once per socket, after the server's connect
	// frame. Calls may be made from it.
	Connected(ctx context.Context, data *ConnectData)
	// Disconnected is called when a socket closes or fails to open, with
	// why. A Fatal error ends Run after this call.
	Disconnected(err error)
	// Push is one server message, by its payload kind.
	Push(kind string, payload json.RawMessage)
}

// Backoff before the nth reconnect: min(1 minute, 2^n × 200 ms), as Roam's
// app waits, with jitter taking off up to half.
func Backoff(n int) time.Duration {
	if n > 20 {
		n = 20
	}
	d := min(time.Minute, time.Duration(1<<n)*200*time.Millisecond)
	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}

// Client keeps a socket open: it reconnects with backoff until its context
// ends or the server refuses it in a way a retry cannot fix.
type Client struct {
	API
	handler Handler

	mu      sync.Mutex
	opts    Options
	conn    *Conn
	backoff func(int) time.Duration
}

// NewClient makes a Client; Run opens its socket.
func NewClient(opts Options, h Handler) *Client {
	c := &Client{opts: opts, handler: h, backoff: Backoff}
	c.API = API{RPC: c}
	return c
}

// SetBackoff replaces the reconnect wait, for tests.
func (c *Client) SetBackoff(f func(int) time.Duration) { c.backoff = f }

// Options are the options the next socket opens with, the JWTs the last
// connect gave among them.
func (c *Client) Options() Options {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opts
}

// Run opens the socket and keeps it open until ctx ends, which returns
// nil, or a Fatal error, which it returns.
func (c *Client) Run(ctx context.Context) error {
	attempt := 0
	for {
		if ctx.Err() != nil {
			return nil
		}
		conn, data, err := Dial(ctx, c.Options(), c.handler.Push)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.handler.Disconnected(err)
			if Fatal(err) {
				return err
			}
			if !c.sleep(ctx, c.backoff(attempt)) {
				return nil
			}
			attempt++
			continue
		}
		attempt = 0
		c.mu.Lock()
		if data.ClientDataJWT != "" {
			c.opts.ClientDataJWT = data.ClientDataJWT
		}
		if data.SessionJWT != "" {
			c.opts.SessionJWT = data.SessionJWT
		}
		c.conn = conn
		c.mu.Unlock()
		c.handler.Connected(ctx, data)
		select {
		case <-ctx.Done():
			conn.Close()
		case <-conn.Done():
		}
		c.mu.Lock()
		c.conn = nil
		c.mu.Unlock()
		if ctx.Err() != nil {
			return nil
		}
		err = conn.Err()
		c.handler.Disconnected(err)
		if Fatal(err) {
			return err
		}
		if !c.sleep(ctx, c.backoff(attempt)) {
			return nil
		}
		attempt++
	}
}

func (c *Client) sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// Conn is the open socket, or nil.
func (c *Client) Conn() *Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn
}

func (c *Client) Call(ctx context.Context, req Request, resp any) error {
	conn := c.Conn()
	if conn == nil {
		return ErrNotConnected
	}
	return conn.Call(ctx, req, resp)
}

func (c *Client) Notify(ctx context.Context, msg Request) error {
	conn := c.Conn()
	if conn == nil {
		return ErrNotConnected
	}
	return conn.Notify(ctx, msg)
}

func (c *Client) Stream(ctx context.Context, req Request) (*Stream, error) {
	conn := c.Conn()
	if conn == nil {
		return nil, ErrNotConnected
	}
	return conn.Stream(ctx, req)
}
