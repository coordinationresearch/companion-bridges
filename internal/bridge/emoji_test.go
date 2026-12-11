package bridge

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"go.mau.fi/mautrix-slack/pkg/slackid"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

func slackKey(media networkid.MediaID) string {
	return "mxc://" + serverName + "/" + hex.EncodeToString(media)
}

// A Slack reaction with a workspace's custom emoji is kept under its
// picture's content URI, and the key alone names the emoji and its picture,
// with no sign-in. A file's URI, an emoji character, a URI from another
// server and a key that is not hex name nothing.
func TestSlackReactionPictureReadsTheKey(t *testing.T) {
	emoji := slackKey((&slackid.DirectMediaEmoji{TeamID: "T0INVENTED", EmojiID: "invented-party", FileName: "0123abcd.gif"}).MediaID())
	file := slackKey((&slackid.DirectMediaFile{UserLoginID: "T0INVENTED-U0INVENTED", FileID: "F0INVENTED"}).MediaID())
	for _, c := range []struct {
		key, name, uri string
	}{
		{emoji, "invented-party", emoji},
		{file, "", ""},
		{"👍", "", ""},
		{"+1", "", ""},
		{"mxc://elsewhere.invalid/" + strings.TrimPrefix(emoji, "mxc://"+serverName+"/"), "", ""},
		{"mxc://" + serverName + "/not-hex", "", ""},
		{"mxc://" + serverName + "/", "", ""},
	} {
		name, uri := (Slack{}).ReactionPicture(context.Background(), nil, "C0INVENTED", c.key)
		if name != c.name || uri != c.uri {
			t.Errorf("%q: %q %q, want %q %q", c.key, name, uri, c.name, c.uri)
		}
	}
	emojiMedia := (&slackid.DirectMediaEmoji{TeamID: "T0INVENTED", EmojiID: "invented-party", FileName: "0123abcd.gif"}).MediaID()
	fileMedia := (&slackid.DirectMediaFile{UserLoginID: "T0INVENTED-U0INVENTED", FileID: "F0INVENTED"}).MediaID()
	// A file's link is refused even on the emoji host.
	onHost, _ := url.Parse("https://emoji.slack-edge.com/T0INVENTED/invented-party/0123abcd.gif")
	if (Slack{}).FetchesLink(fileMedia, onHost) {
		t.Error("a file's link on the emoji host was allowed")
	}
	if (Slack{}).FetchesLink(networkid.MediaID("not-a-media-id"), onHost) {
		t.Error("an unreadable media ID's link was allowed")
	}
	for raw, want := range map[string]bool{
		"https://emoji.slack-edge.com/T0INVENTED/invented-party/0123abcd.gif": true,
		"http://emoji.slack-edge.com/T0INVENTED/invented-party/0123abcd.gif":  false,
		"https://files.slack.com/files-pri/T0INVENTED-F0INVENTED/invented":    false,
		"https://emoji.slack-edge.com.example.invalid/x":                      false,
	} {
		u, _ := url.Parse(raw)
		if (Slack{}).FetchesLink(emojiMedia, u) != want {
			t.Errorf("FetchesLink(%s) = %v", raw, !want)
		}
	}
}

// fetchLink takes a file from an allowed https host with no token or
// cookie, and refuses another host, plain http, a redirect away from the
// host, an error status and a file over the limit.
func TestFetchLinkKeepsToTheAllowedHost(t *testing.T) {
	var mu sync.Mutex
	var seen []*http.Request
	other := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("elsewhere"))
	}))
	defer other.Close()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r)
		mu.Unlock()
		switch r.URL.Path {
		case "/ok.png":
			w.Write([]byte("\x89PNG\r\n\x1a\ninvented"))
		case "/big.png":
			w.Write(bytes.Repeat([]byte("x"), 200))
		case "/away.png":
			http.Redirect(w, r, other.URL+"/x.png", http.StatusFound)
		case "/here.png":
			http.Redirect(w, r, "/ok.png", http.StatusFound)
		case "/page.png":
			w.Write([]byte("<!doctype html><title>invented</title>"))
		case "/user.png":
			http.Redirect(w, r, "https://someone@"+r.Host+"/ok.png", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "https://")
	allowed := func(u *url.URL) bool { return u.Host == host }
	hc := srv.Client()
	// The other server's certificate is trusted too, so only the rule
	// stops the redirect.
	hc.Transport.(*http.Transport).TLSClientConfig.RootCAs.AddCert(other.Certificate())
	hc.Jar = &fixtureJar{}

	var buf bytes.Buffer
	if err := fetchLink(context.Background(), hc, srv.URL+"/ok.png", allowed, 100, &buf); err != nil || buf.String() != "\x89PNG\r\n\x1a\ninvented" {
		t.Errorf("an allowed link: %q %v", buf.String(), err)
	}
	buf.Reset()
	if err := fetchLink(context.Background(), hc, srv.URL+"/here.png", allowed, 100, &buf); err != nil || !strings.HasSuffix(buf.String(), "invented") {
		t.Errorf("a redirect on the same host: %q %v", buf.String(), err)
	}
	for what, raw := range map[string]string{
		"another host":         other.URL + "/x.png",
		"plain http":           "http://" + host + "/ok.png",
		"a redirect away":      srv.URL + "/away.png",
		"a redirect with user": srv.URL + "/user.png",
		"a missing file":       srv.URL + "/gone.png",
		"a file too big":       srv.URL + "/big.png",
		"a link with user":     "https://someone@" + host + "/ok.png",
		"no link at all":       "://",
	} {
		buf.Reset()
		if err := fetchLink(context.Background(), hc, raw, allowed, 100, &buf); err == nil {
			t.Errorf("%s was fetched: %q", what, buf.String())
		}
		if strings.Contains(buf.String(), "elsewhere") {
			t.Errorf("%s reached the other host", what)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, r := range seen {
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Errorf("a request carried a credential: %v", r.Header)
		}
	}
}

// fixtureJar would hand every request a cookie; fetchLink sends none.
type fixtureJar struct{}

func (*fixtureJar) SetCookies(*url.URL, []*http.Cookie) {}
func (*fixtureJar) Cookies(*url.URL) []*http.Cookie {
	return []*http.Cookie{{Name: "d", Value: "invented-cookie"}}
}

// linkConn is a connector that answers every file with a link, as Slack's
// does for a custom emoji.
type linkConn struct {
	*liConnector
	link string
}

func (c *linkConn) SetUseDirectMedia() {}
func (c *linkConn) Download(context.Context, networkid.MediaID, map[string]string) (mediaproxy.GetMediaResponse, error) {
	return &mediaproxy.GetMediaResponseURL{URL: c.link}, nil
}

// linkFixture is the Slack Adapter over linkConn, with the test server's
// host allowed in place of Slack's emoji host.
type linkFixture struct {
	Slack
	conn *linkConn
	host string
	hc   *http.Client
}

func (a linkFixture) Connector() (bridgev2.NetworkConnector, error) { return a.conn, nil }
func (a linkFixture) FetchesLink(media networkid.MediaID, u *url.URL) bool {
	return a.Slack.FetchesLink(media, &url.URL{Scheme: u.Scheme, Host: slackEmojiHost}) && u.Host == a.host
}
func (a linkFixture) LinkClient() *http.Client { return a.hc }

// file.get's fetch of a custom emoji's picture follows the connector's
// link into the files folder, from the allowed host only.
func TestSessionFileFollowsAnAllowedLink(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, ".html") {
			w.Write([]byte("<!doctype html><title>invented</title>"))
			return
		}
		w.Write([]byte("GIF89a-invented"))
	}))
	defer srv.Close()
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	hc := &hangConnector{entered: make(chan struct{}), release: make(chan struct{})}
	close(hc.release)
	conn := &linkConn{liConnector: &liConnector{hangConnector: hc}, link: srv.URL + "/T0INVENTED/invented-party/0123abcd.gif"}
	ad := linkFixture{conn: conn, host: strings.TrimPrefix(srv.URL, "https://"), hc: srv.Client()}
	opened, err := (&Network{Adapter: ad}).Open(ctx, dir, st, &recSink{})
	if err != nil {
		t.Fatal(err)
	}
	sess := opened.(*Session)
	t.Cleanup(sess.Close)
	files := filepath.Join(dir, "files")
	if err := store.EnsureDir(files); err != nil {
		t.Fatal(err)
	}
	key := slackKey((&slackid.DirectMediaEmoji{TeamID: "T0INVENTED", EmojiID: "invented-party", FileName: "0123abcd.gif"}).MediaID())
	path, err := sess.File(ctx, store.Message{File: &store.File{URI: key}}, files)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(path); string(b) != "GIF89a-invented" || filepath.Dir(path) != files {
		t.Errorf("the picture: %q at %s", b, path)
	}

	// A link to another host, as Slack gives for a file shared from
	// another service, is refused.
	conn.link = "https://files.example.invalid/invented"
	other := slackKey((&slackid.DirectMediaEmoji{TeamID: "T0INVENTED", EmojiID: "invented-other", FileName: "0123abce.gif"}).MediaID())
	if _, err := sess.File(ctx, store.Message{File: &store.File{URI: other}}, files); err == nil {
		t.Error("a link to another host was fetched")
	}
	// A page in place of a picture is refused and not kept.
	conn.link = srv.URL + "/T0INVENTED/invented-page/0123abcf.html"
	page := slackKey((&slackid.DirectMediaEmoji{TeamID: "T0INVENTED", EmojiID: "invented-page", FileName: "0123abcf.html"}).MediaID())
	if _, err := sess.File(ctx, store.Message{File: &store.File{URI: page}}, files); err == nil {
		t.Error("a page was kept as a picture")
	}
	// A file's link is refused even on the allowed host: only an emoji's
	// link is followed.
	conn.link = srv.URL + "/T0INVENTED/invented-file"
	file := slackKey((&slackid.DirectMediaFile{UserLoginID: "T0INVENTED-U0INVENTED", FileID: "F0INVENTED"}).MediaID())
	if _, err := sess.File(ctx, store.Message{File: &store.File{URI: file}}, files); err == nil {
		t.Error("a file's link was fetched")
	}
	entries, _ := os.ReadDir(files)
	if len(entries) != 1 {
		t.Errorf("the files folder holds %d files, want the one picture", len(entries))
	}
}

// A Slack account that signed out and kept its history still names its
// custom emoji, from the keys alone, and serves a picture fetched before
// the sign-out from the files folder. One never fetched is not fetched.
func TestKeptSlackSessionNamesEmojiFromTheKey(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	opened, err := (&Network{Adapter: Slack{}}).OpenKept(ctx, dir, st, "acct")
	if err != nil {
		t.Fatal(err)
	}
	rp, ok := opened.(core.ReactionPictures)
	if !ok {
		t.Fatal("a kept Session names no custom emoji")
	}
	key := slackKey((&slackid.DirectMediaEmoji{TeamID: "T0INVENTED", EmojiID: "invented-party", FileName: "0123abcd.gif"}).MediaID())
	name, uri := rp.ReactionPicture(ctx, "C0INVENTED", key)
	if name != "invented-party" || uri != key {
		t.Fatalf("the kept emoji: %q %q", name, uri)
	}
	files := filepath.Join(dir, "files")
	if err := store.EnsureDir(files); err != nil {
		t.Fatal(err)
	}
	if _, err := opened.File(ctx, store.Message{File: &store.File{URI: uri}}, files); !errors.Is(err, core.ErrSignedOut) {
		t.Errorf("a picture never fetched: %v", err)
	}
	cached := fetchedPath(uri, files)
	if err := os.WriteFile(cached, []byte("GIF89a-invented"), 0o600); err != nil {
		t.Fatal(err)
	}
	if path, err := opened.File(ctx, store.Message{File: &store.File{URI: uri}}, files); err != nil || path != cached {
		t.Errorf("a picture fetched before: %q %v", path, err)
	}
}
