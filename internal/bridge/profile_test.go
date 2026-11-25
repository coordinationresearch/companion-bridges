package bridge

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/status"
)

// The account's own profile is what the connector saved on its login, and its
// picture fetches through File as a Chat's does. Before the connector names
// the account, its RemoteName stands in as the name.
func TestProfileIsTheLoginsSavedProfile(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	conn := &hangConnector{entered: make(chan struct{}), release: make(chan struct{})}
	close(conn.release)
	opened, err := (&Network{Adapter: hangAdapter{conn: conn}}).Open(ctx, dir, st, &recSink{})
	if err != nil {
		t.Fatal(err)
	}
	sess := opened.(*Session)
	defer sess.Close()
	if p := sess.Profile(ctx); p != (core.Profile{}) {
		t.Errorf("a Session with no sign-in has a profile: %+v", p)
	}

	user, err := sess.br.GetUserByMXID(ctx, ownerMXID)
	if err != nil {
		t.Fatal(err)
	}
	login, err := user.NewLogin(ctx, &database.UserLogin{ID: fixtureAccount, RemoteName: "fixture_name"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p := sess.Profile(ctx); p.Name != "fixture_name" || p.Username != "" || p.Avatar != "" {
		t.Errorf("a login with only a RemoteName: %+v", p)
	}

	// The connector puts its own picture in the Matrix layer, as a ghost's is.
	picture := []byte("\x89PNG\r\n\x1a\nown")
	uri, _, err := sess.mx.BotIntent().UploadMedia(ctx, "", picture, "avatar.png", "image/png")
	if err != nil {
		t.Fatal(err)
	}
	login.RemoteProfile = status.RemoteProfile{Name: "Fixture Self", Username: "fixture_self", Avatar: uri}
	// A change in memory alone isn't read: the connector saves what it means.
	if p := sess.Profile(ctx); p.Username != "" {
		t.Errorf("an unsaved profile was read: %+v", p)
	}
	if err := login.Save(ctx); err != nil {
		t.Fatal(err)
	}
	p := sess.Profile(ctx)
	if p.Name != "Fixture Self" || p.Username != "fixture_self" || p.Avatar != string(uri) {
		t.Fatalf("the saved profile: %+v", p)
	}
	files := filepath.Join(dir, "files")
	path, err := sess.File(ctx, store.Message{File: &store.File{URI: p.Avatar}}, files)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != string(picture) {
		t.Errorf("the picture's bytes: %q, %v", got, err)
	}
}
