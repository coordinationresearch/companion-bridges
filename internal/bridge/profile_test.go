package bridge

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/store"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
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

// ownSelfAdapter names the fixture account as its own user, as Instagram's
// Adapter names the login's ID.
type ownSelfAdapter struct{ hangAdapter }

func (ownSelfAdapter) Self(*bridgev2.UserLogin) networkid.UserID {
	return networkid.UserID(fixtureAccount)
}

// Instagram's connector keeps the account's picture on its own ghost and
// copies it onto the login only in memory, so the saved login has none: the
// account's own ghost stands in for the picture.
func TestProfilePictureFallsBackToTheOwnGhost(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	conn := &hangConnector{entered: make(chan struct{}), release: make(chan struct{})}
	close(conn.release)
	opened, err := (&Network{Adapter: ownSelfAdapter{hangAdapter{conn: conn}}}).Open(ctx, dir, st, &recSink{})
	if err != nil {
		t.Fatal(err)
	}
	sess := opened.(*Session)
	defer sess.Close()
	user, err := sess.br.GetUserByMXID(ctx, ownerMXID)
	if err != nil {
		t.Fatal(err)
	}
	login, err := user.NewLogin(ctx, &database.UserLogin{ID: fixtureAccount, RemoteProfile: status.RemoteProfile{Name: "Fixture Self"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p := sess.Profile(ctx); p.Avatar != "" {
		t.Fatalf("a picture with no ghost: %+v", p)
	}
	self := sess.ad.Self(login)
	if self == "" {
		t.Fatal("the fixture adapter names no own user")
	}
	ghost, err := sess.br.GetGhostByID(ctx, self)
	if err != nil {
		t.Fatal(err)
	}
	uri, _, err := sess.mx.BotIntent().UploadMedia(ctx, "", []byte("\x89PNG\r\n\x1a\nghost"), "avatar.png", "image/png")
	if err != nil {
		t.Fatal(err)
	}
	ghost.AvatarMXC = uri
	if err := sess.br.DB.Ghost.Update(ctx, ghost.Ghost); err != nil {
		t.Fatal(err)
	}
	if p := sess.Profile(ctx); p.Avatar != string(uri) || p.Name != "Fixture Self" {
		t.Errorf("the own ghost's picture: %+v", p)
	}
	// The login's own saved picture still comes first.
	own, _, err := sess.mx.BotIntent().UploadMedia(ctx, "", []byte("\x89PNG\r\n\x1a\nown"), "avatar.png", "image/png")
	if err != nil {
		t.Fatal(err)
	}
	login.RemoteProfile.Avatar = own
	if err := login.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if p := sess.Profile(ctx); p.Avatar != string(own) {
		t.Errorf("the login's picture comes first: %+v", p)
	}
}
