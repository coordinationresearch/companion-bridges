package core

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// A logout acts on the account as it was when it was asked. One that waited
// behind a sign-in to the same account, which replaced the account's
// folder, signs nothing out: the device just paired stays.
func TestQueuedLogoutLeavesTheSignInThatReplacedTheAccount(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	defer h.svc.Close()
	login := h.ok("login.start", map[string]any{"network": "fake", "flow": "qr"})["login"].(string)
	sl, err := h.svc.loginSlot(login)
	must(t, err)
	sl.mu.Lock()
	cancel := sl.loginCancel
	sl.mu.Unlock()
	defer cancel()
	// What the Network keeps when it completes the sign-in.
	must(t, os.WriteFile(filepath.Join(sl.dir, "bridge.db"), []byte(fakeAccount), 0o600))

	// The sign-in holds the account's turn, as afterStep does.
	release := h.svc.takeTurn("fake", fakeAccount)
	answered := make(chan string, 1)
	go func() {
		_, code := h.call("logout", map[string]any{"account": accountKey})
		answered <- code
	}()
	time.Sleep(200 * time.Millisecond) // the logout found the account and waits
	must(t, h.svc.completeSignIn(sl, &Step{Type: StepComplete, Account: fakeAccount}))
	release()
	if code := <-answered; code != protocol.CodeBadRequest {
		t.Errorf("the queued logout answered %q, want %s", code, protocol.CodeBadRequest)
	}
	if n := fake.called("logout"); n != 0 {
		t.Errorf("the Network was told to sign out %d times", n)
	}
	if now := h.svc.slotFor("fake", fakeAccount); now != sl {
		t.Error("the sign-in that replaced the account is not the account")
	}
	if rows := accountRows(t, h); len(rows) != 1 || rows[0]["history"] != nil {
		t.Errorf("accounts: %v", rows)
	}
}
