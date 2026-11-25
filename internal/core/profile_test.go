package core

import (
	"strings"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// accountRow is the one account accounts lists.
func accountRow(t *testing.T, h *harness) map[string]any {
	t.Helper()
	accounts := h.ok("accounts", nil)["accounts"].([]any)
	if len(accounts) != 1 {
		t.Fatalf("accounts: %v", accounts)
	}
	return accounts[0].(map[string]any)
}

// With no profile from the Network, accounts reads as it did before: no
// name, username, phone, email or avatar, only the counts.
func TestAccountsWithNoProfileLeaveItsFieldsOut(t *testing.T) {
	h, _ := readsHarness(t)
	row := accountRow(t, h)
	for _, field := range []string{"name", "username", "phone", "email", "avatar"} {
		if _, ok := row[field]; ok {
			t.Errorf("an account with no profile has %s: %v", field, row[field])
		}
	}
	if _, ok := row["chats"]; !ok {
		t.Errorf("accounts lost its counts: %v", row)
	}
	if _, code := h.call("file.get", map[string]any{"account": accountKey, "avatar": "a00"}); code != protocol.CodeNoFile {
		t.Errorf("file.get of a picture the account does not have: %q", code)
	}
}

// The account's own profile goes out in accounts, its picture by an opaque
// name that file.get takes with the account and no Chat. A new picture gets a
// new name, and the old one answers no_file.
func TestAccountsGiveTheOwnProfileAndFileGetItsPicture(t *testing.T) {
	h, _ := readsHarness(t)
	h.fake.mu.Lock()
	h.fake.profile = Profile{Name: "Fixture Self", Username: "fixture_self", Phone: "+15555550100", Email: "self@example.invalid", Avatar: "fixture:own-1"}
	h.fake.mu.Unlock()

	row := accountRow(t, h)
	if row["name"] != "Fixture Self" || row["username"] != "fixture_self" || row["phone"] != "+15555550100" || row["email"] != "self@example.invalid" {
		t.Errorf("the profile: %v", row)
	}
	name, _ := row["avatar"].(string)
	if name == "" || strings.Contains(name, "fixture") {
		t.Fatalf("avatar: %q", name)
	}
	f := h.ok("file.get", map[string]any{"account": accountKey, "avatar": name})
	if f["mime"] != "image/png" || f["size"] != float64(len("\x89PNG\r\n\x1a\nfixture")) {
		t.Errorf("file.get of the picture: %v", f)
	}

	h.fake.mu.Lock()
	h.fake.profile.Avatar = "fixture:own-2"
	h.fake.mu.Unlock()
	if again := accountRow(t, h)["avatar"]; again == name {
		t.Error("a new picture kept the old name")
	}
	if _, code := h.call("file.get", map[string]any{"account": accountKey, "avatar": name}); code != protocol.CodeNoFile {
		t.Errorf("file.get of a replaced picture: %q", code)
	}
	// An account the program doesn't hold, and a picture with no name.
	if _, code := h.call("file.get", map[string]any{"account": "fake:15555550199", "avatar": name}); code != protocol.CodeUnknownAccount {
		t.Errorf("file.get for another account: %q", code)
	}
	if _, code := h.call("file.get", map[string]any{"account": accountKey}); code != protocol.CodeBadRequest {
		t.Errorf("file.get with an account and no avatar: %q", code)
	}
}
