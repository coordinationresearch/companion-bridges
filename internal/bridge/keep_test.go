package bridge

import (
	"os"
	"path/filepath"
	"testing"
)

// A file the Owner sent is kept under a "u" ID that localPath resolves, so
// file.get serves it, and the same bytes keep one copy.
func TestKeepCopiesASentFileWhereLocalPathFindsIt(t *testing.T) {
	m := &matrix{dir: t.TempDir()}
	src := filepath.Join(t.TempDir(), "plan.png")
	if err := os.WriteFile(src, []byte("\x89PNG\r\n\x1a\nfixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	uri, err := m.keep(src)
	if err != nil {
		t.Fatal(err)
	}
	path := m.localPath(uri)
	if path == "" {
		t.Fatalf("localPath doesn't resolve %s", uri)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "\x89PNG\r\n\x1a\nfixture" {
		t.Fatalf("kept copy: %q, %v", got, err)
	}
	again, err := m.keep(src)
	if err != nil || again != uri {
		t.Fatalf("the same bytes kept again: %s, %v", again, err)
	}
	entries, _ := os.ReadDir(filepath.Join(m.dir, "files"))
	if len(entries) != 1 {
		t.Errorf("files holds %d entries, want 1", len(entries))
	}
}
