package bridge

import (
	"bytes"
	"image"
	"image/png"
	"os"
	"path/filepath"
	"testing"

	"maunium.net/go/mautrix/id"
)

// A file the Owner sent is kept under a "u" ID that localPath resolves, so
// file.get serves it, and the same bytes keep one copy.
func TestKeepCopiesASentFileWhereLocalPathFindsIt(t *testing.T) {
	m := &matrix{dir: t.TempDir()}
	src := filepath.Join(t.TempDir(), "plan.png")
	if err := os.WriteFile(src, []byte("\x89PNG\r\n\x1a\nfixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	k, err := m.keep(src)
	if err != nil {
		t.Fatal(err)
	}
	uri := id.ContentURIString(k.uri)
	path := m.localPath(uri)
	if path == "" {
		t.Fatalf("localPath doesn't resolve %s", uri)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "\x89PNG\r\n\x1a\nfixture" {
		t.Fatalf("kept copy: %q, %v", got, err)
	}
	// A partial copy left at that ID is replaced, and the same bytes keep
	// one copy.
	if err := os.WriteFile(path, []byte("\x89PN"), 0o600); err != nil {
		t.Fatal(err)
	}
	again, err := m.keep(src)
	if err != nil || again.uri != k.uri {
		t.Fatalf("the same bytes kept again: %+v, first %+v, %v", again, k, err)
	}
	if got, _ := os.ReadFile(path); string(got) != "\x89PNG\r\n\x1a\nfixture" {
		t.Errorf("a partial copy was kept: %q", got)
	}
	entries, _ := os.ReadDir(filepath.Join(m.dir, "files"))
	if len(entries) != 1 {
		t.Errorf("files holds %d entries, want 1", len(entries))
	}
}

// A sent image's size is read from the copy that went.
func TestImageSizeReadsAPNG(t *testing.T) {
	path := filepath.Join(t.TempDir(), "plan.png")
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 3, 2))); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if w, h := imageSize(path); w != 3 || h != 2 {
		t.Errorf("imageSize = %d x %d, want 3 x 2", w, h)
	}
}
