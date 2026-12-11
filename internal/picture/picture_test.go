package picture

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

// A picture reads whole up to its limit; a file past the limit fails, and
// one whose first bytes are no image's fails before any is read.
func TestReaderKeepsToPicturesUnderTheLimit(t *testing.T) {
	png := "\x89PNG\r\n\x1a\ninvented"
	r, err := Reader(strings.NewReader(png), 100)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(r); err != nil || string(b) != png {
		t.Errorf("a picture: %q %v", b, err)
	}
	r, err = Reader(strings.NewReader(png), int64(len(png)))
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(r); err != nil || string(b) != png {
		t.Errorf("a picture exactly at the limit: %q %v", b, err)
	}
	big := "GIF89a" + strings.Repeat("x", 2000)
	r, err = Reader(strings.NewReader(big), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, r); !errors.Is(err, ErrTooBig) {
		t.Errorf("a picture past the limit: %v", err)
	}
	for what, body := range map[string]string{
		"a page":  "<!doctype html><title>invented</title>",
		"an svg":  `<svg xmlns="http://www.w3.org/2000/svg"></svg>`,
		"nothing": "",
		"text":    "invented text",
	} {
		if _, err := Reader(bytes.NewReader([]byte(body)), 100); !errors.Is(err, ErrNotImage) {
			t.Errorf("%s: %v", what, err)
		}
	}
}
