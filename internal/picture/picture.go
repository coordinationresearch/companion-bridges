// Package picture holds a fetched picture to what one may be: an image by
// its first bytes, and no bigger than a limit. A custom emoji's picture
// comes from a link or an asset the program does not choose, so its bytes
// are checked before any is kept.
package picture

import (
	"bufio"
	"errors"
	"io"
	"net/http"
	"strings"
)

// ErrNotImage is a fetch whose first bytes are no image's.
var ErrNotImage = errors.New("the fetched file is not a picture")

// ErrTooBig is a fetch past its limit.
var ErrTooBig = errors.New("the fetched file is too big")

// Reader reads r as long as it is an image, by its first bytes, and holds
// no more than limit bytes: past that, a read fails with ErrTooBig. A
// first part that is no image fails at once with ErrNotImage.
func Reader(r io.Reader, limit int64) (io.Reader, error) {
	br := bufio.NewReaderSize(r, 512)
	head, err := br.Peek(512)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
		return nil, err
	}
	if len(head) == 0 || !IsImage(head) {
		return nil, ErrNotImage
	}
	return &limited{r: br, left: limit}, nil
}

// IsImage reports whether a file's first bytes are an image's.
func IsImage(head []byte) bool {
	return strings.HasPrefix(http.DetectContentType(head), "image/")
}

type limited struct {
	r    io.Reader
	left int64
}

func (l *limited) Read(p []byte) (int, error) {
	if l.left < 0 {
		return 0, ErrTooBig
	}
	if int64(len(p)) > l.left+1 {
		p = p[:l.left+1]
	}
	n, err := l.r.Read(p)
	l.left -= int64(n)
	if l.left < 0 {
		return n, ErrTooBig
	}
	return n, err
}
