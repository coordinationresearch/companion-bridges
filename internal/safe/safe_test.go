package safe

import (
	"bytes"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// A panic's value can hold an ID or message text. The line names its type.
func TestAPanicPrintsItsTypeAndNothingElse(t *testing.T) {
	var buf lockedBuffer
	defer SetOutput(&buf)()
	done := make(chan struct{})
	Go("a test", func() {
		defer close(done)
		panic(errors.New("15555550123@fixture said: fixture text"))
	})
	<-done
	func() {
		defer Catch("a second test")
		var m map[string]int
		m["15555550123"] = 1
	}()
	func() {
		defer Catch("a third test")
		panic("15555550123 fixture text")
	}()
	// The goroutine reports after its function returns, so wait for its line.
	for deadline := time.Now().Add(5 * time.Second); strings.Count(buf.String(), "\n") < 3 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	got := buf.String()
	for _, want := range []string{
		"companion-bridges: a panic of type *errors.errorString was stopped in a test\n",
		"companion-bridges: a panic of type runtime.plainError was stopped in a second test\n",
		"companion-bridges: a panic of type string was stopped in a third test\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in %q", want, got)
		}
	}
	for _, never := range []string{"555", "fixture text", "goroutine", ".go:"} {
		if strings.Contains(got, never) {
			t.Errorf("the output holds %q: %q", never, got)
		}
	}
}
