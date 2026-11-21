package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// Whatever other code writes to stderr, a library through os.Stderr or the
// Go runtime straight to descriptor 2, lands in crash.log. The stream that
// was stderr gets only what the program writes to the saved descriptor.
func TestStderrFromOtherCodeGoesToTheCrashLog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, crashLogName)
	// An old crash log over the limit, with loose permissions.
	if err := os.WriteFile(path, bytes.Repeat([]byte("x"), crashLogLimit+1), 0o644); err != nil {
		t.Fatal(err)
	}
	// A pipe stands in for the stream Companion reads. The test's real
	// stderr comes back when the test ends.
	realStderr, err := syscall.Dup(2)
	if err != nil {
		t.Fatal(err)
	}
	restored := false
	restore := func() {
		if !restored {
			restored = true
			syscall.Dup2(realStderr, 2)
			syscall.Close(realStderr)
		}
	}
	defer restore()
	stream, streamIn, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if err := syscall.Dup2(int(streamIn.Fd()), 2); err != nil {
		t.Fatal(err)
	}
	streamIn.Close()

	own, redirectErr := redirectStderr(dir)
	if own != nil {
		fmt.Fprintln(os.Stderr, "fixture line from a library")
		syscall.Write(2, []byte("fixture line from the runtime\n"))
		fmt.Fprintln(own, "companion-bridges: fixture line of its own")
		own.Close()
	}
	// Descriptor 2 was the pipe's last other writer, so the read below ends.
	restore()
	if own == nil || redirectErr != nil {
		t.Fatalf("redirectStderr: %v", redirectErr)
	}
	onStream, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(onStream); got != "companion-bridges: fixture line of its own\n" {
		t.Errorf("the stream got %q, want only the program's own line", got)
	}
	inFile, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(inFile); got != "fixture line from a library\nfixture line from the runtime\n" {
		t.Errorf("crash.log holds %d bytes, want the two lines from other code and nothing older", len(got))
	}
	if info, _ := os.Stat(path); info.Mode().Perm() != 0o600 {
		t.Errorf("crash.log has mode %o, want 600", info.Mode().Perm())
	}
}

// A crash log under the limit keeps what it holds, so the report of the
// crash that ended the last run is still there after the next start.
func TestCrashLogUnderTheLimitIsKept(t *testing.T) {
	path := filepath.Join(t.TempDir(), crashLogName)
	if err := os.WriteFile(path, []byte("fixture older line\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := openCrashLog(path)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintln(f, "fixture newer line")
	f.Close()
	if got, _ := os.ReadFile(path); string(got) != "fixture older line\nfixture newer line\n" {
		t.Errorf("crash.log holds %q", got)
	}
}

// crash.log is bounded within a run too. The check empties a file over the
// limit while the descriptor that other code writes to stays open, and the
// next write starts the file again.
func TestCrashLogIsTrimmedDuringARun(t *testing.T) {
	path := filepath.Join(t.TempDir(), crashLogName)
	f, err := openCrashLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fmt.Fprintln(f, "fixture early line")
	if trimCrashLog(path) {
		t.Error("a crash log under the limit was emptied")
	}
	stop := make(chan struct{})
	defer close(stop)
	go watchCrashLog(path, 10*time.Millisecond, stop)
	// A library that never stops writing: far more than the limit in all.
	chunk := bytes.Repeat([]byte("x"), 64<<10)
	largest := int64(0)
	for i := 0; i < 200; i++ {
		if _, err := f.Write(chunk); err != nil {
			t.Fatal(err)
		}
		if info, err := os.Stat(path); err == nil && info.Size() > largest {
			largest = info.Size()
		}
		time.Sleep(2 * time.Millisecond)
	}
	if largest > 4*crashLogLimit {
		t.Errorf("crash.log reached %d bytes during the run, with a limit of %d", largest, crashLogLimit)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		info, err := os.Stat(path)
		if err == nil && info.Size() <= crashLogLimit {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("crash.log stayed over the limit")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// What is written after a trim is kept, from the start of the file.
	os.Truncate(path, 0)
	fmt.Fprintln(f, "fixture line after the trim")
	if got, _ := os.ReadFile(path); string(got) != "fixture line after the trim\n" {
		t.Errorf("crash.log holds %d bytes after a trim and one line", len(got))
	}
	if info, _ := os.Stat(path); info.Mode().Perm() != 0o600 {
		t.Errorf("crash.log has mode %o, want 600", info.Mode().Perm())
	}
}

// The request loop returns only once its running requests are answered. A
// request stuck on the Network must not hold the exit after stdin ends, a
// shutdown request or a signal: each waits the same limit and no longer.
func TestEveryReasonToStopWaitsTheSameLimit(t *testing.T) {
	never := make(chan struct{})
	closed := make(chan struct{})
	close(closed)
	const limit = 100 * time.Millisecond
	for name, reasons := range map[string][3]chan struct{}{
		"a signal":           {closed, never, never},
		"the end of stdin":   {never, closed, never},
		"a shutdown request": {never, never, closed},
	} {
		began := time.Now()
		answered := make(chan bool, 1)
		go func() { answered <- waitForRequests(never, limit, reasons[0], reasons[1], reasons[2]) }()
		select {
		case clean := <-answered:
			if waited := time.Since(began); clean || waited < limit {
				t.Errorf("%s with a request still running: clean %v after %v", name, clean, waited)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s: a request still running holds the exit", name)
		}
	}
	// With every request answered there is nothing to wait for.
	if !waitForRequests(closed, limit, never, never, never) || !waitForRequests(closed, limit, closed, closed, closed) {
		t.Error("a request loop that ended was not reported as clean")
	}
	// The end of stdin is seen at the read that fails, not before.
	input := &endReader{r: strings.NewReader("x"), ended: make(chan struct{})}
	buf := make([]byte, 8)
	if n, err := input.Read(buf); n != 1 || err != nil {
		t.Fatalf("first read: %d %v", n, err)
	}
	select {
	case <-input.ended:
		t.Error("input was reported as ended while it still had bytes")
	default:
	}
	input.Read(buf)
	input.Read(buf) // a second failed read must not close the channel twice
	select {
	case <-input.ended:
	default:
		t.Error("the end of input was not reported")
	}
}

// A second serve or pair on a held data folder leaves at once with its own
// exit code, before it opens a database or reads a request.
func TestSecondProcessOnOneDataFolderExits(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	held, err := store.LockDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	if code := serve([]string{"--data", dir}); code != exitInUse {
		t.Errorf("serve on a held folder: exit %d, want %d", code, exitInUse)
	}
	if code := pair([]string{"--data", dir}); code != exitInUse {
		t.Errorf("pair on a held folder: exit %d, want %d", code, exitInUse)
	}
	if matches, _ := filepath.Glob(filepath.Join(dir, "*.db")); len(matches) != 0 {
		t.Errorf("the second process opened a database: %v", matches)
	}
}
