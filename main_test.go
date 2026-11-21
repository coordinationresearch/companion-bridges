package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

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
