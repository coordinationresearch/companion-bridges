package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/coordinationresearch/companion-bridges/internal/safe"
)

// stderr is where the program's own fixed lines go. Before the data folder
// is open it is the process's stderr. After redirectStderr it is a saved
// copy of that descriptor, and descriptor 2 itself points at crash.log.
var stderr io.Writer = os.Stderr

const (
	crashLogName = "crash.log"
	// crashLogLimit is the size above which crash.log is emptied at start.
	crashLogLimit = 1 << 20
)

// redirectStderr points file descriptor 2 at <dir>/crash.log and returns a
// copy of the old descriptor 2 for the program's own lines.
//
// A panic on a goroutine that a library started cannot be caught here. The
// Go runtime prints its value and stack to descriptor 2, and either can
// hold an ID. So can anything a library writes to os.Stderr. After this
// call all of that lands in a mode 600 file in the data folder, and the
// stream Companion reads carries only the lines this program wrote itself.
//
// If crash.log does not open, descriptor 2 points at /dev/null, so nothing
// from a library reaches the stream either way.
func redirectStderr(dir string) (own *os.File, err error) {
	saved, err := syscall.Dup(2)
	if err != nil {
		return nil, err
	}
	syscall.CloseOnExec(saved)
	own = os.NewFile(uintptr(saved), "stderr")
	target, openErr := openCrashLog(filepath.Join(dir, crashLogName))
	if openErr != nil {
		if target, err = os.OpenFile(os.DevNull, os.O_WRONLY, 0); err != nil {
			own.Close()
			return nil, err
		}
	}
	defer target.Close()
	if err := syscall.Dup2(int(target.Fd()), 2); err != nil {
		own.Close()
		return nil, err
	}
	return own, openErr
}

// openCrashLog opens the crash log for appending with mode 600. A file over
// crashLogLimit is emptied first, so it never grows without end.
func openCrashLog(path string) (*os.File, error) {
	flags := os.O_CREATE | os.O_APPEND | os.O_WRONLY
	if info, err := os.Stat(path); err == nil && info.Size() > crashLogLimit {
		flags |= os.O_TRUNC
	}
	f, err := os.OpenFile(path, flags, 0o600)
	if err != nil {
		return nil, err
	}
	if err := f.Chmod(0o600); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// useCrashLog runs redirectStderr for serve and pair and sends the
// program's own lines, and the one line for a stopped panic, to the saved
// descriptor.
func useCrashLog(dir string) {
	own, err := redirectStderr(dir)
	if own == nil {
		// Descriptor 2 is as it was. The fixed lines still go there.
		fmt.Fprintln(stderr, "companion-bridges: stderr could not be split from the crash log")
		return
	}
	stderr = own
	safe.SetOutput(own)
	if err != nil {
		fmt.Fprintln(stderr, "companion-bridges: the crash log did not open")
	}
}
