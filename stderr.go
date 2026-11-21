package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/safe"
)

// stderr is where the program's own fixed lines go. Before the data folder
// is open it is the process's stderr. After redirectStderr it is a saved
// copy of that descriptor, and descriptor 2 itself points at crash.log.
var stderr io.Writer = os.Stderr

const (
	crashLogName = "crash.log"
	// crashLogLimit is the size above which crash.log is emptied, at start
	// and at each check during a run.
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

// crashLogCheck is how often a running program looks at crash.log's size.
const crashLogCheck = 30 * time.Second

// trimCrashLog empties the crash log when it is over crashLogLimit and
// reports whether it did. Descriptor 2 was opened for appending, so what
// other code writes next starts the file again from its beginning.
func trimCrashLog(path string) bool {
	info, err := os.Stat(path)
	if err != nil || info.Size() <= crashLogLimit {
		return false
	}
	return os.Truncate(path, 0) == nil
}

// watchCrashLog keeps crash.log from growing without end during a run. It
// looks at the file every interval and empties it when it is over the limit,
// until stop closes.
//
// The Go runtime and the libraries write to descriptor 2 directly, so no
// writer of this program's sits in between to count bytes or refuse them. A
// pipe with a copying goroutine would give one, and would lose the report of
// the very crash the file is for: the runtime writes that report and ends
// the process before any goroutine runs again. So the file stays the direct
// target and is checked from the side. It can pass the limit by what other
// code writes within one interval, and it is emptied whole, so the lines
// kept are the newest ones.
func watchCrashLog(path string, every time.Duration, stop <-chan struct{}) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			trimCrashLog(path)
		case <-stop:
			return
		}
	}
}

// useCrashLog runs redirectStderr for serve and pair and sends the
// program's own lines, and the one line for a stopped panic, to the saved
// descriptor. With the crash log open, it starts the check that bounds the
// file for the rest of the run.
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
		return
	}
	path := filepath.Join(dir, crashLogName)
	safe.Go("the crash log check", func() { watchCrashLog(path, crashLogCheck, nil) })
}
