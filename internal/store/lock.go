package store

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// LockFile is the name of the file in the data folder that one process holds.
const LockFile = "lock"

// ErrLocked says another process holds the data folder.
var ErrLocked = errors.New("the data folder is in use by another process")

// DirLock is an exclusive hold on a data folder. The kernel drops it when
// the process ends, however it ends.
type DirLock struct{ f *os.File }

// LockDir takes the data folder for this process, or returns ErrLocked at
// once when another process has it. Two programs on one folder would run two
// clients on one linked device's keys.
func LockDir(dir string) (*DirLock, error) {
	if err := EnsureDir(dir); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, LockFile)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		f.Close()
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, err
	}
	return &DirLock{f: f}, nil
}

// Release gives the folder up.
func (l *DirLock) Release() {
	if l != nil && l.f != nil {
		syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
		l.f.Close()
		l.f = nil
	}
}
