// Package safe stops panics without printing them. Go's own report of a
// panic prints its value and a stack to stderr, and either can hold a name,
// a number, message text or an ID. The line printed here holds the panic's
// type and a fixed word for where it was stopped, and nothing else.
package safe

import (
	"fmt"
	"io"
	"os"
	"sync"
)

var (
	mu  sync.Mutex
	out io.Writer = os.Stderr
)

// SetOutput sends the lines to w and returns a function that puts the old
// writer back. Tests use it.
func SetOutput(w io.Writer) (restore func()) {
	mu.Lock()
	old := out
	out = w
	mu.Unlock()
	return func() {
		mu.Lock()
		out = old
		mu.Unlock()
	}
}

// Report prints the one fixed line for a panic with value v. where must be
// words written in the code, never data.
func Report(where string, v any) {
	mu.Lock()
	defer mu.Unlock()
	// %T prints the type of the value and never the value.
	fmt.Fprintf(out, "companion-bridges: a panic of type %T was stopped in %s\n", v, where)
}

// Catch is for defer: `defer safe.Catch("the reader")`. It stops a panic
// and reports it.
func Catch(where string) {
	if v := recover(); v != nil {
		Report(where, v)
	}
}

// Go runs fn on a new goroutine and stops a panic in it.
func Go(where string, fn func()) {
	go func() {
		defer Catch(where)
		fn()
	}()
}
