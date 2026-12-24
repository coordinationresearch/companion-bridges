// companion-bridges signs in to messaging services and passes their Chats
// and messages to Companion over JSON lines on stdin and stdout.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mdp/qrterminal/v3"

	"github.com/coordinationresearch/companion-bridges/internal/bridge"
	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/safe"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

const sourceURL = "https://github.com/coordinationresearch/companion-bridges"

// version and commit can be set at build time with -ldflags "-X main.commit=...".
// Without that, the commit comes from what the Go tool recorded.
var (
	version = "0.1.0"
	commit  = ""
)

func buildInfo() core.Build {
	c := commit
	if c == "" {
		c = "unknown"
		if info, ok := debug.ReadBuildInfo(); ok {
			modified := false
			for _, s := range info.Settings {
				switch s.Key {
				case "vcs.revision":
					c = s.Value
				case "vcs.modified":
					modified = s.Value == "true"
				}
			}
			if modified && c != "unknown" {
				c += "+changes"
			}
		}
	}
	return core.Build{Version: version, Commit: c, Source: sourceURL}
}

const usage = `companion-bridges serve --data <dir> [--off a,b]   answer JSON lines on stdin and stdout; --off names Networks to keep signed out
companion-bridges pair --data <dir>                sign in to WhatsApp from a terminal by QR code
companion-bridges --source                         print where the source is and the commit built
`

func main() {
	defer func() {
		if v := recover(); v != nil {
			safe.Report("the program", v)
			os.Exit(1)
		}
	}()
	if len(os.Args) < 2 {
		fmt.Fprint(stderr, usage)
		os.Exit(2)
	}
	switch os.Args[1] {
	case "--source", "source":
		b := buildInfo()
		fmt.Printf("%s\ncommit %s\n%s/tree/%s\n", b.Source, b.Commit, b.Source, b.Commit)
	case "--version", "version":
		b := buildInfo()
		fmt.Printf("companion-bridges %s (%s)\n", b.Version, b.Commit)
	case "serve":
		os.Exit(serve(os.Args[2:]))
	case "pair":
		os.Exit(pair(os.Args[2:]))
	default:
		fmt.Fprint(stderr, usage)
		os.Exit(2)
	}
}

type options struct {
	data     string
	debugLog string
	// off names the Networks that are off. serve alone takes it.
	off []string
}

func parse(name string, args []string) (options, bool) {
	var o options
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.data, "data", "", "folder that holds sign-ins and history, outside any repository")
	fs.StringVar(&o.debugLog, "debug-log", "", "file for the libraries' full logs, which hold IDs")
	var off string
	if name == "serve" {
		fs.StringVar(&off, "off", "", "Networks that are off, with commas between: their accounts keep their history and never connect")
	}
	if err := fs.Parse(args); err != nil || o.data == "" {
		fmt.Fprint(stderr, usage)
		return o, false
	}
	for _, network := range strings.Split(off, ",") {
		if network = strings.TrimSpace(network); network != "" {
			o.off = append(o.off, network)
		}
	}
	return o, true
}

// networks lists every Network this build carries. A new one is added here.
func networks(debug io.Writer) []core.Network {
	return []core.Network{
		&bridge.Network{Adapter: bridge.WhatsApp{Device: bridge.DeviceName(bridge.MacName())}, DebugLog: debug, CallLog: stderr},
		// The next three read Chats and history but write nothing yet, in the
		// order they ship.
		&bridge.Network{Adapter: bridge.NewInstagram(), DebugLog: debug, CallLog: stderr},
		&bridge.Network{Adapter: bridge.LinkedIn{}, DebugLog: debug, CallLog: stderr},
		&bridge.Network{Adapter: bridge.X{}, DebugLog: debug, CallLog: stderr},
		&bridge.Network{Adapter: bridge.Slack{}, DebugLog: debug, CallLog: stderr},
		&bridge.Network{Adapter: bridge.Roam{}, DebugLog: debug, CallLog: stderr},
	}
}

func openDebugLog(path string) (io.Writer, func()) {
	if path == "" {
		return nil, func() {}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		fmt.Fprintln(stderr, "companion-bridges: the debug log did not open")
		return nil, func() {}
	}
	store.EnsureFile(path)
	return f, func() { f.Close() }
}

// exitInUse is the exit code when another process holds the data folder.
const exitInUse = 3

// lockData takes the data folder for this process's life. On failure it
// prints one fixed line and returns the exit code to leave with.
func lockData(dir string) (*store.DirLock, int) {
	lock, err := store.LockDir(dir)
	switch {
	case err == nil:
		return lock, 0
	case errors.Is(err, store.ErrLocked):
		fmt.Fprintln(stderr, "companion-bridges: another companion-bridges is using this data folder")
		return nil, exitInUse
	default:
		fmt.Fprintln(stderr, "companion-bridges: the data folder did not open")
		return nil, 1
	}
}

func serve(args []string) int {
	o, ok := parse("serve", args)
	if !ok {
		return 2
	}
	lock, code := lockData(o.data)
	if lock == nil {
		return code
	}
	defer lock.Release()
	useCrashLog(o.data)
	debugLog, closeLog := openDebugLog(o.debugLog)
	defer closeLog()
	out := protocol.NewWriter(os.Stdout)
	svc, err := core.New(o.data, buildInfo(), out, stderr, networks(debugLog)...)
	if err != nil {
		fmt.Fprintln(stderr, "companion-bridges: the data folder did not open")
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// Before any folder opens, so no account on these Networks connects.
	svc.SetOff(0, o.off)
	// Accounts connect in the background, so hello answers at once.
	safe.Go("the start of accounts", func() {
		if err := svc.Start(ctx); err != nil {
			fmt.Fprintln(stderr, "companion-bridges: accounts did not start")
		}
	})
	done := make(chan struct{})
	input := &endReader{r: os.Stdin, ended: make(chan struct{})}
	safe.Go("the request loop", func() {
		// Returns when stdin closes, a shutdown request is answered or a
		// signal arrives, and the requests still running are answered. A
		// panic ends it too, and the program then exits.
		defer close(done)
		protocol.Serve(ctx, input, out, svc)
	})
	if !waitForRequests(done, stopWait, ctx.Done(), input.ended, svc.Stopped()) {
		fmt.Fprintln(stderr, "companion-bridges: stopping with requests still running")
	}
	closeService(svc)
	return 0
}

// stopWait is how long the program waits for running requests once it has
// a reason to stop: stdin closed, a shutdown request, SIGINT or SIGTERM.
const stopWait = 15 * time.Second

// closeWait is how long the program then waits for accounts to stop and
// close. With stopWait and the 3 seconds the service gives its own two
// stores after that, the whole exit takes at most 30 seconds.
const closeWait = 12 * time.Second

// closeService closes the service within closeWait. When the limit passes
// it prints one fixed line, and the caller exits with accounts still closing.
func closeService(svc *core.Service) {
	if !svc.CloseWithin(closeWait) {
		fmt.Fprintln(stderr, "companion-bridges: stopping with accounts still closing")
	}
}

// waitForRequests returns true when the request loop ended with every
// request answered, so no store closes under a write. Once any of the
// reasons to stop has come, it waits at most limit and then returns false:
// a request stuck on the Network does not hold the exit.
func waitForRequests(done <-chan struct{}, limit time.Duration, signal, inputEnded, shutdown <-chan struct{}) bool {
	select {
	case <-done:
		return true
	case <-signal:
	case <-inputEnded:
	case <-shutdown:
	}
	select {
	case <-done:
		return true
	case <-time.After(limit):
		return false
	}
}

// endReader passes reads through and closes ended at the first read that
// fails, which for stdin is its end. The request loop returns only after
// its running requests, so this is the one sign that input is over.
type endReader struct {
	r     io.Reader
	once  sync.Once
	ended chan struct{}
}

func (e *endReader) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err != nil {
		e.once.Do(func() { close(e.ended) })
	}
	return n, err
}

// pairView reads the events the service writes and shows them to a person.
type pairView struct {
	mu       sync.Mutex
	buf      bytes.Buffer
	complete chan string
	failed   chan struct{}
}

func (v *pairView) Write(p []byte) (int, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.buf.Write(p)
	for {
		line, err := v.buf.ReadBytes('\n')
		if err != nil {
			v.buf.Write(line) // an unfinished line waits for its end
			break
		}
		v.line(line)
	}
	return len(p), nil
}

func (v *pairView) line(line []byte) {
	var evt struct {
		Event string
		Data  struct {
			Step     *core.Step
			State    string
			Chats    int
			Messages int
			Percent  int
		}
	}
	if json.Unmarshal(line, &evt) != nil {
		return
	}
	switch evt.Event {
	case "login.step":
		if evt.Data.Step != nil {
			v.step(evt.Data.Step, line)
		}
	case "account.state":
		fmt.Printf("Account: %s\n", evt.Data.State)
	case "sync.progress":
		if evt.Data.Percent >= 0 {
			fmt.Printf("\rHistory: %d Chats, %d messages, phone says %d%%   ", evt.Data.Chats, evt.Data.Messages, evt.Data.Percent)
		} else {
			fmt.Printf("\rHistory: %d Chats, %d messages   ", evt.Data.Chats, evt.Data.Messages)
		}
	}
}

func (v *pairView) step(step *core.Step, raw []byte) {
	switch step.Type {
	case core.StepQR:
		fmt.Println()
		fmt.Println("On your phone: WhatsApp, Settings, Linked Devices, Link a Device. Scan this code.")
		qrterminal.GenerateHalfBlock(step.QR, qrterminal.L, os.Stdout)
		if step.ExpiresAt > 0 {
			fmt.Printf("This code lasts until %s. A new one follows.\n", time.UnixMilli(step.ExpiresAt).Format("15:04:05"))
		}
	case core.StepComplete:
		var full struct {
			Data struct{ Step struct{ Account string } }
		}
		json.Unmarshal(raw, &full)
		select {
		case v.complete <- full.Data.Step.Account:
		default:
		}
	case core.StepFailed:
		select {
		case v.failed <- struct{}{}:
		default:
		}
	}
}

func pair(args []string) int {
	o, ok := parse("pair", args)
	if !ok {
		return 2
	}
	lock, code := lockData(o.data)
	if lock == nil {
		return code
	}
	defer lock.Release()
	useCrashLog(o.data)
	debugLog, closeLog := openDebugLog(o.debugLog)
	defer closeLog()
	view := &pairView{complete: make(chan string, 1), failed: make(chan struct{}, 1)}
	svc, err := core.New(o.data, buildInfo(), protocol.NewWriter(view), stderr, networks(debugLog)...)
	if err != nil {
		fmt.Fprintln(stderr, "companion-bridges: the data folder did not open")
		return 1
	}
	defer closeService(svc)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := svc.Start(ctx); err != nil {
		fmt.Fprintln(stderr, "companion-bridges: accounts did not start")
		return 1
	}
	res, _ := svc.Handle(ctx, "accounts", nil)
	if b, _ := json.Marshal(res); bytes.Contains(b, []byte(`"network":"whatsapp"`)) {
		fmt.Println("WhatsApp is already signed in here. Leave this running to keep syncing, or press Ctrl-C.")
		<-ctx.Done()
		return 0
	}
	started, err := svc.Handle(ctx, "login.start", json.RawMessage(`{"network":"whatsapp","flow":"qr"}`))
	if err != nil {
		fmt.Fprintln(stderr, "companion-bridges: sign-in did not start ("+protocol.CodeOf(err)+")")
		return 1
	}
	// The first code comes back in the answer, later ones as events.
	if b, err := json.Marshal(started); err == nil {
		var first struct{ Step *core.Step }
		if json.Unmarshal(b, &first) == nil && first.Step != nil {
			view.mu.Lock()
			view.step(first.Step, nil)
			view.mu.Unlock()
		}
	}
	select {
	case account := <-view.complete:
		fmt.Printf("\nSigned in as %s. History is arriving; leave this running until the counts stop, then press Ctrl-C.\n", account)
		<-ctx.Done()
		fmt.Println()
		return 0
	case <-view.failed:
		fmt.Println("\nThe sign-in ended without a scan. Run the command again for new codes.")
		return 1
	case <-ctx.Done():
		fmt.Println()
		return 0
	}
}
