package core

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/safe"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

const (
	pendingPrefix = ".pending-"
	// asidePrefix names a folder set aside for its account. Binaries before
	// this one named such folders ".old-" and remove every ".old-" folder at
	// start without a join, so a folder this one keeps because its join failed
	// carries a name they leave alone. A ".old-" folder is renamed to this
	// prefix before its join is tried.
	asidePrefix       = ".aside-"
	legacyAsidePrefix = ".old-"
	// gonePrefix names a folder that history.delete is removing. Start
	// removes any such folder, and no binary opens one.
	gonePrefix = ".gone-"
	markerFile = "account"
	// keptFile marks an account folder that holds only kept history: the
	// account signed out and everything that could sign in or decrypt is gone.
	keptFile = "kept"
	idSep    = "##"
)

// Build says what the program is.
type Build struct {
	Version string
	Commit  string
	Source  string
}

// Service owns the data folder and answers every method.
type Service struct {
	dataDir  string
	build    Build
	networks map[string]Network
	order    []string
	journal  *store.Journal
	writes   *store.Writes
	out      *protocol.Writer
	log      io.Writer

	mu        sync.Mutex
	slots     []*slot
	logins    map[string]*slot
	closed    bool
	startDone chan struct{} // closes when Start returns; nil before Start
	ready     bool          // Start has tried every account folder
	failed    []failedFolder
	// unmarked holds the folders whose sign-out began but whose mark could
	// not be written. They open as history only, even once their Network is
	// on again, until a mark commits (rv-392840d-526d04ef).
	unmarked map[string]bool
	// failedNetworks names each Network whose own folder did not open at
	// start, so none of its accounts could be listed.
	failedNetworks []string
	starting       map[string]bool // Networks with a login.start between its check and its listing
	opening        map[string]bool // folders that openSlot is opening now
	// turns holds one lock per account ID. A sign-out, the join of a new
	// sign-in and history.delete each hold their account's lock throughout,
	// so none of them sees the folder half way through another.
	turns map[string]*sync.Mutex
	bg    sync.WaitGroup
	// off holds the Networks that are off, and offGen orders the lists that
	// SetOff was given.
	off    map[string]bool
	offGen int64

	stop     chan struct{}
	stopOnce sync.Once

	// checks is what contacts.check has asked each account's Network.
	checks checkBook
}

// failedFolder is an account folder that did not open at start.
type failedFolder struct {
	network, account, dir string
}

type slot struct {
	svc     *Service
	network string
	dir     string
	sess    Session
	st      *store.Store
	// kept is set for an account that signed out and kept its history. Its
	// Session is a KeptSession, and it never changes for the slot's life.
	kept bool
	// untold is set with kept when the Network was not told of the sign-out.
	untold bool
	// loginUses counts what is moving this sign-in on now: requests, and
	// waitLogin while it waits for the Network, which loginWaiting says.
	// loginEnded is set for good when the sign-in's Network went off before it
	// completed. Service.mu guards all three.
	loginUses    int
	loginWaiting bool
	loginEnded   bool
	// signingOff is set once the account's sign-out for a Network that is off
	// has begun. Service.mu guards it.
	signingOff bool

	mu    sync.Mutex
	state string
	code  string
	// chatEvents orders a Chat's changes against its going: ChatChanged
	// holds it from its read of the leave mark to its emit, and ChatGone
	// for its emit, so no change of a Chat follows its gone.
	chatEvents  sync.Mutex
	account     string
	loginID     string
	loginCancel context.CancelFunc
	lastStep    *Step
	progressAt  time.Time
	closed      bool
	// signedOff is set once the account is signed out here. A connector still
	// busy with its own sign-out then changes the account's state no more.
	signedOff bool
	// holding is set while the slot's account is not known: a sign-in whose
	// Network may have completed before the program has settled it. What the
	// Network sends meanwhile waits in held, and is sent with the account once
	// it is known, or dropped when the sign-in is not kept.
	holding bool
	held    []func()
	// untilSess holds the Chat changes the Network reports while the
	// Session opens, before the slot has it: a row read then would say no
	// write reaches any Chat (chatOut). They go once the Session is in place.
	untilSess []func()
	// typing limits typing lines, and is used under its own lock only.
	typing typingGate
}

// maxHeld bounds the events a slot holds while its account is not known.
// Past it they are dropped; a reader reads state afresh after a sign-in.
const maxHeld = 10000

// New opens the data folder. out may be nil when nothing listens for events.
func New(dataDir string, build Build, out *protocol.Writer, logw io.Writer, networks ...Network) (*Service, error) {
	if err := store.EnsureDir(dataDir); err != nil {
		return nil, err
	}
	journal, err := store.OpenJournal(filepath.Join(dataDir, "events.db"))
	if err != nil {
		return nil, err
	}
	writes, err := store.OpenWrites(filepath.Join(dataDir, "writes.db"))
	if err != nil {
		journal.Close()
		return nil, err
	}
	s := &Service{
		dataDir: dataDir, build: build, journal: journal, writes: writes, out: out, log: logw,
		checks:   checkBook{writes: writes},
		networks: map[string]Network{}, off: map[string]bool{}, logins: map[string]*slot{}, starting: map[string]bool{}, opening: map[string]bool{}, turns: map[string]*sync.Mutex{}, stop: make(chan struct{}),
	}
	for _, n := range networks {
		s.networks[n.Name()] = n
		s.order = append(s.order, n.Name())
	}
	return s, nil
}

// logf writes one fixed line to stderr. Callers pass only words chosen in
// this file: never a name, number, text or ID.
func (s *Service) logf(msg string) {
	if s.log != nil {
		fmt.Fprintln(s.log, "companion-bridges: "+msg)
	}
}

var errClosed = errors.New("the service is closed")

// takeTurn waits for an account's lock and returns its release.
func (s *Service) takeTurn(network, account string) func() {
	id := accountID(network, account)
	s.mu.Lock()
	turn := s.turns[id]
	if turn == nil {
		turn = &sync.Mutex{}
		s.turns[id] = turn
	}
	s.mu.Unlock()
	turn.Lock()
	return turn.Unlock
}

func (s *Service) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// Start opens every account folder under the data folder. It may run in
// the background: Close waits for it, and it opens no more folders once
// Close has begun.
func (s *Service) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.closed || s.startDone != nil {
		s.mu.Unlock()
		return errClosed
	}
	done := make(chan struct{})
	s.startDone = done
	s.mu.Unlock()
	defer close(done)
	s.openFolders(ctx)
	s.mu.Lock()
	cut := s.closed
	s.ready = !cut
	opened, failed, networks := len(s.slots), len(s.failed), len(s.failedNetworks)
	s.mu.Unlock()
	if !cut {
		// From here on an account that is not listed is not there, and one
		// that is listed has either opened or says why it did not. This holds
		// when a Network's whole folder failed too: every folder has been
		// tried, and a caller must not wait on ready for ever.
		s.emit("", "", "accounts.ready", map[string]any{"accounts": opened, "failed": failed, "failed_networks": networks})
	}
	return nil
}

// networkFolder makes sure a Network's folder is there and lists it.
func networkFolder(base string) ([]os.DirEntry, error) {
	if err := store.EnsureDir(base); err != nil {
		return nil, err
	}
	return os.ReadDir(base)
}

func (s *Service) openFolders(ctx context.Context) {
	for _, name := range s.order {
		base := filepath.Join(s.dataDir, name)
		entries, err := networkFolder(base)
		if err != nil {
			// The Network's accounts cannot be listed, so none is named. The
			// other Networks still open, and Start still ends as ready.
			s.logf("a network folder did not open")
			s.mu.Lock()
			s.failedNetworks = append(s.failedNetworks, name)
			s.mu.Unlock()
			s.emit(name, "", "account.state", map[string]any{"state": StateError, "code": StateCodeFolderDidNotOpen})
			continue
		}
		if s.isClosed() {
			return
		}
		// Every folder a sign-in left behind is settled before any account
		// folder is listed. Settling renames folders, so a list read before it
		// can name one directory twice, and that directory would open twice.
		inPlace, replaced := s.settleFolders(base, entries)
		if entries, err = os.ReadDir(base); err != nil {
			s.logf("a network folder did not open")
			s.mu.Lock()
			s.failedNetworks = append(s.failedNetworks, name)
			s.mu.Unlock()
			s.emit(name, "", "account.state", map[string]any{"state": StateError, "code": StateCodeFolderDidNotOpen})
			continue
		}
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			if s.isClosed() {
				return
			}
			folder := e.Name()
			if strings.HasPrefix(folder, ".") && !inPlace[folder] {
				continue
			}
			if replaced[folder] {
				// A finished sign-in took this account's place and the folder
				// could not be moved aside. It is not the account any more.
				continue
			}
			dir := filepath.Join(base, folder)
			if _, err := s.openSlot(ctx, name, dir); err != nil && !errors.Is(err, errClosed) {
				if errors.Is(err, errOpenTwice) {
					s.logf("an account folder was already open")
					continue
				}
				s.logf("an account folder did not open")
				if strings.HasPrefix(folder, ".") {
					continue // a sign-in that never finished names no account
				}
				// The account is listed with a failure, so it never reads
				// as connecting forever.
				s.mu.Lock()
				s.failed = append(s.failed, failedFolder{network: name, account: folder, dir: dir})
				s.mu.Unlock()
				s.emit(name, accountID(name, folder), "account.state", map[string]any{"state": StateError, "code": StateCodeFolderDidNotOpen})
			}
		}
	}
}

// renameDir moves a folder. A test makes it fail.
var renameDir = os.Rename

// settleFolders deals with every folder in a Network's folder that a sign-in
// left behind, before any database in them is open. It removes the folders
// set aside and the pending folders whose sign-in never finished, and gives
// each finished sign-in's folder its account name.
//
// inPlace names the pending folders that could not be renamed and so open
// where they are. replaced names the accounts whose old folder could not be
// moved out of the way of such a sign-in: that folder must not open, or the
// account would be open twice.
func (s *Service) settleFolders(base string, entries []os.DirEntry) (inPlace, replaced map[string]bool) {
	inPlace, replaced = map[string]bool{}, map[string]bool{}
	type pending struct {
		folder string
		marked time.Time
	}
	finished := map[string]pending{}
	var accounts, asides []string
	for _, e := range entries {
		folder := e.Name()
		if !e.IsDir() {
			continue
		}
		if strings.HasPrefix(folder, gonePrefix) {
			// A history.delete stopped part way. What it deleted stays deleted.
			if os.RemoveAll(filepath.Join(base, folder)) != nil {
				s.logf("a removed account folder could not be removed")
			}
			continue
		}
		if isAside(folder) {
			// A folder moved aside by a newer sign-in, and the stop came before
			// it was removed. It is joined to the account below, because a
			// binary from before this one moved folders aside with no join.
			// One with the older name gets this binary's first, so an older
			// binary run later does not remove it if the join fails.
			if rest, ok := strings.CutPrefix(folder, legacyAsidePrefix); ok {
				if renameDir(filepath.Join(base, folder), filepath.Join(base, asidePrefix+rest)) == nil {
					folder = asidePrefix + rest
				} else {
					s.logf("a folder set aside could not be renamed")
				}
			}
			asides = append(asides, folder)
			continue
		}
		if !strings.HasPrefix(folder, pendingPrefix) {
			continue
		}
		dir := filepath.Join(base, folder)
		marker := filepath.Join(dir, markerFile)
		text, err := os.ReadFile(marker)
		account := strings.TrimSpace(string(text))
		info, statErr := os.Stat(marker)
		if err != nil || statErr != nil || !validAccount(account) {
			os.RemoveAll(dir)
			continue
		}
		// Two finished sign-ins for one account: the one marked last is the
		// account, and the other holds an older device's keys and history. It
		// is set aside, and its history joins the account below.
		p := pending{folder: folder, marked: info.ModTime()}
		loser := ""
		if other, ok := finished[account]; !ok {
			accounts = append(accounts, account)
		} else if other.marked.After(p.marked) {
			loser = folder
		} else {
			loser = other.folder
		}
		if loser != "" {
			if aside := s.moveAside(base, loser, account); aside != "" {
				asides = append(asides, aside)
			}
			if loser == folder {
				continue
			}
		}
		finished[account] = p
	}
	homes := map[string]string{}
	for _, account := range accounts {
		folder := finished[account].folder
		if !s.settlePending(base, folder, account) {
			inPlace[folder], replaced[account] = true, true
			homes[account] = filepath.Join(base, folder)
		}
	}
	for _, aside := range asides {
		s.settleAside(base, aside, homes)
	}
	return inPlace, replaced
}

// moveAside renames a folder in base to a name set aside for account and
// returns that name, or "" when it could not be moved.
func (s *Service) moveAside(base, folder, account string) string {
	aside := fmt.Sprintf("%s%s-%d", asidePrefix, account, time.Now().UnixNano())
	if renameDir(filepath.Join(base, folder), filepath.Join(base, aside)) != nil {
		s.logf("an older account folder could not be moved aside")
		return ""
	}
	return aside
}

// isAside reports whether a folder's name is one set aside, by this binary
// or by an older one.
func isAside(folder string) bool {
	return strings.HasPrefix(folder, asidePrefix) || strings.HasPrefix(folder, legacyAsidePrefix)
}

// asideAccount returns the account a folder set aside belongs to: its name
// without the prefix and the time after the last "-".
func asideAccount(folder string) string {
	if !isAside(folder) {
		return ""
	}
	name := strings.TrimPrefix(strings.TrimPrefix(folder, asidePrefix), legacyAsidePrefix)
	i := strings.LastIndex(name, "-")
	if i <= 0 {
		return ""
	}
	return name[:i]
}

// settleAside joins a folder set aside to its account's folder and then
// removes it. homes names an account whose sign-in opens from its own
// pending folder. With no folder for the account, the one set aside becomes
// its kept history. When anything fails the folder stays as it is, is never
// opened, and the next start tries again: its history is never removed
// without a join.
func (s *Service) settleAside(base, folder string, homes map[string]string) {
	dir := filepath.Join(base, folder)
	account := asideAccount(folder)
	if !validAccount(account) {
		s.logf("a folder set aside names no account")
		return
	}
	home := homes[account]
	if home == "" {
		home = filepath.Join(base, account)
	}
	if _, err := os.Stat(home); err != nil {
		m, err := readMark(dir)
		if err == nil {
			err = writeMark(dir, account, m.untold)
		}
		if err != nil {
			s.logf("a folder set aside could not be marked")
			return
		}
		if removeKeys(dir) != nil || renameDir(dir, home) != nil {
			s.logf("a folder set aside could not be kept")
		}
		return
	}
	if joinFolders(home, dir) != nil {
		s.logf("a folder set aside could not be joined")
		return
	}
	s.removeAside(dir)
}

// settlePending gives a finished sign-in's folder its account name, after
// joining the history of an older folder of that name and moving it aside.
// It reports false when the pending folder still has its own name.
func (s *Service) settlePending(base, folder, account string) bool {
	target := filepath.Join(base, account)
	aside := ""
	if _, err := os.Stat(target); err == nil {
		// The account's old folder, signed in, signed out or kept, holds its
		// history. The history joins this sign-in before the old folder goes.
		// When that fails neither folder loses anything, and the next start
		// tries again.
		if joinFolders(filepath.Join(base, folder), target) != nil {
			s.logf("an account's history could not be joined to a new sign-in")
			return false
		}
		aside = filepath.Join(base, fmt.Sprintf("%s%s-%d", asidePrefix, account, time.Now().Unix()))
		if renameDir(target, aside) != nil {
			s.logf("an older account folder could not be moved aside")
			return false
		}
	}
	settled := renameDir(filepath.Join(base, folder), target) == nil
	if aside != "" {
		s.removeAside(aside)
	}
	return settled
}

// joinFolders copies the history in the account folder from into the
// account folder to. Neither store is open. Each file is opened by one
// store at a time: from is brought to this layout and closed before the join
// reads it.
func joinFolders(to, from string) error {
	if hasStore(from) {
		if err := store.Upgrade(filepath.Join(from, "messages.db")); err != nil {
			return err
		}
		st, err := store.Open(filepath.Join(to, "messages.db"))
		if err != nil {
			return err
		}
		err = st.JoinHistory(filepath.Join(from, "messages.db"))
		if closeErr := st.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return err
		}
	}
	return store.JoinFiles(from, to)
}

// hasStore reports whether an account folder holds a messages.db. A folder
// without one has no history to join.
func hasStore(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "messages.db"))
	return err == nil
}

// setAside moves a folder that a newer sign-in replaced out of the account's
// place and removes it. When the move fails, a pending folder loses its
// marker, so the next start removes it and never takes it for the account.
func (s *Service) setAside(dir, account string) {
	aside := filepath.Join(filepath.Dir(dir), fmt.Sprintf("%s%s-%d", asidePrefix, account, time.Now().UnixNano()))
	if renameDir(dir, aside) != nil {
		s.logf("an older account folder could not be moved aside")
		if strings.HasPrefix(filepath.Base(dir), pendingPrefix) {
			os.Remove(filepath.Join(dir, markerFile))
		}
		return
	}
	s.removeAside(aside)
}

// removeAside deletes an account folder that a newer sign-in replaced. It
// holds the old linked device's keys, so it does not outlive the sign-in.
func (s *Service) removeAside(dir string) {
	if !isAside(filepath.Base(dir)) {
		return
	}
	if os.RemoveAll(dir) != nil {
		s.logf("an older account folder could not be removed")
	}
}

// validAccount reports whether a Network's account name can name a folder
// and sit inside an ID. An empty name, a name that starts with a dot, and a
// name that holds "#", "/", a backslash or a control character are refused:
// "#" would split a Chat ID in the wrong place, and the rest would name
// another folder or hide this one.
func validAccount(a string) bool {
	if a == "" || strings.HasPrefix(a, ".") || !utf8.ValidString(a) {
		return false
	}
	for _, r := range a {
		if r == '#' || r == '/' || r == '\\' || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// isKept reports whether the program marked an account folder as one that
// holds only kept history.
func isKept(dir string) bool {
	m, err := readMark(dir)
	return err == nil && m.kept
}

// keptNames are the only entries a folder with kept history holds: the
// Chats and messages, the files fetched for them, and the folder's markers.
var keptNames = map[string]bool{
	"messages.db": true, "messages.db-wal": true, "messages.db-shm": true,
	"files": true, keptFile: true, markerFile: true,
}

// removeKeys removes everything in an account folder but its history. What
// goes is everything that could sign in or decrypt: the Network's sign-in,
// its device keys and session store, and the bridge's own database, which
// holds them. It names what stays, not what goes, so a file a connector adds
// later goes too.
func removeKeys(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var first error
	for _, e := range entries {
		if keptNames[e.Name()] {
			continue
		}
		if err := removeKey(filepath.Join(dir, e.Name())); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// errOpenTwice refuses a second slot for a folder or an account that has one.
var errOpenTwice = errors.New("the folder or the account is already open")

// openSlot opens one account folder. One folder has one slot and one account
// has one slot: a second would be a second client on the same database or
// with the same device keys, so it is refused before any database opens.
func (s *Service) openSlot(ctx context.Context, network, dir string) (*slot, error) {
	dir = filepath.Clean(dir)
	s.mu.Lock()
	taken := s.opening[dir]
	for _, other := range s.slots {
		taken = taken || other.dir == dir
	}
	if taken {
		s.mu.Unlock()
		return nil, errOpenTwice
	}
	s.opening[dir] = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.opening, dir)
		s.mu.Unlock()
	}()
	if err := store.EnsureDir(dir); err != nil {
		return nil, err
	}
	// A sign-out stopped before it removed the keys finishes here, and an
	// account whose Network is off is signed out here, before anything opens.
	m, fresh, err := s.settleMark(network, dir)
	if err != nil {
		return nil, err
	}
	kept := m.kept
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		return nil, err
	}
	sl := &slot{svc: s, network: network, dir: dir, st: st, state: StateSignedOut, kept: kept, untold: m.untold}
	// A settled folder is named after its account, so events sent while the
	// Session opens already carry it.
	if base := filepath.Base(dir); !strings.HasPrefix(base, ".") {
		sl.account = base
	} else if kept {
		sl.account = folderAccount(dir)
	}
	sl.holding = sl.account == ""
	var sess Session
	if kept {
		sess, err = s.networks[network].OpenKept(ctx, dir, st, sl.account)
	} else {
		sess, err = s.networks[network].Open(ctx, dir, st, sl)
	}
	if err != nil {
		st.Close()
		return nil, err
	}
	sl.mu.Lock()
	sl.sess = sess
	account := sess.Account()
	if account != "" {
		sl.account = account
	}
	waiting := sl.untilSess
	sl.untilSess = nil
	sl.mu.Unlock()
	for _, fn := range waiting {
		fn()
	}
	if account != "" && !validAccount(account) {
		sl.close()
		return nil, errors.New("the Network gave an account name the program refuses")
	}
	s.mu.Lock()
	if s.closed {
		// Close has taken its list of slots, so this one closes here.
		s.mu.Unlock()
		sl.close()
		return nil, errClosed
	}
	for _, other := range s.slots {
		if account != "" && other.network == network && other.accountName() == account {
			s.mu.Unlock()
			sl.close()
			return nil, errOpenTwice
		}
	}
	s.slots = append(s.slots, sl)
	// The Network may have gone off while the Session opened. A sign-in that
	// names no account yet is loginStart's to end.
	s.signOutIfOff(sl)
	s.mu.Unlock()
	if account != "" {
		sl.release()
	}
	if fresh {
		s.emit(network, accountID(network, account), "account.state", keptState(sl.untold))
	}
	return sl, nil
}

// sink sends an event the Network caused, by running fn, or holds it while
// the slot's account is not known. Without the account the event would name
// none, so history.delete could not find it and its Chat IDs would be wrong.
func (sl *slot) sink(fn func()) {
	sl.mu.Lock()
	if sl.holding {
		if !sl.closed && len(sl.held) < maxHeld {
			sl.held = append(sl.held, fn)
		}
		sl.mu.Unlock()
		return
	}
	sl.mu.Unlock()
	fn()
}

// release sends the events held while the account was not known, in the
// order they came, now that it is. One that comes meanwhile waits its turn.
func (sl *slot) release() {
	for {
		sl.mu.Lock()
		fns := sl.held
		sl.held = nil
		if len(fns) == 0 || sl.closed {
			sl.held, sl.holding = nil, sl.closed
			sl.mu.Unlock()
			return
		}
		sl.mu.Unlock()
		for _, fn := range fns {
			func() {
				defer safe.Catch("an event from the Network")
				fn()
			}()
		}
	}
}

func (sl *slot) close() {
	sl.mu.Lock()
	if sl.closed {
		sl.mu.Unlock()
		return
	}
	sl.closed = true
	// Events held for an account that was never known are dropped.
	sl.held = nil
	cancel := sl.loginCancel
	sl.mu.Unlock()
	sl.typing.stop()
	if cancel != nil {
		cancel()
	}
	sl.sess.Close()
	sl.st.Close()
}

func (s *Service) dropSlot(sl *slot) {
	s.unlist(sl)
	sl.close()
}

// unlist takes a slot off the lists of open accounts and running sign-ins.
func (s *Service) unlist(sl *slot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, other := range s.slots {
		if other == sl {
			s.slots = append(s.slots[:i], s.slots[i+1:]...)
			break
		}
	}
	for id, other := range s.logins {
		if other == sl {
			delete(s.logins, id)
		}
	}
}

// Close stops every Session. It first waits for a Start that is still
// opening folders, so no Session opens after its store has closed, and it
// ends only when the sign-ins it was waiting on have let go.
func (s *Service) Close() { s.closeBy(nil) }

// storeGrace is how long CloseWithin gives events.db and writes.db to close
// once its limit has passed.
const storeGrace = 3 * time.Second

// CloseWithin is Close with a bound, for the program's exit. It reports
// false when limit passed first. By then every account whose bridge stopped
// in time has closed its store, and events.db and writes.db have closed too.
// An account whose bridge is still stopping keeps its store open, because a
// bridge never runs on a closed store, and the process ends with it. Nothing
// is lost that way: every write that was answered is already in its file.
func (s *Service) CloseWithin(limit time.Duration) bool {
	late := make(chan struct{})
	timer := time.AfterFunc(limit, func() { close(late) })
	defer timer.Stop()
	return s.closeBy(late)
}

// closeBy closes everything and reports whether it all ended before late
// closed. A nil late never comes.
func (s *Service) closeBy(late <-chan struct{}) bool {
	s.mu.Lock()
	s.closed = true
	started := s.startDone
	slots := append([]*slot(nil), s.slots...)
	s.slots = nil
	s.mu.Unlock()
	// No slot joins the list once closed is set: a folder that Start is still
	// opening closes itself in openSlot. So the slots close while Start ends,
	// each on its own goroutine, and one that hangs holds up no other.
	var closing sync.WaitGroup
	for _, sl := range slots {
		closing.Add(1)
		go func() {
			defer closing.Done()
			defer safe.Catch("the close of an account")
			sl.close()
		}()
	}
	ended := make(chan struct{})
	go func() {
		if started != nil {
			<-started
		}
		closing.Wait()
		s.bg.Wait()
		close(ended)
	}()
	inTime := true
	select {
	case <-ended:
	case <-late:
		inTime = false
	}
	stores := make(chan struct{})
	go func() {
		s.writes.Close()
		s.journal.Close()
		close(stores)
	}()
	if inTime {
		<-stores
		return true
	}
	select {
	case <-stores:
	case <-time.After(storeGrace):
	}
	return false
}

// background runs fn on its own goroutine, which Close waits for.
func (s *Service) background(fn func()) {
	s.bg.Add(1)
	go func() {
		defer s.bg.Done()
		defer safe.Catch("a background task")
		fn()
	}()
}

// Stopped closes when shutdown was asked for.
func (s *Service) Stopped() <-chan struct{} { return s.stop }

// ---------- IDs ----------

func accountID(network, account string) string { return network + ":" + account }

func chatID(network, account, chat string) string {
	return network + idSep + account + idSep + chat
}

func parseChatID(id string) (network, account, chat string, ok bool) {
	parts := strings.SplitN(id, idSep, 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", "", false
	}
	return parts[0], parts[1], parts[2], true
}

func (sl *slot) accountName() string {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	return sl.account
}

func (s *Service) slotFor(network, account string) *slot {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sl := range s.slots {
		if sl.network == network && account != "" && sl.accountName() == account {
			return sl
		}
	}
	return nil
}

// slotAt returns the slot that has a folder open, or nil.
func (s *Service) slotAt(dir string) *slot {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sl := range s.slots {
		if sl.dir == dir {
			return sl
		}
	}
	return nil
}

func (s *Service) slotForAccountID(id string) (*slot, error) {
	network, account, ok := strings.Cut(id, ":")
	if !ok {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	if _, known := s.networks[network]; !known {
		return nil, protocol.Err(protocol.CodeUnknownNetwork)
	}
	sl := s.slotFor(network, account)
	if sl == nil {
		return nil, protocol.Err(protocol.CodeUnknownAccount)
	}
	return sl, nil
}

func (s *Service) slotForChat(id string) (*slot, string, error) {
	network, account, chat, ok := parseChatID(id)
	if !ok {
		return nil, "", protocol.Err(protocol.CodeBadRequest)
	}
	if _, known := s.networks[network]; !known {
		return nil, "", protocol.Err(protocol.CodeUnknownNetwork)
	}
	sl := s.slotFor(network, account)
	if sl == nil {
		return nil, "", protocol.Err(protocol.CodeUnknownAccount)
	}
	return sl, chat, nil
}

// ---------- events ----------

func (s *Service) emit(network, account, event string, data any) {
	_, err := s.journal.Append(event, network, account, data, func(ev protocol.Event) {
		if s.out != nil {
			s.out.WriteJSON(ev)
		}
	})
	if err != nil {
		s.logf("an event was not stored")
	}
}

func (sl *slot) emit(event string, data any) {
	account := sl.accountName()
	if account != "" {
		account = accountID(sl.network, account)
	}
	sl.svc.emit(sl.network, account, event, data)
}

// Where a Chat's name came from.
const (
	NameFromNetwork = "network" // the Network named the Chat
	NameFromMember  = "member"  // a one-to-one Chat named after its other member
	NameNone        = "none"    // nothing names the Chat, and name is empty
)

type chatOut struct {
	ID      string `json:"id"`
	Account string `json:"account"`
	store.Chat
	OwnChat bool `json:"own_chat"`
	// CreatedChat is true for a Chat a chats.create on the account gave,
	// which writes reach on a Network whose writes say created_chats.
	CreatedChat bool `json:"created_chat,omitempty"`
	// Writable is whether guardChat lets a write through to this Chat now:
	// false for a message request, which no write but markRead, and on
	// LinkedIn a text send, may reach. Absent on a Network whose writes
	// reach only the own Chat or created Chats.
	Writable *bool `json:"writable,omitempty"`
	// Sendable is whether guardSend lets a text send the Owner pressed
	// through to this Chat now: Writable's answer, and true for a LinkedIn
	// message request too, which the send accepts. A send nobody pressed
	// reads Writable. Absent where Writable is.
	Sendable *bool `json:"sendable,omitempty"`
	// Readable is whether guardRead lets markRead through to this Chat now:
	// Writable's answer, and true for a message request the Network sent
	// too, since a read mark never accepts one. Absent where Writable is.
	Readable *bool `json:"readable,omitempty"`
	// CanLeave is true when chats.leave may take the account out of this
	// Chat now (guardLeave): a group or a channel of a kind its Network
	// lets the account leave. Absent when false.
	CanLeave bool `json:"can_leave,omitempty"`
	// Left is true for a Chat the account left through chats.leave. Its
	// history stays, chats.get still answers, and chats.list leaves it out.
	Left bool `json:"left,omitempty"`
	// NameSource says where name came from, so an empty name is never
	// mistaken for a name that has not loaded.
	NameSource  string `json:"name_source"`
	MemberCount int    `json:"member_count"`
	// MemberNames is up to four names of members other than the account, so
	// a group row reads without chats.get.
	MemberNames []string `json:"member_names,omitempty"`
	// Avatar names the Chat's picture for file.get. It changes when the
	// picture does.
	Avatar   string   `json:"avatar,omitempty"`
	ReadUpTo *readOut `json:"read_up_to,omitempty"`
	// UnreadMentions counts the Chat's unread messages that mention the
	// account, on a Network that marks mentions (MentionMarker). Elsewhere
	// it is absent.
	UnreadMentions *int     `json:"unread_mentions,omitempty"`
	Last           *lastOut `json:"last,omitempty"`
	// Members is set by chats.get only.
	Members []memberOut `json:"members,omitempty"`
}

// readOut is the newest message the account has read in a Chat, on any of
// its devices, and that message's time.
type readOut struct {
	ID string `json:"id"`
	TS int64  `json:"ts"`
}

// avatarName is the opaque name chats.list gives a Chat's avatar URI.
func avatarName(uri string) string {
	sum := sha256.Sum256([]byte(uri))
	return "a" + hex.EncodeToString(sum[:16])
}

// lastOut is a Chat's newest stored message, as a Chat row shows it.
type lastOut struct {
	ID           string  `json:"id"`
	Part         string  `json:"part,omitempty"`
	TS           int64   `json:"ts"`
	Sender       string  `json:"sender"`
	SenderName   string  `json:"sender_name,omitempty"`
	SenderHandle *Handle `json:"sender_handle,omitempty"`
	FromMe       bool    `json:"from_me"`
	Kind         string  `json:"kind"`
	Text         string  `json:"text"`
	Gone         bool    `json:"gone,omitempty"`
}

type memberOut struct {
	ID     string `json:"id"`
	Name   string `json:"name,omitempty"`
	IsSelf bool   `json:"is_self"`
	Handle Handle `json:"handle"`
	// Avatar names the member's picture for file.get with the Chat and the
	// member. It changes when the picture does.
	Avatar string `json:"avatar,omitempty"`
}

type reactionOut struct {
	store.Reaction
	SenderName string  `json:"sender_name,omitempty"`
	Handle     *Handle `json:"handle,omitempty"`
	// Name is a custom emoji's shortcode with no colons, and Image names
	// its picture for file.get with the Chat and the reaction's emoji. Both
	// are absent for an emoji that is a character.
	Name  string `json:"name,omitempty"`
	Image string `json:"image,omitempty"`
}

// emojiImageName is the opaque name messages give a custom emoji's picture
// URI.
func emojiImageName(uri string) string {
	sum := sha256.Sum256([]byte(uri))
	return "e" + hex.EncodeToString(sum[:16])
}

// reactionPicture is a reaction key's custom emoji as the Session knows it,
// or "" for both.
func (sl *slot) reactionPicture(ctx context.Context, chat, key string) (name, uri string) {
	if rp, ok := sl.sess.(ReactionPictures); ok && key != "" {
		return rp.ReactionPicture(ctx, chat, key)
	}
	return "", ""
}

type messageOut struct {
	Chat string `json:"chat"`
	store.Message
	SenderName   string  `json:"sender_name,omitempty"`
	SenderHandle *Handle `json:"sender_handle,omitempty"`
	// SenderAvatar names the sender's picture for file.get with the Chat and
	// the sender as member, as a member's avatar does. A sender need not be
	// in the Chat's member list: Slack's connector stores at most 5 members
	// of a channel, and a bot can post without being one.
	SenderAvatar string `json:"sender_avatar,omitempty"`
	// Reactions takes the place of the stored list, with each sender's Handle.
	Reactions []reactionOut `json:"reactions,omitempty"`
}

// handle asks the Network's own rule what a user ID is. An empty ID, which
// a notice from the Network itself has, gets no Handle.
func (sl *slot) handle(user string) *Handle {
	if user == "" {
		return nil
	}
	h := NetworkIDHandle(user)
	if sl.sess != nil {
		h = sl.sess.Handle(user)
	}
	return &h
}

func (sl *slot) memberOut(ctx context.Context, m store.Member) memberOut {
	out := memberOut{ID: m.ID, Name: sl.st.ContactName(m.ID), IsSelf: m.Self, Handle: NetworkIDHandle(m.ID)}
	if h := sl.handle(m.ID); h != nil {
		out.Handle = *h
	}
	if uri := sl.memberAvatar(ctx, m.ID); uri != "" {
		out.Avatar = avatarName(uri)
	}
	return out
}

// memberAvatar is a member's picture as the Session knows it, or "".
func (sl *slot) memberAvatar(ctx context.Context, user string) string {
	if mp, ok := sl.sess.(MemberPictures); ok && user != "" {
		return mp.MemberAvatar(ctx, user)
	}
	return ""
}

func (sl *slot) chatOut(c store.Chat) (chatOut, error) {
	account := sl.accountName()
	out := chatOut{ID: chatID(sl.network, account, c.ID), Account: accountID(sl.network, account), Chat: c, OwnChat: sl.sess != nil && sl.sess.IsOwnChat(c.ID)}
	if cc, ok := sl.sess.(CreatedChats); ok && !out.OwnChat && reachesCreatedChats(WritesOf(sl.svc.networks[sl.network])) {
		out.CreatedChat = cc.IsCreatedChat(c.ID)
	}
	if reachesSentChats(WritesOf(sl.svc.networks[sl.network])) {
		writable := sl.sess != nil && sl.svc.guardChat(sl, c.ID) == nil
		out.Writable = &writable
		sendable := sl.sess != nil && sl.svc.guardSend(sl, c.ID) == nil
		out.Sendable = &sendable
		readable := sl.sess != nil && sl.svc.guardRead(sl, c.ID) == nil
		out.Readable = &readable
	}
	out.Left = sl.st.LeaveState(c.ID) == store.Left
	out.CanLeave = !out.Left && sl.svc.guardLeave(sl, c.ID) == nil
	out.MemberCount, _ = sl.st.MemberCount(c.ID)
	out.MemberNames, _ = sl.st.MemberNames(c.ID, 4)
	if c.Avatar != "" {
		out.Avatar = avatarName(c.Avatar)
	}
	if c.ReadID != "" {
		out.ReadUpTo = &readOut{ID: c.ReadID, TS: c.ReadTS}
	}
	if marksMentions(sl.svc.networks[sl.network]) {
		n, err := sl.st.UnreadMentions(c.ID)
		if err != nil {
			return chatOut{}, err
		}
		out.UnreadMentions = &n
	}
	out.Name, out.NameSource = sl.chatName(c)
	// The newest message is read when the answer is made, so it is right
	// after an edit, a removal and a run of history without any bookkeeping.
	if m, err := sl.st.NewestMessage(c.ID); err == nil && m != nil {
		out.Last = &lastOut{ID: m.ID, Part: m.Part, TS: m.TS, Sender: m.Sender, SenderName: sl.st.ContactName(m.Sender),
			SenderHandle: sl.handle(m.Sender), FromMe: m.FromMe, Kind: m.Kind, Text: m.Text, Gone: m.Gone}
	}
	return out, nil
}

// chatName returns a Chat's name and where it came from. A one-to-one Chat
// the Network did not name takes the name of its one other member when that
// is known. Nothing is made up from an ID.
func (sl *slot) chatName(c store.Chat) (name, source string) {
	if c.Name != "" {
		return c.Name, NameFromNetwork
	}
	if c.Kind != "dm" {
		return "", NameNone
	}
	members, err := sl.st.Members(c.ID)
	if err != nil {
		return "", NameNone
	}
	other := ""
	for _, m := range members {
		if m.Self {
			continue
		}
		if other != "" {
			return "", NameNone // more than one other member: not a name to guess
		}
		other = m.ID
	}
	if other != "" {
		if name := sl.st.ContactName(other); name != "" {
			return name, NameFromMember
		}
	}
	return "", NameNone
}

func (sl *slot) messageOut(m store.Message) messageOut {
	out := messageOut{Chat: chatID(sl.network, sl.accountName(), m.Chat), Message: m, SenderName: sl.st.ContactName(m.Sender), SenderHandle: sl.handle(m.Sender)}
	if uri := sl.memberAvatar(context.Background(), m.Sender); uri != "" {
		out.SenderAvatar = avatarName(uri)
	}
	for _, r := range m.Reactions {
		ro := reactionOut{Reaction: r, SenderName: sl.st.ContactName(r.Sender), Handle: sl.handle(r.Sender)}
		if name, uri := sl.reactionPicture(context.Background(), m.Chat, r.Emoji); uri != "" {
			ro.Name, ro.Image = name, emojiImageName(uri)
		}
		out.Reactions = append(out.Reactions, ro)
	}
	return out
}

// State implements Sink.
func (sl *slot) State(state, code string) {
	defer safe.Catch("an event from the Network")
	code = FixedStateCode(code)
	sl.mu.Lock()
	if sl.signedOff {
		sl.mu.Unlock()
		return
	}
	same := sl.state == state && sl.code == code
	sl.state, sl.code = state, code
	sl.mu.Unlock()
	if !same {
		sl.sink(func() { sl.emit("account.state", map[string]any{"state": state, "code": code}) })
	}
}

// ChatChanged implements Sink. A Chat the account left sends nothing: a
// change the Network reports after the leave would list it again. The
// Network putting the account back clears the mark first (store.Return), so
// that Chat's created goes out. The Session stores a leave before it calls
// ChatGone, so a change either goes out before the gone or finds the Chat
// left (chatEvents).
func (sl *slot) ChatChanged(chat, reason string) {
	defer safe.Catch("an event from the Network")
	sl.mu.Lock()
	if sl.sess == nil {
		// The Session is still opening: the row waits for it (untilSess).
		if !sl.closed && len(sl.untilSess) < maxHeld {
			sl.untilSess = append(sl.untilSess, func() { sl.ChatChanged(chat, reason) })
		}
		sl.mu.Unlock()
		return
	}
	sl.mu.Unlock()
	sl.sink(func() {
		sl.chatEvents.Lock()
		defer sl.chatEvents.Unlock()
		c, err := sl.st.GetChat(chat)
		if err != nil || c == nil || sl.st.LeaveState(chat) == store.Left {
			return
		}
		out, err := sl.chatOut(*c)
		if err != nil {
			return
		}
		sl.emit("chat.changed", map[string]any{"chat": out, "reason": reason})
	})
}

// ChatGone implements Sink.
func (sl *slot) ChatGone(chat string) {
	defer safe.Catch("an event from the Network")
	sl.sink(func() {
		sl.chatEvents.Lock()
		defer sl.chatEvents.Unlock()
		sl.emit("chat.changed", map[string]any{"chat": map[string]any{"id": chatID(sl.network, sl.accountName(), chat)}, "reason": "gone"})
	})
}

// MessageNew implements Sink.
func (sl *slot) MessageNew(m store.Message) {
	defer safe.Catch("an event from the Network")
	sl.sink(func() { sl.emit("message.new", map[string]any{"message": sl.messageOut(m)}) })
}

// MessageChanged implements Sink.
func (sl *slot) MessageChanged(chat, id, part string) {
	defer safe.Catch("an event from the Network")
	sl.sink(func() {
		m, err := sl.st.GetMessage(chat, id, part)
		if err != nil || m == nil {
			return
		}
		sl.emit("message.changed", map[string]any{"message": sl.messageOut(*m)})
	})
}

// MessageGone implements Sink.
func (sl *slot) MessageGone(chat, id, part string) {
	defer safe.Catch("an event from the Network")
	sl.sink(func() {
		sl.emit("message.gone", map[string]any{"chat": chatID(sl.network, sl.accountName(), chat), "id": id, "part": part})
	})
}

// Progress implements Sink. It sends at most one line a second.
func (sl *slot) Progress(p Progress) {
	defer safe.Catch("an event from the Network")
	sl.mu.Lock()
	if time.Since(sl.progressAt) < time.Second {
		sl.mu.Unlock()
		return
	}
	sl.progressAt = time.Now()
	sl.mu.Unlock()
	sl.sink(func() { sl.emit("sync.progress", p) })
}

// ---------- methods ----------

func decode(params json.RawMessage, into any) error {
	if len(params) == 0 || string(params) == "null" {
		return nil
	}
	if err := json.Unmarshal(params, into); err != nil {
		return protocol.Err(protocol.CodeBadRequest)
	}
	return nil
}

// Methods is every method Handle answers, in hello, so Companion can tell what
// this build can do before it asks.
// Features names what this build answers beyond its methods, such as a
// parameter added to one, so a caller can tell an older program.
// "chats.list.left" is chats.list's left parameter, "react.custom" react's
// custom emoji keys, and "unreact.emoji" unreact's emoji parameter: an
// older program ignores the parameter and takes back any one of the
// account's reactions.
// "send.pressed" is send's pressed parameter: an older program ignores it
// and lets a text send nobody pressed into a message request too.
var Features = []string{"chats.list.left", "react.custom", "unreact.emoji", "send.pressed"}

var Methods = []string{"hello", "accounts", "login.start", "login.submit", "login.cancel", "logout", "history.delete", "chats.list", "chats.get", "messages.page", "messages.get", "send", "send.status", "react", "unreact", "edit", "delete", "markRead", "contacts.check", "network.read", "chats.create", "chats.leave", "chats.mute", "chats.tag", "file.get", "networks.off", "events.since", "shutdown"}

// Handle answers one request.
func (s *Service) Handle(ctx context.Context, method string, params json.RawMessage) (any, error) {
	switch method {
	case "hello":
		return s.hello()
	case "accounts":
		return s.accounts(ctx)
	case "login.start":
		return s.loginStart(ctx, params)
	case "login.submit":
		return s.loginSubmit(ctx, params)
	case "login.cancel":
		return s.loginCancel(params)
	case "logout":
		return s.logout(ctx, params)
	case "history.delete":
		return s.historyDelete(params)
	case "chats.list":
		return s.chatsList(params)
	case "chats.get":
		return s.chatsGet(ctx, params)
	case "messages.page":
		return s.messagesPage(ctx, params)
	case "messages.get":
		return s.messagesGet(params)
	case "send":
		return s.send(ctx, params)
	case "send.status":
		return s.sendStatus(params)
	case "react":
		return s.react(ctx, params)
	case "unreact":
		return s.unreact(ctx, params)
	case "edit":
		return s.edit(ctx, params)
	case "delete":
		return s.delete(ctx, params)
	case "markRead":
		return s.markRead(ctx, params)
	case "contacts.check":
		return s.contactsCheck(ctx, params)
	case "network.read":
		return s.networkRead(ctx, params)
	case "chats.create":
		return s.chatsCreate(ctx, params)
	case "chats.leave":
		return s.chatsLeave(ctx, params)
	case "chats.mute":
		return s.chatsMute(ctx, params)
	case "chats.tag":
		return s.chatsTag(ctx, params)
	case "file.get":
		return s.fileGet(ctx, params)
	case "networks.off":
		return s.networksOff(params)
	case "events.since":
		return s.eventsSince(params)
	case "shutdown":
		s.stopOnce.Do(func() { close(s.stop) })
		return map[string]any{}, nil
	}
	return nil, protocol.Err(protocol.CodeUnknownMethod)
}

func (s *Service) hello() (any, error) {
	type networkOut struct {
		ID     string `json:"id"`
		Flows  []Flow `json:"flows"`
		Writes string `json:"writes"`
		// Leave says whether chats.leave can leave any of the Network's
		// Chats; each Chat's can_leave says whether it can leave that one.
		Leave bool `json:"leave"`
		// CustomEmoji says whether react takes a custom emoji's key on the
		// Network (Slack).
		CustomEmoji bool `json:"custom_emoji"`
		// Groups is what a new group needs on the Network, or null when
		// chats.create makes none there.
		Groups *GroupRule `json:"groups"`
	}
	var nets []networkOut
	for _, name := range s.order {
		n := s.networks[name]
		nets = append(nets, networkOut{ID: name, Flows: n.Flows(), Writes: WritesOf(n), Leave: LeavesOf(n), CustomEmoji: CustomEmojiOf(n), Groups: GroupsOf(n)})
	}
	latest, err := s.journal.Latest()
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"program": "companion-bridges", "protocol": protocol.Version,
		"version": s.build.Version, "commit": s.build.Commit, "source": s.build.Source,
		"networks": nets, "methods": Methods, "features": Features, "seq": latest, "instance": s.journal.Instance(),
		// A changed value means writes.db was made new and every key from
		// before it is unknown, not never started.
		"writes_instance": s.writes.Instance(),
	}, nil
}

type accountOut struct {
	ID       string `json:"id"`
	Network  string `json:"network"`
	Account  string `json:"account"`
	State    string `json:"state"`
	Code     string `json:"code,omitempty"`
	Folder   string `json:"folder"`
	OwnChat  string `json:"own_chat,omitempty"`
	Chats    int    `json:"chats"`
	Messages int    `json:"messages"`
	// History is true for an account that signed out and kept its history.
	History bool `json:"history,omitempty"`
	// Untold is true for such an account that was signed out because its
	// Network is off, when the Network was not told and may still list the
	// sign-in.
	Untold bool `json:"untold,omitempty"`
	// The account's own profile, when its Network gave one (Profile): its
	// name, username, phone number and email, and Avatar, its picture's
	// opaque name for file.get with account and avatar. Each is absent when
	// empty, and all are on a signed-in account only.
	Name     string `json:"name,omitempty"`
	Username string `json:"username,omitempty"`
	Phone    string `json:"phone,omitempty"`
	Email    string `json:"email,omitempty"`
	Avatar   string `json:"avatar,omitempty"`
	// TeamName is the workspace's name, on a Network where one sign-in is
	// one workspace (Slack). Elsewhere it is absent.
	TeamName string `json:"team_name,omitempty"`
}

func (sl *slot) accountOut(ctx context.Context) accountOut {
	sl.mu.Lock()
	out := accountOut{ID: accountID(sl.network, sl.account), Network: sl.network, Account: sl.account, State: sl.state, Code: sl.code, Folder: sl.dir, History: sl.kept, Untold: sl.untold}
	sl.mu.Unlock()
	if own := sl.sess.OwnChats(); len(own) > 0 {
		out.OwnChat = chatID(sl.network, out.Account, own[0])
	}
	out.Chats, out.Messages, _ = sl.st.Counts()
	if p, ok := sl.sess.(Profiler); ok && out.State != StateSignedOut {
		profile := p.Profile(ctx)
		out.Name, out.Username, out.Phone, out.Email, out.TeamName = profile.Name, profile.Username, profile.Phone, profile.Email, profile.TeamName
		if profile.Avatar != "" {
			out.Avatar = avatarName(profile.Avatar)
		}
	}
	return out
}

func (s *Service) accounts(ctx context.Context) (any, error) {
	s.mu.Lock()
	slots := append([]*slot(nil), s.slots...)
	failed := append([]failedFolder(nil), s.failed...)
	failedNetworks := append([]string{}, s.failedNetworks...)
	ready := s.ready
	s.mu.Unlock()
	out := []accountOut{}
	for _, sl := range slots {
		if sl.accountName() == "" {
			continue
		}
		out = append(out, sl.accountOut(ctx))
	}
	for _, f := range failed {
		if s.slotFor(f.network, f.account) != nil {
			continue // a later sign-in brought the account back
		}
		out = append(out, accountOut{ID: accountID(f.network, f.account), Network: f.network, Account: f.account,
			State: StateError, Code: StateCodeFolderDidNotOpen, Folder: f.dir})
	}
	// ready is false while folders are still opening at start. Until it is
	// true, an account missing from the list may only not have opened yet.
	// failed_networks names each Network whose own folder did not open, so
	// its accounts are missing because they could not be read, not because
	// they are signed out.
	return map[string]any{"accounts": out, "ready": ready, "failed_networks": failedNetworks}, nil
}

func randomID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Service) loginStart(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct{ Network, Flow string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	network, ok := s.networks[p.Network]
	if !ok {
		return nil, protocol.Err(protocol.CodeUnknownNetwork)
	}
	flows := network.Flows()
	if p.Flow == "" && len(flows) > 0 {
		p.Flow = flows[0].ID
	}
	// Only a listed flow starts. A connector can have others, such as a
	// password flow, that the program does not offer.
	if !slices.ContainsFunc(flows, func(f Flow) bool { return f.ID == p.Flow }) {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	// The check and the claim are one step under the lock. Without the
	// claim, two calls at once would both pass the check before either
	// was listed.
	s.mu.Lock()
	if s.off[p.Network] {
		s.mu.Unlock()
		return nil, protocol.Err(protocol.CodeUnknownNetwork)
	}
	if s.starting[p.Network] {
		s.mu.Unlock()
		return nil, protocol.Err(protocol.CodeLoginRunning)
	}
	for _, sl := range s.logins {
		if sl.network == p.Network {
			s.mu.Unlock()
			return nil, protocol.Err(protocol.CodeLoginRunning)
		}
	}
	s.starting[p.Network] = true
	s.mu.Unlock()
	defer func() {
		// By now the sign-in is listed in logins, or it failed.
		s.mu.Lock()
		delete(s.starting, p.Network)
		s.mu.Unlock()
	}()
	loginID := randomID()
	dir := filepath.Join(s.dataDir, p.Network, pendingPrefix+loginID)
	sl, err := s.openSlot(context.WithoutCancel(ctx), p.Network, dir)
	if err != nil {
		os.RemoveAll(dir)
		if errors.Is(err, errNetworkOff) {
			return nil, protocol.Err(protocol.CodeUnknownNetwork)
		}
		return nil, protocol.Err(protocol.CodeLoginFailed)
	}
	loginCtx, cancel := context.WithCancel(context.Background())
	sl.mu.Lock()
	sl.loginID, sl.loginCancel = loginID, cancel
	sl.mu.Unlock()
	s.mu.Lock()
	if s.off[p.Network] {
		s.mu.Unlock()
		s.abandonLogin(sl)
		return nil, protocol.Err(protocol.CodeUnknownNetwork)
	}
	s.logins[loginID] = sl
	sl.loginUses++
	s.mu.Unlock()
	step, err := sl.sess.LoginStart(loginCtx, p.Flow)
	if err != nil {
		s.abandonLogin(sl)
		return nil, protocol.Err(protocol.CodeLoginFailed)
	}
	if err := s.afterStep(sl, step); err != nil {
		return nil, err
	}
	if err := s.goOn(loginCtx, sl, step); err != nil {
		return nil, err
	}
	return map[string]any{"login": loginID, "step": s.stepOut(sl, step)}, nil
}

func (s *Service) stepOut(sl *slot, step *Step) map[string]any {
	b, _ := json.Marshal(step)
	out := map[string]any{}
	json.Unmarshal(b, &out)
	if step.Type == StepComplete {
		out["account"] = accountID(sl.network, step.Account)
	}
	return out
}

// afterStep settles a complete step: the folder is marked with its account,
// and then an older folder for the same account is moved aside and removed.
// The caller has the sign-in in use (loginUses), so SetOff leaves it alone. A
// sign-in whose Network went off before it completed is refused here.
func (s *Service) afterStep(sl *slot, step *Step) error {
	if step.Type != StepComplete {
		return nil
	}
	if !validAccount(step.Account) {
		s.abandonLogin(sl)
		return protocol.Err(protocol.CodeLoginFailed)
	}
	if s.endedByOff(sl) {
		return s.refuseSignIn(sl)
	}
	// From here to the end the account's folders do not change under a
	// sign-out or a history.delete of the same account.
	release := s.takeTurn(sl.network, step.Account)
	s.mu.Lock()
	running, ended := s.logins[sl.loginID] == sl, sl.loginEnded
	s.mu.Unlock()
	if running && !ended {
		defer release()
		return s.completeSignIn(sl, step)
	}
	release()
	if running {
		// The Network went off while the turn was another's.
		return s.refuseSignIn(sl)
	}
	return protocol.Err(protocol.CodeLoginFailed)
}

// completeSignIn is afterStep for a complete step with a good account name.
// The caller holds the account's turn.
func (s *Service) completeSignIn(sl *slot, step *Step) error {
	// A folder of this account that is not open, one that did not open at
	// start among them, may hold history this binary cannot read. It is never
	// joined, moved or removed: the sign-in is refused and its device signed
	// out before anything is marked, and the folder stays as it was.
	if s.folderNotOpen(sl, step.Account) {
		s.logf("a sign-in was refused because the account's folder is not open")
		askLogout(sl.sess)
		s.abandonLogin(sl)
		return protocol.Err(protocol.CodeFolderDidNotOpen)
	}
	// The marker comes first. Start removes a pending folder with no marker
	// and every folder set aside, so an old folder moved aside before a
	// marker write that then failed would take both sign-ins with it. With
	// the marker written, a stop at any later point leaves a start that
	// settles the new folder; with the write failed, the old folder has not
	// been touched and the account stays signed in.
	marker := filepath.Join(sl.dir, markerFile)
	if err := os.WriteFile(marker, []byte(step.Account+"\n"), 0o600); err != nil {
		s.logf("a sign-in could not be marked complete")
		s.abandonLogin(sl)
		return protocol.Err(protocol.CodeLoginFailed)
	}
	os.Chmod(marker, 0o600)
	// Every folder the account already has joins the new sign-in before it
	// goes, whether it was signed in, signed out by the Network, or kept: its
	// history stays and only the old device's keys go. The Network's own
	// account name says it is the same account: the folder is named after
	// it, and a sign-in to any other account never reads it. An open folder
	// closes first, so its store is not open twice. When a join fails the
	// sign-in is undone and the old folders open again as they were, so the
	// history is not lost and never sits beside a sign-in it is not part of.
	old := s.slotFor(sl.network, step.Account)
	if old == sl {
		old = nil
	}
	named := filepath.Join(filepath.Dir(sl.dir), step.Account)
	var dirs []string
	var dropped []*slot
	if old != nil {
		s.dropSlot(old)
		dropped = append(dropped, old)
		dirs = append(dirs, old.dir)
	}
	if named != sl.dir && (old == nil || old.dir != named) {
		if _, err := os.Stat(named); err == nil {
			if other := s.slotAt(named); other != nil && other != sl {
				s.dropSlot(other)
				dropped = append(dropped, other)
			}
			dirs = append(dirs, named)
		}
	}
	for _, dir := range dirs {
		if err := joinInto(sl, dir); err != nil {
			s.logf("an account's history could not be joined to a new sign-in")
			// The marker goes before the device is signed out. A stop between
			// the two would otherwise leave a finished sign-in that no longer
			// works, and the next start would put it in place of the one that
			// does.
			if err := os.Remove(marker); err != nil && !errors.Is(err, os.ErrNotExist) {
				s.logf("an undone sign-in could not be unmarked")
			}
			askLogout(sl.sess)
			// The old folders open again before the sign-in leaves the list,
			// so a caller that sees it end finds the account listed.
			for _, d := range dropped {
				s.reopen(d)
			}
			s.abandonLogin(sl)
			return protocol.Err(protocol.CodeLoginFailed)
		}
	}
	// The history is in the new folder, so the old folders and the old
	// device's keys go. The write keys are in writes.db and stay.
	for _, dir := range dirs {
		s.setAside(dir, step.Account)
	}
	sl.mu.Lock()
	sl.account = step.Account
	sl.loginCancel = nil
	sl.mu.Unlock()
	// What the Network sent since it completed the sign-in goes out now,
	// with the account, so history.delete finds it.
	sl.release()
	s.mu.Lock()
	delete(s.logins, sl.loginID)
	// SetOff does not touch a sign-in in use, so one whose Network went off
	// while it was completing is signed out from here.
	s.signOutIfOff(sl)
	s.mu.Unlock()
	return nil
}

// folderNotOpen reports whether account has a folder on sl's Network that
// is not open as a slot and that this binary cannot join: one listed as did
// not open, or the folder named after the account with no slot whose store
// does not come to this layout, such as one from a newer layout.
//
// A named folder with no slot that does come to this layout is one a start
// could not settle: its join or its move failed, and the account opened from
// its sign-in's own folder. This sign-in joins it, so a failure at start
// does not refuse every sign-in until a later start succeeds.
func (s *Service) folderNotOpen(sl *slot, account string) bool {
	if s.failedAt(sl.network, account) != nil {
		return true
	}
	named := filepath.Join(filepath.Dir(sl.dir), account)
	if named == sl.dir {
		return false
	}
	if _, err := os.Stat(named); err != nil {
		return false
	}
	if s.slotAt(named) != nil {
		return false
	}
	// Upgrade refuses a newer layout before it writes anything.
	return hasStore(named) && store.Upgrade(filepath.Join(named, "messages.db")) != nil
}

// joinInto copies the history in an account folder whose store is not open
// into a new sign-in's store, and links its files.
func joinInto(sl *slot, dir string) error {
	if hasStore(dir) {
		if err := sl.st.JoinHistory(filepath.Join(dir, "messages.db")); err != nil {
			return err
		}
	}
	return store.JoinFiles(dir, sl.dir)
}

// reopen opens an account folder again after a sign-in that would have
// replaced it was undone.
func (s *Service) reopen(old *slot) {
	if _, err := s.openSlot(context.Background(), old.network, old.dir); err != nil && !errors.Is(err, errClosed) {
		s.logf("an account folder did not open again")
		s.failOpen(old.network, old.accountName(), old.dir)
	}
}

// abandonLogin closes an unfinished sign-in and removes its folder.
func (s *Service) abandonLogin(sl *slot) {
	sl.sess.LoginCancel()
	s.dropSlot(sl)
	if strings.HasPrefix(filepath.Base(sl.dir), pendingPrefix) && sl.accountName() == "" {
		os.RemoveAll(sl.dir)
	}
}

// waitLogin waits for the Network to move a sign-in on. It has the sign-in
// in use from goOn until the sign-in stops waiting, completes or fails, so
// what SetOff ends meanwhile ends here.
func (s *Service) waitLogin(ctx context.Context, sl *slot) {
	defer func() {
		if v := recover(); v != nil {
			// Without this the sign-in would stay listed as running and
			// refuse every later one on the Network.
			safe.Report("a sign-in", v)
			defer safe.Catch("the end of a sign-in")
			sl.svc.emit(sl.network, "", "login.step", map[string]any{"login": sl.loginID, "step": Step{Type: StepFailed}})
			s.abandonLogin(sl)
		}
	}()
	for {
		step, err := sl.sess.LoginWait(ctx)
		if err != nil {
			// Read before endedByOff: a wait that SetOff cut short is one it
			// had ended first.
			cancelled := ctx.Err() != nil
			if s.endedByOff(sl) {
				if err := s.doneLogin(sl); err != nil {
					s.loginFailed(sl, sl.loginID, protocol.CodeOf(err))
				}
				return
			}
			if !cancelled {
				sl.svc.emit(sl.network, "", "login.step", map[string]any{"login": sl.loginID, "step": Step{Type: StepFailed}})
				s.abandonLogin(sl)
			}
			return
		}
		if err := s.afterStep(sl, step); err != nil {
			// code says why the program refused a sign-in the Network had
			// completed. It is one of the fixed answer codes.
			s.loginFailed(sl, sl.loginID, protocol.CodeOf(err))
			return
		}
		if step.Type != StepComplete {
			if !step.Waits {
				if err := s.doneLogin(sl); err != nil {
					s.loginFailed(sl, sl.loginID, protocol.CodeOf(err))
					return
				}
			} else if s.endedByOff(sl) {
				// The next wait is cut short (endWait), or brings the account
				// of a sign-in that the Network has authorized already.
				continue
			}
		}
		sl.emit("login.step", map[string]any{"login": sl.loginID, "step": s.stepOut(sl, step)})
		if step.Type == StepComplete || !step.Waits {
			return
		}
	}
}

func (s *Service) loginSlot(id string) (*slot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.logins[id]
	if sl == nil {
		return nil, protocol.Err(protocol.CodeUnknownLogin)
	}
	return sl, nil
}

func (s *Service) loginSubmit(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Login  string
		Fields map[string]string
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	sl, err := s.useLogin(p.Login)
	if err != nil {
		return nil, err
	}
	step, err := sl.sess.LoginSubmit(context.WithoutCancel(ctx), p.Fields)
	if err != nil {
		s.abandonLogin(sl)
		// A Session that knows why the Network refused says so with one of
		// the refusal codes. Anything else is login_failed.
		var pe *protocol.Error
		if errors.As(err, &pe) && protocol.LoginRefusal(pe.Code) {
			return nil, protocol.Err(pe.Code)
		}
		return nil, protocol.Err(protocol.CodeLoginFailed)
	}
	if err := s.afterStep(sl, step); err != nil {
		return nil, err
	}
	var loginCtx context.Context
	if step.Waits {
		sl.mu.Lock()
		loginCtx, sl.loginCancel = context.WithCancel(context.Background())
		sl.mu.Unlock()
	}
	if err := s.goOn(loginCtx, sl, step); err != nil {
		return nil, err
	}
	return map[string]any{"login": p.Login, "step": s.stepOut(sl, step)}, nil
}

func (s *Service) loginCancel(params json.RawMessage) (any, error) {
	var p struct{ Login string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	sl, err := s.loginSlot(p.Login)
	if err != nil {
		return nil, err
	}
	if s.endedByOff(sl) {
		// Its Network went off and it is ending. Closed under that, a device
		// the Network has just authorized would not be signed out.
		return map[string]any{}, nil
	}
	stopWait(sl)
	s.abandonLogin(sl)
	return map[string]any{}, nil
}

func (s *Service) logout(ctx context.Context, params json.RawMessage) (any, error) {
	// keep_history is still taken, so a caller that sends it does not break,
	// and does nothing: a sign-out always keeps the history, which goes only
	// by history.delete.
	var p struct {
		Account     string
		KeepHistory bool `json:"keep_history"`
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	asked, err := s.slotForAccountID(p.Account)
	if err != nil {
		return nil, err
	}
	// The account is found again once it is this request's turn: a sign-out
	// or a sign-in that ran first may have changed its slot. The logout acts
	// on the account as it was when asked. A sign-in that replaced its folder
	// meanwhile is a device the caller had not seen, so it is left signed in.
	// A folder opened again after a sign-in was undone is the same account.
	network, name, _ := strings.Cut(p.Account, ":")
	defer s.takeTurn(network, name)()
	sl, err := s.slotForAccountID(p.Account)
	if err != nil {
		return nil, err
	}
	if sl.dir != asked.dir {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	if sl.kept {
		// Already signed out. Its history goes only by history.delete.
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	told := askLogout(sl.sess)
	// The mark never says untold here: network_told answers the one who asked.
	s.finishSignOut(ctx, sl, false, false)
	return map[string]any{"network_told": told}, nil
}

// finishSignOut closes an account whose Session has signed out and keeps its
// history. off says that it was signed out because its Network is off, and
// untold is recorded with it. The caller holds the account's turn.
func (s *Service) finishSignOut(ctx context.Context, sl *slot, off, untold bool) {
	account := sl.accountName()
	sl.mu.Lock()
	sl.signedOff = true
	sl.mu.Unlock()
	s.unlist(sl)
	if !endsWithin(signOutCloseWait, "the close of an account", sl.close) {
		// The bridge is still stopping. Its store closes after it, as at the
		// program's exit, and the history opens beside it.
		s.logf("a signed-out account's connection is still closing")
	}
	s.forgetAnswers(sl.network, account)
	if filepath.Dir(sl.dir) == filepath.Join(s.dataDir, sl.network) {
		s.keepHistory(ctx, sl.network, account, sl.dir, off, untold)
	}
}

// keepHistory turns a signed-out account's folder into one that holds only
// its history, and opens it again so its reads answer. The mark goes first:
// a stop before the keys are gone leaves a folder that the next start
// finishes, and never one that opens as signed in.
//
// A mark that cannot be written: on a Network that is off (off) the account
// goes on as at a start, where openSlot's settleMark keeps the keys, opens
// only the history and leaves the rest to the next start. After a logout the
// keys go all the same.
func (s *Service) keepHistory(ctx context.Context, network, account, dir string, off, untold bool) {
	id := accountID(network, account)
	marked := writeMark(dir, account, untold) == nil
	if !marked {
		s.logf("a signed-out account's history could not be marked")
	}
	if !marked && off {
		s.mu.Lock()
		if s.unmarked == nil {
			s.unmarked = map[string]bool{}
		}
		s.unmarked[dir] = true
		s.mu.Unlock()
	}
	if !marked && !off {
		// The history stays where it is. With no mark the folder is listed as
		// one that did not open.
		removeKeys(dir)
		s.failOpen(network, account, dir)
		return
	}
	if _, err := s.openSlot(context.WithoutCancel(ctx), network, dir); err != nil && !errors.Is(err, errClosed) {
		// openSlot removes the keys before anything else, so a failure here
		// is in the history. It is listed as a folder that did not open and
		// tried again at the next start.
		s.logf("a signed-out account's history did not open")
		s.failOpen(network, account, dir)
		return
	}
	if marked {
		s.emit(network, id, "account.state", keptState(untold))
	}
}

// keptState is the account.state event of an account signed out with its
// history kept.
func keptState(untold bool) map[string]any {
	data := map[string]any{"state": StateSignedOut, "code": StateCodeNone, "history": true}
	if untold {
		data["untold"] = true
	}
	return data
}

// failOpen lists an account whose folder did not open, as Start does.
func (s *Service) failOpen(network, account, dir string) {
	s.mu.Lock()
	s.failed = append(s.failed, failedFolder{network: network, account: account, dir: dir})
	s.mu.Unlock()
	s.emit(network, accountID(network, account), "account.state", map[string]any{"state": StateError, "code": StateCodeFolderDidNotOpen})
}

// historyDelete removes a signed-out account's kept history and its folder.
// account is the account's name, as the accounts row's account field gives
// it, or its ID.
func (s *Service) historyDelete(params json.RawMessage) (any, error) {
	var p struct{ Network, Account string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if _, known := s.networks[p.Network]; !known {
		return nil, protocol.Err(protocol.CodeUnknownNetwork)
	}
	// A sign-in on the Network could be the same account, joining the
	// history about to go. The account is not known until the sign-in
	// completes, so any sign-in that is running refuses the delete, and the
	// delete holds the Network's sign-in claim so none starts meanwhile.
	s.mu.Lock()
	busy := s.starting[p.Network]
	for _, other := range s.logins {
		busy = busy || other.network == p.Network
	}
	if busy {
		s.mu.Unlock()
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	s.starting[p.Network] = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.starting, p.Network)
		s.mu.Unlock()
	}()
	account := p.Account
	if s.slotFor(p.Network, account) == nil && s.failedAt(p.Network, account) == nil {
		account = strings.TrimPrefix(account, p.Network+":")
	}
	if !validAccount(account) {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	defer s.takeTurn(p.Network, account)()
	var dir string
	sl := s.slotFor(p.Network, account)
	if sl != nil {
		if !sl.kept {
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
		dir = sl.dir
	} else if f := s.failedAt(p.Network, account); f != nil && isKept(f.dir) {
		dir = f.dir
	} else {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	// A slot can be kept with no mark on the drive, when the mark of a Network
	// that is off could not be written.
	if filepath.Dir(dir) != filepath.Join(s.dataDir, p.Network) {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	// The account's events go first: they hold the same messages, and
	// events.since would replay them. When that fails nothing is removed.
	if err := s.journal.Forget(p.Network, accountID(p.Network, account)); err != nil {
		s.logf("a signed-out account's events were not removed")
		return nil, protocol.Err(protocol.CodeInternal)
	}
	if sl != nil {
		s.dropSlot(sl)
	}
	s.mu.Lock()
	for i := 0; i < len(s.failed); i++ {
		if s.failed[i].network == p.Network && s.failed[i].account == account {
			s.failed = append(s.failed[:i], s.failed[i+1:]...)
			i--
		}
	}
	s.mu.Unlock()
	// Every other folder of the account goes before its own: a folder set
	// aside whose join failed, and a finished sign-in that never settled,
	// would each become the account's history again at the next start.
	base := filepath.Join(s.dataDir, p.Network)
	for _, d := range append(s.leftovers(base, account, dir), dir) {
		if err := s.bury(d); err != nil {
			s.logf("a signed-out account's history was not all removed")
			return nil, protocol.Err(protocol.CodeInternal)
		}
	}
	s.emit(p.Network, accountID(p.Network, account), "history.deleted", map[string]any{})
	return map[string]any{}, nil
}

// leftovers lists the folders in base, other than own, that hold an
// account's history and are not open: folders set aside for it, and
// finished sign-ins marked with it.
func (s *Service) leftovers(base, account, own string) []string {
	entries, err := os.ReadDir(base)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		dir := filepath.Join(base, e.Name())
		if !e.IsDir() || dir == own {
			continue
		}
		switch {
		case isAside(e.Name()):
			if asideAccount(e.Name()) == account {
				out = append(out, dir)
			}
		case strings.HasPrefix(e.Name(), pendingPrefix):
			text, err := os.ReadFile(filepath.Join(dir, markerFile))
			if err == nil && strings.TrimSpace(string(text)) == account && s.slotAt(dir) == nil {
				out = append(out, dir)
			}
		}
	}
	return out
}

// bury removes an account folder for good. It is first renamed to a name
// that only means "remove", so a stop part way leaves a folder the next
// start removes, and never one that opens or joins an account.
func (s *Service) bury(dir string) error {
	grave := filepath.Join(filepath.Dir(dir), gonePrefix+randomID())
	if err := renameDir(dir, grave); err != nil {
		return err
	}
	if os.RemoveAll(grave) != nil {
		s.logf("a removed account folder is left for the next start")
	}
	return nil
}

// failedAt returns the folder that did not open for an account, or nil.
func (s *Service) failedAt(network, account string) *failedFolder {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range s.failed {
		if f.network == network && f.account == account {
			return &f
		}
	}
	return nil
}

func clamp(n, def, max int) int {
	if n <= 0 {
		return def
	}
	if n > max {
		return max
	}
	return n
}

// A page cursor is opaque to the caller: it sends back what the last answer
// gave as next, and sends none to start at the newest.
func encodeCursor(v any) string {
	b, _ := json.Marshal(v)
	return base64.RawURLEncoding.EncodeToString(b)
}

// decodeCursor fills into from a cursor and reports whether there was one.
func decodeCursor(cursor string, into any) (bool, error) {
	if cursor == "" {
		return false, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || json.Unmarshal(b, into) != nil {
		return false, protocol.Err(protocol.CodeBadRequest)
	}
	return true, nil
}

// listCursor is chats.list's cursor. Left marks one from a list that holds
// left Chats, so a cursor is never taken by a list of the other kind; a
// cursor from the default list encodes as it always has.
type listCursor struct {
	store.ChatCursor
	Left bool `json:"l,omitempty"`
}

func (s *Service) chatsList(params json.RawMessage) (any, error) {
	var p struct {
		Account string
		Cursor  string
		Limit   int
		// Left also lists the Chats the account left, each with left: true.
		Left bool
		// Before was the cursor in protocol 1. It paged wrongly, so a caller
		// that still sends it is told, not answered with page one again.
		Before json.RawMessage
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if len(p.Before) > 0 {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	sl, err := s.slotForAccountID(p.Account)
	if err != nil {
		return nil, err
	}
	var after *store.ChatCursor
	var c listCursor
	if has, err := decodeCursor(p.Cursor, &c); err != nil {
		return nil, err
	} else if has {
		if c.Left != p.Left {
			// A cursor from a list of the other kind would skip or repeat
			// the left Chats between the two.
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
		after = &c.ChatCursor
	}
	limit := clamp(p.Limit, 100, 1000)
	// One more than asked, so "more" is true only when a next page has a Chat.
	chats, err := sl.st.ListChats(after, limit+1, p.Left)
	if err != nil {
		return nil, err
	}
	more := len(chats) > limit
	if more {
		chats = chats[:limit]
	}
	out := make([]chatOut, 0, len(chats))
	for _, c := range chats {
		co, err := sl.chatOut(c)
		if err != nil {
			return nil, err
		}
		// left comes from the mark the page read with the row, never from
		// chatOut's later read: a leave confirmed in between shows in the
		// gone event that follows, not as a left row in a list that holds
		// none, and a mark chatOut can't read doesn't unmark a left row.
		co.Left = c.Left
		if c.Left {
			co.CanLeave = false
		}
		out = append(out, co)
	}
	res := map[string]any{"chats": out, "more": more}
	if more {
		last := chats[len(chats)-1]
		res["next"] = encodeCursor(listCursor{ChatCursor: store.ChatCursor{TS: last.LastTS, ID: last.ID}, Left: p.Left})
	}
	return res, nil
}

func (s *Service) chatsGet(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct{ Chat string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	sl, chat, err := s.slotForChat(p.Chat)
	if err != nil {
		return nil, err
	}
	c, err := sl.st.GetChat(chat)
	if err != nil {
		return nil, err
	}
	if c == nil {
		return nil, protocol.Err(protocol.CodeUnknownChat)
	}
	out, err := sl.chatOut(*c)
	if err != nil {
		return nil, err
	}
	members, err := sl.st.Members(chat)
	if err != nil {
		return nil, err
	}
	for _, m := range members {
		out.Members = append(out.Members, sl.memberOut(ctx, m))
	}
	return map[string]any{"chat": out}, nil
}

func (s *Service) messagesPage(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Chat   string
		Cursor string
		Limit  int
		Older  bool
		// The cursor of protocol 1, refused for the reason chats.list gives.
		BeforeTS json.RawMessage `json:"before_ts"`
		BeforeID json.RawMessage `json:"before_id"`
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if len(p.BeforeTS) > 0 || len(p.BeforeID) > 0 {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	sl, chat, err := s.slotForChat(p.Chat)
	if err != nil {
		return nil, err
	}
	var after *store.MessageCursor
	var c store.MessageCursor
	if has, err := decodeCursor(p.Cursor, &c); err != nil {
		return nil, err
	} else if has {
		after = &c
	}
	limit := clamp(p.Limit, 50, 500)
	fetched := false
	if p.Older && s.signedOut(sl) {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	// A Chat the account left answers from the store: asking the Network
	// could make its room again, which reads as the account's return.
	if p.Older && !sl.st.MayHaveLeft(chat) {
		fetchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		fetched = sl.sess.FetchOlder(fetchCtx, chat) == nil
		cancel()
	}
	msgs, err := sl.st.Page(chat, after, limit+1)
	if err != nil {
		return nil, err
	}
	more := len(msgs) > limit
	if more {
		msgs = msgs[:limit]
	}
	out := make([]messageOut, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, sl.messageOut(m))
	}
	// start says this page ends at the Chat's first message: no stored part
	// is older, and the Network has said it holds no older history. An empty
	// page alone never says so, because history may still be on its way.
	start := !more && sl.sess.ReachedStart(ctx, chat)
	res := map[string]any{"messages": out, "more": more, "fetched_older": fetched, "start": start}
	if more {
		last := msgs[len(msgs)-1]
		res["next"] = encodeCursor(store.MessageCursor{TS: last.TS, ID: last.ID, Part: last.Part})
	}
	return res, nil
}

func (s *Service) messagesGet(params json.RawMessage) (any, error) {
	var p struct{ Chat, ID, Part string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	sl, chat, err := s.slotForChat(p.Chat)
	if err != nil {
		return nil, err
	}
	m, err := sl.st.GetMessage(chat, p.ID, p.Part)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, protocol.Err(protocol.CodeUnknownMessage)
	}
	return map[string]any{"message": sl.messageOut(*m)}, nil
}

// guardChat is the one gate every write passes before anything is stored
// or sent. A write may go to the signed-in account's own "message yourself"
// Chat. On a Network whose code says WritesAnyChat (WhatsApp) it may also go
// to any Chat the Session's CanWrite allows, and so may one whose code says
// WritesExistingChats (Instagram, Slack, X). On one whose code says
// WritesCreatedChats it may also go to a Chat a chats.create on the account
// gave, as the Session's IsCreatedChat says, and one whose code says
// WritesExistingAndCreatedChats (LinkedIn) takes both. Every other Chat
// keeps the own Chat rule, with the exceptions guardReaction, guardRead and
// guardSend hold. No flag, setting or parameter opens it.
func (s *Service) guardChat(sl *slot, chat string) error {
	if chat == "" || sl.st.LeaveState(chat) == store.Left {
		// A Chat the account left takes no write: the Network would refuse
		// it, or deliver it to a group the account is no longer in. A mark
		// that can't be read passes here, where a failing store would
		// otherwise refuse a key's replay, and the Session refuses it
		// before the Network (the bridge's deliver).
		return protocol.Err(protocol.CodeNotOwnChat)
	}
	if sl.sess.IsOwnChat(chat) {
		return nil
	}
	writes := WritesOf(s.networks[sl.network])
	if reachesSentChats(writes) {
		if cw, ok := sl.sess.(ChatWriter); ok && cw.CanWrite(chat) {
			return nil
		}
	}
	if reachesCreatedChats(writes) {
		if cc, ok := sl.sess.(CreatedChats); ok && cc.IsCreatedChat(chat) {
			return nil
		}
	}
	return protocol.Err(protocol.CodeNotOwnChat)
}

// guardRead is guardChat for markRead. Where guardChat refuses, it lets a
// read mark through to a Chat the Session's CanRead allows: a message
// request the Network sent, which no other write may reach, since a read
// mark never accepts the request.
func (s *Service) guardRead(sl *slot, chat string) error {
	if s.guardChat(sl, chat) == nil {
		return nil
	}
	if chat == "" || sl.st.LeaveState(chat) == store.Left {
		return protocol.Err(protocol.CodeNotOwnChat)
	}
	writes := WritesOf(s.networks[sl.network])
	if reachesSentChats(writes) || reachesCreatedChats(writes) {
		if cr, ok := sl.sess.(ChatReader); ok && cr.CanRead(chat) {
			return nil
		}
	}
	return protocol.Err(protocol.CodeNotOwnChat)
}

// guardSend is guardChat for a send with no file that the Owner pressed
// (send's pressed). Where guardChat refuses, it lets the send through to a
// Chat the Session's CanSendToRequest allows: a message request on LinkedIn
// or X, which the send then accepts. A Chat the account left stays shut, and
// so does every Network whose writes don't reach the Chats it sent.
func (s *Service) guardSend(sl *slot, chat string) error {
	if s.guardChat(sl, chat) == nil || s.requestTakesText(sl, chat) {
		return nil
	}
	return protocol.Err(protocol.CodeNotOwnChat)
}

// requestTakesText is guardSend's half past guardChat: a Chat the account
// hasn't left, on a Network whose writes reach the Chats it sent, that the
// Session's CanSendToRequest says a pressed text may go to.
func (s *Service) requestTakesText(sl *slot, chat string) bool {
	if chat == "" || sl.st.LeaveState(chat) == store.Left || !reachesSentChats(WritesOf(s.networks[sl.network])) {
		return false
	}
	rs, ok := sl.sess.(RequestSender)
	return ok && rs.CanSendToRequest(chat)
}

// guardUnpressedSend is guardChat for a send with no file that nobody
// pressed: Auto, an Ask, the Terminal, or a Companion that predates the
// flag. Only the Owner's own press may accept a message request, so where
// guardSend would let a pressed send into one it refuses with
// message_request, and elsewhere it answers as guardChat. It asks guardChat
// once: a request that ends between its reads fails closed, never into
// message_request by a second guardChat that let it through. Both read the
// request state bridgev2 holds for the portal now (CanWrite, IsCreatedChat,
// CanSendToRequest), never a kept flag.
func (s *Service) guardUnpressedSend(sl *slot, chat string) error {
	err := s.guardChat(sl, chat)
	if err != nil && s.requestTakesText(sl, chat) {
		return protocol.Err(protocol.CodeMessageRequest)
	}
	return err
}

// guardChange is guardChat for edit and delete. On a Network that keeps the
// messages of the Chats it sent as they are (SentKeeper: LinkedIn, X), they
// reach only the own Chat and a Chat a chats.create gave.
func (s *Service) guardChange(sl *slot, chat string) error {
	if err := s.guardChat(sl, chat); err != nil {
		return err
	}
	k, ok := s.networks[sl.network].(SentKeeper)
	if !ok || !k.KeepsSentChats() || sl.sess.IsOwnChat(chat) {
		return nil
	}
	if cc, ok := sl.sess.(CreatedChats); ok && reachesCreatedChats(WritesOf(s.networks[sl.network])) && cc.IsCreatedChat(chat) {
		return nil
	}
	return protocol.Err(protocol.CodeNotOwnChat)
}

// guardReaction is guardChat for react and unreact. Where guardChat refuses,
// it lets a reaction through only when the Session says the message is one
// the account sent itself (OwnMessages). A message that is not stored, or a
// Session that does not say, is refused as not_own_chat, so the answer tells
// nothing about the Chat.
func (s *Service) guardReaction(ctx context.Context, message string, part *string) func(sl *slot, chat string) error {
	return func(sl *slot, chat string) error {
		if s.guardChat(sl, chat) == nil {
			return nil
		}
		own, ok := sl.sess.(OwnMessages)
		if !ok || chat == "" || sl.st.LeaveState(chat) == store.Left {
			return protocol.Err(protocol.CodeNotOwnChat)
		}
		target, err := sl.part(chat, message, part)
		if err != nil || target == nil || !own.IsOwnMessage(ctx, chat, *target) {
			return protocol.Err(protocol.CodeNotOwnChat)
		}
		return nil
	}
}

// guardLeave is chats.leave's gate in place of guardChat: the Network
// leaves Chats (LeavesOf), the Session is a Leaver, and it says the account
// may leave chat now. It answers unsupported otherwise, a Chat the store
// does not hold and one the account already left among them. It asks no
// write scope and no own-message rule: a leave is no message, and the
// Session's CanLeave holds the Network's own rule for which Chats it may
// leave.
func (s *Service) guardLeave(sl *slot, chat string) error {
	lv, ok := sl.sess.(Leaver)
	if !ok || !LeavesOf(s.networks[sl.network]) || chat == "" || sl.st.MayHaveLeft(chat) || !lv.CanLeave(chat) {
		return protocol.Err(protocol.CodeUnsupported)
	}
	return nil
}

// guardMute is chats.mute's gate in place of guardChat: the Session is a
// Muter, answered unsupported otherwise, and the store holds the Chat and
// the account has not left it, answered not_own_chat otherwise. Like
// guardLeave it asks no write scope: a mute reaches no one but the
// account, so a message request, and a Chat no other write may reach, take
// one.
func (s *Service) guardMute(sl *slot, chat string) error {
	if _, ok := sl.sess.(Muter); !ok {
		return protocol.Err(protocol.CodeUnsupported)
	}
	return guardAccountOnly(sl, chat)
}

// guardTag is chats.tag's gate, guardMute's for a Tagger: a pin, like a
// mute, reaches no one but the account, so it asks no write scope.
func (s *Service) guardTag(sl *slot, chat string) error {
	if _, ok := sl.sess.(Tagger); !ok {
		return protocol.Err(protocol.CodeUnsupported)
	}
	return guardAccountOnly(sl, chat)
}

// guardAccountOnly passes a write that reaches only the account to a Chat
// the store holds and the account has not left, and answers not_own_chat
// otherwise.
func guardAccountOnly(sl *slot, chat string) error {
	if chat == "" || sl.st.MayHaveLeft(chat) {
		return protocol.Err(protocol.CodeNotOwnChat)
	}
	if c, err := sl.st.GetChat(chat); err != nil || c == nil {
		return protocol.Err(protocol.CodeNotOwnChat)
	}
	return nil
}

// Write statuses, as send and send.status report them.
const (
	StatusNeverStarted = "never_started"
	StatusUnsure       = "unsure"
	StatusDone         = "done"
	StatusNotDone      = "not_done"
)

func writeStatus(w *store.Write) map[string]any {
	if w == nil {
		return map[string]any{"status": StatusNeverStarted}
	}
	out := map[string]any{"method": w.Method}
	switch w.State {
	case store.WriteDone:
		out["status"] = StatusDone
	case store.WriteNotDone:
		out["status"] = StatusNotDone
	default:
		// Started with no outcome: the program stopped, or the Network never
		// answered. The write may or may not have happened.
		out["status"] = StatusUnsure
	}
	if len(w.Result) > 0 {
		out["result"] = w.Result
	}
	return out
}

// write runs one write under its request key. The key is stored as started
// before the Network is called and its outcome before the answer, and a key
// that was seen before is never run again. check, when given, runs after the
// gate and before the key is used, and its error refuses the write.
func (s *Service) write(method, chatParam, key string, check func(sl *slot, chat string) error, run func(sl *slot, chat string) (any, error)) (any, error) {
	return s.writeGated(method, chatParam, key, s.guardChat, check, run)
}

// writeGated is write with its own gate in place of guardChat.
func (s *Service) writeGated(method, chatParam, key string, gate, check func(sl *slot, chat string) error, run func(sl *slot, chat string) (any, error)) (any, error) {
	sl, chat, err := s.slotForChat(chatParam)
	if err != nil {
		return nil, err
	}
	if s.signedOut(sl) {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	if err := gate(sl, chat); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, protocol.Err(protocol.CodeKeyRequired)
	}
	account := sl.accountName()
	if account == "" {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	if check != nil {
		if err := check(sl, chat); err != nil {
			return nil, err
		}
	}
	// Asked again last: the gate and the check can take a while, and the
	// Network may have gone off since. A write refused here leaves no key.
	if s.signedOut(sl) {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	w, started, err := s.writes.Begin(sl.network, account, key, method, chat)
	if err != nil {
		return nil, err
	}
	if !started {
		if w.Method != method || w.Chat != chat {
			return nil, protocol.Err(protocol.CodeKeyReused)
		}
		return writeStatus(w), nil
	}
	result, runErr := run(sl, chat)
	switch {
	case runErr == nil:
		if err := s.writes.Finish(sl.network, account, key, store.WriteDone, result); err != nil {
			return nil, err
		}
	case IsNotSent(runErr):
		if err := s.writes.Finish(sl.network, account, key, store.WriteNotDone, nil); err != nil {
			return nil, err
		}
	default:
		// Outcome unknown: the key stays started, which reads as unsure.
	}
	s.forgetIfSignedOut(sl, account)
	w, err = s.writes.Get(sl.network, account, key)
	if err != nil {
		return nil, err
	}
	return writeStatus(w), nil
}

func (s *Service) send(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Chat, Key, Text string
		ReplyTo         string  `json:"reply_to"`
		ReplyToPart     *string `json:"reply_to_part"`
		File            *struct{ Path, Name, Mime string }
		// Pressed says the Owner pressed this send himself. Absent reads
		// false: Companion sends it only for his press.
		Pressed bool
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if p.Text == "" && p.File == nil {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	// A text send the Owner pressed may reach a LinkedIn or X message
	// request, which it accepts. One nobody pressed may not, and a send with
	// a file keeps every write's gate.
	gate := s.guardUnpressedSend
	switch {
	case p.File != nil:
		gate = s.guardChat
	case p.Pressed:
		gate = s.guardSend
	}
	return s.writeGated("send", p.Chat, p.Key, gate, nil, func(sl *slot, chat string) (any, error) {
		out := Outgoing{Text: p.Text, Pressed: p.Pressed}
		kind := "text"
		var file *store.File
		if p.File != nil {
			info, err := os.Stat(p.File.Path)
			if err != nil || info.IsDir() {
				return nil, NotSent(errors.New("file not readable"))
			}
			out.FilePath, out.FileName, out.Mime = p.File.Path, p.File.Name, p.File.Mime
			if out.FileName == "" {
				out.FileName = filepath.Base(p.File.Path)
			}
			kind = fileKind(out.Mime)
			file = &store.File{Name: out.FileName, Mime: out.Mime, Size: info.Size()}
		}
		if p.ReplyTo != "" {
			target, err := sl.part(chat, p.ReplyTo, p.ReplyToPart)
			if err != nil || target == nil {
				return nil, NotSent(errors.New("reply target unknown"))
			}
			out.ReplyTo = target
		}
		// The write must not die with the request: once the Network has the
		// message, its outcome has to be stored.
		sent, err := sl.sess.Send(context.WithoutCancel(ctx), chat, out)
		if err != nil {
			return nil, err
		}
		if file != nil {
			file.URI, file.Width, file.Height = sent.FileURI, sent.Width, sent.Height
		}
		// The sending device gets no echo of its own message, so record it
		// here, under the message the Network put the reply under: on Slack
		// a reply goes under its thread's first message.
		replyTo := p.ReplyTo
		if sent.ReplyTo != "" {
			replyTo = sent.ReplyTo
		}
		if sent.NoReply {
			// The Network sent it as no reply: the target went first.
			replyTo = ""
		}
		m := store.Message{Chat: chat, ID: sent.ID, Part: sent.Part, Ref: sent.Ref, Sender: sent.Sender, FromMe: true, TS: sent.TS, Kind: kind, Text: p.Text, ReplyTo: replyTo, File: file}
		err = sl.st.EnsureChat(chat, "", "")
		if err == nil {
			_, err = sl.st.InsertMessages([]store.Message{m}, false)
		}
		sl.MessageNew(m)
		result := map[string]any{"message": sl.messageOut(m)}
		if err != nil {
			// The Network has the message, so the answer is still done and
			// the key never sends again. The answer says the row is missing,
			// so the caller does not trust messages.page to show this send.
			s.logf("a sent message was not stored")
			result["stored"] = false
		}
		return result, nil
	})
}

func (s *Service) sendStatus(params json.RawMessage) (any, error) {
	var p struct{ Account, Key string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if p.Key == "" {
		return nil, protocol.Err(protocol.CodeKeyRequired)
	}
	// A key outlives its account's folder, so this answers for an account
	// that has signed out or is signing in again, too.
	network, account, ok := strings.Cut(p.Account, ":")
	if !ok || account == "" {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	if _, known := s.networks[network]; !known {
		return nil, protocol.Err(protocol.CodeUnknownNetwork)
	}
	w, err := s.writes.Get(network, account, p.Key)
	if err != nil {
		return nil, err
	}
	return writeStatus(w), nil
}

func (s *Service) react(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Chat, Key, Message, Emoji string
		Part                      *string
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	// One emoji and nothing else: some Networks send it end to end, where
	// any longer string would go out as text. A custom emoji's key passes
	// here by its shape, and its Network's say comes after the gate.
	if p.Message == "" || !isReactionKey(p.Emoji) {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	return s.writeGated("react", p.Chat, p.Key, s.guardReaction(ctx, p.Message, p.Part), s.customEmojiCheck(ctx, p.Key, p.Emoji, true), func(sl *slot, chat string) (any, error) {
		target, err := sl.part(chat, p.Message, p.Part)
		if err != nil || target == nil {
			return nil, NotSent(errors.New("message unknown"))
		}
		ref, err := sl.sess.React(context.WithoutCancel(ctx), chat, *target, p.Emoji)
		if err != nil {
			return nil, err
		}
		// The reaction replaces the account's last one on the message, unless
		// the Network keeps several (Slack). Its bridge handle lets unreact
		// take back this one alone.
		sl.st.PutReaction(chat, target.ID, store.Reaction{Sender: sl.accountName(), Emoji: p.Emoji, FromMe: true, TS: time.Now().UnixMilli(), Part: target.Part, Ref: ref}, !keepsSeveralReactions(sl.sess))
		sl.MessageChanged(chat, target.ID, target.Part)
		return map[string]any{}, nil
	})
}

// isReactionKey reports whether s may name a reaction: one Unicode emoji,
// or a key in the shape of a custom emoji's, a link or a name.
func isReactionKey(s string) bool {
	return IsReactionEmoji(s) || IsCustomEmojiKey(s) || IsNamedEmojiKey(s)
}

// customEmojiCheck is react's and unreact's check after the gate and before
// the key is used, for a custom emoji's key: the Session's Network must
// take custom emoji (CustomEmoji), or the answer is unsupported. The key
// must name an emoji of the account's own workspace, and with known, as for
// react, its connector must also know it in the Chat, or the answer is
// bad_request: a reaction with an emoji the workspace no longer has may
// still be taken back. A Unicode emoji, or none, passes, and so does a key
// already used: writeGated answers it from its record, as it was, though
// the emoji may have gone since.
func (s *Service) customEmojiCheck(ctx context.Context, key, emoji string, known bool) func(sl *slot, chat string) error {
	if emoji == "" || IsReactionEmoji(emoji) {
		return nil
	}
	return func(sl *slot, chat string) error {
		if w, err := s.writes.Get(sl.network, sl.accountName(), key); err == nil && w != nil {
			return nil
		}
		ce, ok := takesCustomEmoji(sl.sess)
		if !ok {
			return protocol.Err(protocol.CodeUnsupported)
		}
		if !ce.OwnsCustomEmoji(emoji) {
			return protocol.Err(protocol.CodeBadRequest)
		}
		if known {
			ok, err := ce.KnowsCustomEmoji(ctx, chat, emoji)
			if err != nil {
				return err
			}
			if !ok {
				return protocol.Err(protocol.CodeBadRequest)
			}
		}
		return nil
	}
}

// part returns one part of a message: the part named, or the first part
// when part is nil.
func (sl *slot) part(chat, id string, part *string) (*store.Message, error) {
	if part != nil {
		return sl.st.GetMessage(chat, id, *part)
	}
	return sl.st.FirstPart(chat, id)
}

// unreact takes back the account's own reaction on a message, under the
// rules of every write. account, when given, must be the Chat's account.
// emoji, when given, names which of the account's reactions, as react takes
// it; with none (left out or null), any one of them goes. An empty emoji is
// bad_request, so a caller that meant to name one never takes back another.
func (s *Service) unreact(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Account, Chat, Key, Message string
		Emoji                       *string
		Part                        *string
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if p.Message == "" || (p.Emoji != nil && !isReactionKey(*p.Emoji)) {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	emoji := ""
	if p.Emoji != nil {
		emoji = *p.Emoji
	}
	if network, account, _, ok := parseChatID(p.Chat); ok && p.Account != "" && p.Account != accountID(network, account) {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	return s.writeGated("unreact", p.Chat, p.Key, s.guardReaction(ctx, p.Message, p.Part), s.customEmojiCheck(ctx, p.Key, emoji, false), func(sl *slot, chat string) (any, error) {
		target, err := sl.part(chat, p.Message, p.Part)
		if err != nil || target == nil {
			return nil, NotSent(errors.New("message unknown"))
		}
		ref, err := sl.sess.Unreact(context.WithoutCancel(ctx), chat, *target, emoji)
		if err != nil {
			return nil, err
		}
		if keepsSeveralReactions(sl.sess) {
			// The Network took back one of several: only that one goes.
			if ref != "" {
				sl.st.RemoveReactionByRef(ref)
			}
		} else {
			sl.st.RemoveOwnReactions(chat, target.ID)
		}
		sl.MessageChanged(chat, target.ID, target.Part)
		return map[string]any{}, nil
	})
}

// ownTarget is the check edit and delete run after the gate and before the
// key is used: the part named, or the message's first part, must be stored
// and be one the account sent, or the request is bad_request. A message
// already removed passes here and is refused as not_done when the write
// runs, so a key that removed it answers done when it is sent again.
func ownTarget(message string, part *string) func(sl *slot, chat string) (*store.Message, error) {
	return func(sl *slot, chat string) (*store.Message, error) {
		target, err := sl.part(chat, message, part)
		if err != nil {
			return nil, err
		}
		if target == nil || !target.FromMe {
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
		return target, nil
	}
}

// edit changes the text of a message the account sent, under the rules of
// every write. A Network whose connector takes no edits answers unsupported
// after the gate and before the key is used. Only a text message is edited:
// one of another kind answers bad_request.
func (s *Service) edit(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Chat, Key, Message, Text string
		Part                     *string
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if p.Message == "" || p.Text == "" {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	own := ownTarget(p.Message, p.Part)
	check := func(sl *slot, chat string) error {
		if ed, ok := sl.sess.(Editor); !ok || !ed.TakesEdits() {
			return protocol.Err(protocol.CodeUnsupported)
		}
		target, err := own(sl, chat)
		if err != nil {
			return err
		}
		if target.Kind != "text" {
			return protocol.Err(protocol.CodeBadRequest)
		}
		return nil
	}
	return s.writeGated("edit", p.Chat, p.Key, s.guardChange, check, func(sl *slot, chat string) (any, error) {
		target, err := sl.part(chat, p.Message, p.Part)
		if err != nil || target == nil || !target.FromMe || target.Gone {
			return nil, NotSent(errors.New("message unknown or removed"))
		}
		if err := sl.sess.(Editor).Edit(context.WithoutCancel(ctx), chat, *target, p.Text); err != nil {
			return nil, err
		}
		// A delete that removed the message while the edit was at the
		// Network wins: the removed row keeps its dropped text, and sends no
		// message.changed after its message.gone. The new text is plain, so
		// the old formatted text goes.
		changed, err := sl.st.EditLiveMessageByID(chat, target.ID, target.Part, p.Text, "", time.Now().UnixMilli())
		if err != nil {
			// The Network has the edit, so the answer is still done.
			s.logf("an edit was not stored")
		}
		if changed {
			sl.MessageChanged(chat, target.ID, target.Part)
		}
		return map[string]any{}, nil
	})
}

// delete removes a message the account sent, for everyone in the Chat, under
// the rules of every write. A Network whose connector takes no deletes
// answers unsupported after the gate and before the key is used. The
// Network removes the whole message, so every stored part of it is marked
// removed, with its text and file dropped, and each sends message.gone, as
// a removal the Network reports does.
func (s *Service) delete(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Chat, Key, Message string
		Part               *string
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if p.Message == "" {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	own := ownTarget(p.Message, p.Part)
	check := func(sl *slot, chat string) error {
		if d, ok := sl.sess.(Deleter); !ok || !d.TakesDeletes() {
			return protocol.Err(protocol.CodeUnsupported)
		}
		_, err := own(sl, chat)
		return err
	}
	return s.writeGated("delete", p.Chat, p.Key, s.guardChange, check, func(sl *slot, chat string) (any, error) {
		target, err := sl.part(chat, p.Message, p.Part)
		if err != nil || target == nil || !target.FromMe || target.Gone {
			return nil, NotSent(errors.New("message unknown or removed"))
		}
		if err := sl.sess.(Deleter).Delete(context.WithoutCancel(ctx), chat, *target); err != nil {
			return nil, err
		}
		parts, err := sl.st.MarkGoneByID(chat, target.ID)
		if err != nil {
			// The Network has the removal, so the answer is still done.
			s.logf("a delete was not stored")
		}
		for _, part := range parts {
			sl.MessageGone(chat, target.ID, part)
		}
		return map[string]any{}, nil
	})
}

// chatsLeave takes the account out of a group or a channel at the Network,
// under a key like every write. The Chat keeps its history: it is marked
// left, chats.list leaves it out, and chat.changed with the reason gone
// tells the caller. chats.get, messages.page and file.get still answer for
// it.
//
// A key seen before answers what it did before any other check, since the
// first leave makes the Chat one that can't be left. Then come the gate
// (guardLeave, unsupported), the missing key and the signed-out check, none
// of which uses the key.
//
// The Chat is marked leaving before the Network is asked, so a delete the
// Network reports while the outcome is unknown keeps its history. A sure
// refusal drops that mark; an unsure answer keeps it.
func (s *Service) chatsLeave(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct{ Chat, Key string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	// The Session owns the leave mark: it makes, confirms or clears it in
	// the Chat's turn, around the Network's answer (Leaver).
	res, err := s.writeGated("chats.leave", p.Chat, p.Key, s.guardLeave, nil, func(sl *slot, chat string) (any, error) {
		if err := sl.sess.(Leaver).Leave(context.WithoutCancel(ctx), chat); err != nil {
			return nil, err
		}
		return map[string]any{}, nil
	})
	if err == nil || p.Key == "" {
		return res, err
	}
	// A refusal before the key is used: a key seen before answers what it
	// did, since the first leave makes the Chat one that can't be left. A
	// key's record never goes away, so looking after the refusal finds one
	// that a leave under the same key finished meanwhile.
	sl, chat, slotErr := s.slotForChat(p.Chat)
	if slotErr != nil {
		return nil, err
	}
	account := sl.accountName()
	if account == "" {
		return nil, err
	}
	w, getErr := s.writes.Get(sl.network, account, p.Key)
	if getErr != nil || w == nil {
		return nil, err
	}
	if w.Method != "chats.leave" || w.Chat != chat {
		return nil, protocol.Err(protocol.CodeKeyReused)
	}
	return writeStatus(w), nil
}

// chatsMute mutes or unmutes a Chat for the account, under a key like every
// write. until is -1 for no end and 0 to unmute, the values of Beeper's
// mute account data; any other value is refused before the key is used.
// The store records the mute, and chat.changed with the reason mute goes
// out, only once the Network took it, in the Chat's turn (Muter): a mute
// the Network refused, or whose answer was lost, leaves the Chat as it was.
// chatsTag pins or unpins a Chat for the account, under a key like every
// write. tag is store.TagPinned to pin and "" to unpin; any other value,
// Low Priority among them, is refused before the key is used. The store
// keeps one tag per Chat, so a pin replaces whatever tag it held. As for a
// mute, the store records the tag, and chat.changed with the reason tag
// goes out, only once the Network took it, in the Chat's turn (Tagger).
func (s *Service) chatsTag(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Chat, Key string
		Tag       *string
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if p.Tag == nil || (*p.Tag != store.TagPinned && *p.Tag != "") {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	tag := *p.Tag
	return s.writeGated("chats.tag", p.Chat, p.Key, s.guardTag, nil, func(sl *slot, chat string) (any, error) {
		took := func() error {
			if err := sl.st.SetChatTag(chat, tag); err != nil {
				return err
			}
			sl.ChatChanged(chat, "tag")
			return nil
		}
		if err := sl.sess.(Tagger).Tag(context.WithoutCancel(ctx), chat, tag, took); err != nil {
			return nil, err
		}
		return map[string]any{}, nil
	})
}

func (s *Service) chatsMute(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Chat, Key string
		Until     *int64
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	// Only a mute with no end and an unmute: LinkedIn and X take nothing
	// else, and would read a timed mute as an unmute.
	if p.Until == nil || (*p.Until != -1 && *p.Until != 0) {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	until := *p.Until
	return s.writeGated("chats.mute", p.Chat, p.Key, s.guardMute, nil, func(sl *slot, chat string) (any, error) {
		stored := int64(0)
		if until == -1 {
			// As the stand-in stores a mute with no end the Network reports.
			stored = store.MutedForever
		}
		took := func() error {
			if err := sl.st.SetChatMuted(chat, stored); err != nil {
				return err
			}
			sl.ChatChanged(chat, "mute")
			return nil
		}
		if err := sl.sess.(Muter).Mute(context.WithoutCancel(ctx), chat, until, took); err != nil {
			return nil, err
		}
		return map[string]any{}, nil
	})
}

func (s *Service) markRead(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Chat, Key string
		UpTo      string `json:"up_to"`
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	// A mark through a message the Chat does not hold is refused before its
	// key is used, and after the gate, so it tells nothing about another Chat.
	check := func(sl *slot, chat string) error {
		if p.UpTo == "" {
			return nil
		}
		m, err := sl.st.FirstPart(chat, p.UpTo)
		if err != nil {
			return err
		}
		if m == nil {
			return protocol.Err(protocol.CodeBadRequest)
		}
		return nil
	}
	return s.writeGated("markRead", p.Chat, p.Key, s.guardRead, check, func(sl *slot, chat string) (any, error) {
		latest, err := sl.st.LatestMessage(chat)
		if p.UpTo != "" {
			latest, err = sl.st.FirstPart(chat, p.UpTo)
			if err == nil && latest == nil {
				err = errors.New("message unknown")
			}
		}
		if err != nil {
			return nil, NotSent(err)
		}
		if err := sl.sess.MarkRead(context.WithoutCancel(ctx), chat, latest, p.UpTo != ""); err != nil {
			return nil, err
		}
		if latest != nil {
			sl.st.SetChatRead(chat, latest.ID, latest.TS)
		}
		unread := 0
		if p.UpTo != "" {
			// Messages from others after the read mark stay unread. The mark
			// never moves back, so a mark through an older message counts
			// from the mark that stays.
			through := latest.TS
			if c, err := sl.st.GetChat(chat); err == nil && c != nil && c.ReadTS > through {
				through = c.ReadTS
			}
			unread, _ = sl.st.UnreadAfter(chat, through)
		}
		sl.st.SetChatUnread(chat, unread)
		sl.ChatChanged(chat, "read")
		return map[string]any{}, nil
	})
}

func (s *Service) fileGet(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct{ Chat, ID, Part, Avatar, Account, Member, Emoji, Image string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	// A custom emoji's picture: by the Chat, the reaction's emoji and the
	// picture's name, or with no name the picture the emoji has now.
	if p.Emoji != "" || p.Image != "" {
		if p.Emoji == "" || p.Chat == "" {
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
		sl, chat, err := s.slotForChat(p.Chat)
		if err != nil {
			return nil, err
		}
		return s.emojiGet(ctx, sl, chat, p.Emoji, p.Image)
	}
	// The account's own picture: by the account, with no Chat.
	if p.Account != "" && p.Chat == "" {
		if p.Avatar == "" {
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
		sl, err := s.slotForAccountID(p.Account)
		if err != nil {
			return nil, err
		}
		return s.ownAvatarGet(ctx, sl, p.Avatar)
	}
	sl, chat, err := s.slotForChat(p.Chat)
	if err != nil {
		return nil, err
	}
	if p.Avatar != "" && p.Member != "" {
		return s.memberAvatarGet(ctx, sl, chat, p.Member, p.Avatar)
	}
	if p.Avatar != "" {
		return s.avatarGet(ctx, sl, chat, p.Avatar)
	}
	m, err := sl.st.GetMessage(chat, p.ID, p.Part)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, protocol.Err(protocol.CodeUnknownMessage)
	}
	if m.File == nil {
		return nil, protocol.Err(protocol.CodeNoFile)
	}
	dir := filepath.Join(sl.dir, "files")
	if err := store.EnsureDir(dir); err != nil {
		return nil, err
	}
	path, err := sl.file(ctx, *m, dir)
	if errors.Is(err, ErrSignedOut) {
		// A file that was not fetched before the sign-out cannot be now.
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	if err != nil {
		return nil, protocol.Err(protocol.CodeNetworkError)
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	return map[string]any{"path": path, "name": m.File.Name, "mime": m.File.Mime, "size": info.Size()}, nil
}

// avatarGet fetches a Chat's avatar to a local file. name is the avatar
// chats.list gave, and a name the Chat no longer has answers no_file, so a
// caller never shows a picture the Chat has replaced.
func (s *Service) avatarGet(ctx context.Context, sl *slot, chat, name string) (any, error) {
	c, err := sl.st.GetChat(chat)
	if err != nil {
		return nil, err
	}
	if c == nil {
		return nil, protocol.Err(protocol.CodeUnknownChat)
	}
	if c.Avatar == "" || avatarName(c.Avatar) != name {
		return nil, protocol.Err(protocol.CodeNoFile)
	}
	return fetchAvatar(ctx, sl, chat, c.Avatar)
}

// memberAvatarGet fetches a Chat member's picture to a local file. name is
// the avatar chats.get gave the member, and a name the member no longer has,
// or a user who is not a member of the Chat, answers no_file, as a Chat's
// does.
func (s *Service) memberAvatarGet(ctx context.Context, sl *slot, chat, member, name string) (any, error) {
	members, err := sl.st.Members(chat)
	if err != nil {
		return nil, err
	}
	in := false
	for _, m := range members {
		in = in || m.ID == member
	}
	// A sender of a stored message counts too, so messages' sender_avatar
	// fetches.
	if !in {
		if in, err = sl.st.IsSender(chat, member); err != nil {
			return nil, err
		}
	}
	if !in {
		return nil, protocol.Err(protocol.CodeNoFile)
	}
	uri := sl.memberAvatar(ctx, member)
	if uri == "" || avatarName(uri) != name {
		return nil, protocol.Err(protocol.CodeNoFile)
	}
	return fetchAvatar(ctx, sl, chat, uri)
}

// emojiGet fetches a custom emoji's picture to a local file. key is a
// reaction's emoji as messages gave it, and name the image they gave with
// it. A key no reaction stored in the Chat has, or a name the emoji no
// longer has, answers no_file, as a member's picture does.
//
// With no name it fetches the picture the emoji has in the Chat now, and
// answers its image too, so a caller can draw an emoji it offers before
// any reaction in the Chat has it. The key must then be stored on a
// reaction in the Chat, or be one the Session knows in a Chat the account
// holds (CustomEmoji), as react would take it.
func (s *Service) emojiGet(ctx context.Context, sl *slot, chat, key, name string) (any, error) {
	in, err := sl.st.HasReactionKey(chat, key)
	if err != nil {
		return nil, err
	}
	if !in && name == "" {
		// Only a Chat the account holds: the Session's lookup answers for
		// any Chat ID.
		c, err := sl.st.GetChat(chat)
		if err != nil {
			return nil, err
		}
		if ce, ok := takesCustomEmoji(sl.sess); ok && c != nil && ce.OwnsCustomEmoji(key) {
			if in, err = ce.KnowsCustomEmoji(ctx, chat, key); err != nil {
				return nil, err
			}
		}
	}
	if !in {
		return nil, protocol.Err(protocol.CodeNoFile)
	}
	_, uri := sl.reactionPicture(ctx, chat, key)
	if uri == "" || (name != "" && emojiImageName(uri) != name) {
		return nil, protocol.Err(protocol.CodeNoFile)
	}
	got, err := fetchAvatar(ctx, sl, chat, uri)
	if err != nil || name != "" {
		return got, err
	}
	out := got.(map[string]any)
	out["image"] = emojiImageName(uri)
	return out, nil
}

// ownAvatarGet fetches the account's own picture to a local file. name is the
// avatar accounts gave, and a name the account no longer has answers no_file,
// as a Chat's does.
func (s *Service) ownAvatarGet(ctx context.Context, sl *slot, name string) (any, error) {
	p, ok := sl.sess.(Profiler)
	if !ok {
		return nil, protocol.Err(protocol.CodeNoFile)
	}
	uri := p.Profile(ctx).Avatar
	if uri == "" || avatarName(uri) != name {
		return nil, protocol.Err(protocol.CodeNoFile)
	}
	return fetchAvatar(ctx, sl, "", uri)
}

// fetchAvatar puts a picture's bytes in the account's files folder and
// answers its path, its type read from its first bytes, and its size.
func fetchAvatar(ctx context.Context, sl *slot, chat, uri string) (any, error) {
	dir := filepath.Join(sl.dir, "files")
	if err := store.EnsureDir(dir); err != nil {
		return nil, err
	}
	path, err := sl.file(ctx, store.Message{Chat: chat, File: &store.File{URI: uri}}, dir)
	if errors.Is(err, ErrSignedOut) {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	if err != nil {
		return nil, protocol.Err(protocol.CodeNetworkError)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	head := make([]byte, 512)
	n, _ := io.ReadFull(f, head)
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return map[string]any{"path": path, "mime": http.DetectContentType(head[:n]), "size": info.Size()}, nil
}

func (s *Service) eventsSince(params json.RawMessage) (any, error) {
	var p struct {
		Seq   int64
		Limit int
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	limit := clamp(p.Limit, 500, 5000)
	events, latest, gap, err := s.journal.Since(p.Seq, limit)
	if err != nil {
		return nil, err
	}
	if events == nil {
		events = []protocol.Event{}
	}
	// more is true when events newer than the last one here were there at
	// the same moment.
	more := len(events) > 0 && events[len(events)-1].Seq < latest
	return map[string]any{"events": events, "latest": latest, "gap": gap, "more": more, "instance": s.journal.Instance()}, nil
}

// fileKind is a sent file's kind as a received one's reads: an image, video
// or audio by its MIME type, so his own photo shows as a photo.
func fileKind(mime string) string {
	switch {
	case strings.HasPrefix(mime, "image/"):
		return "image"
	case strings.HasPrefix(mime, "video/"):
		return "video"
	case strings.HasPrefix(mime, "audio/"):
		return "audio"
	}
	return "file"
}
