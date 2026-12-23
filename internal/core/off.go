package core

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/safe"
)

// A Network that is off keeps its accounts as history and connects none of
// them. Companion names the Networks that are off when it starts the program
// (serve's --off) and while it runs (networks.off). The program holds the
// list in memory only, and it alone writes in account folders, under the data
// folder's lock.

const (
	// untoldLine is the second line of a mark whose Network was not told of
	// the sign-out, and may still list the sign-in.
	untoldLine = "untold"
	// peerLine is the second line of a mark that Companion itself wrote
	// before it named the Networks that are off to the program. Such a mark
	// is a request the program may not have acted on yet, not a record.
	peerLine = "peer: network not told"
	// markTemp is what a mark is called until it is whole. removeKeys
	// removes one that a stop left behind.
	markTemp = "kept.new"
)

// A test makes these fail.
var (
	removeMark = os.Remove
	removeKey  = os.RemoveAll
)

// offLogoutWait bounds how long a sign-out waits for a Network that is off
// to answer. Past it the account is kept as one whose Network was not told.
var offLogoutWait = 30 * time.Second

// errNetworkOff refuses to open a sign-in's folder on a Network that is off.
var errNetworkOff = errors.New("the Network is off")

// mark is what the file named kept in an account folder says.
type mark struct {
	// kept: the program signed the account out. Its keys go, and the folder
	// opens as history only, whether its Network is on or off.
	kept bool
	// asked: Companion wrote the mark, and the program has not recorded that
	// it acted on it.
	asked bool
	// untold: the Network was not told of the sign-out.
	untold bool
}

// readMark reads a folder's mark. Anything but Companion's own line, an
// empty file among them, is a mark of the program's. A mark that is there
// and cannot be read is an error, so the folder neither connects nor loses
// its keys on a guess.
func readMark(dir string) (mark, error) {
	path := filepath.Join(dir, keptFile)
	info, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return mark{}, nil
	}
	if err != nil {
		return mark{}, err
	}
	if !info.Mode().IsRegular() {
		return mark{kept: true}, nil
	}
	text, err := os.ReadFile(path)
	if err != nil {
		return mark{}, err
	}
	second := ""
	if lines := strings.Split(string(text), "\n"); len(lines) > 1 {
		second = lines[1]
	}
	switch second {
	case peerLine:
		return mark{asked: true, untold: true}, nil
	case untoldLine:
		return mark{kept: true, untold: true}, nil
	}
	return mark{kept: true}, nil
}

// writeMark records that the program signed an account out. The mark is
// written under another name and then renamed, so a full drive or a stop
// part way never leaves part of a mark, which would read as a whole one.
func writeMark(dir, account string, untold bool) error {
	text := account + "\n"
	if untold {
		text += untoldLine + "\n"
	}
	temp, path := filepath.Join(dir, markTemp), filepath.Join(dir, keptFile)
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(text)
	if err == nil {
		err = f.Chmod(0o600)
	}
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		if err = os.Rename(temp, path); err == nil {
			return nil
		}
		// A mark that is there and may not be replaced, by its access list,
		// can still take new text.
		if _, statErr := os.Stat(path); statErr == nil {
			err = os.WriteFile(path, []byte(text), 0o600)
		}
	}
	os.Remove(temp)
	return err
}

// settleMark decides how an account folder opens, before anything in it
// does. The answer's kept says to open its history only. fresh says that
// this call signed the account out, so nobody has been told of it yet.
//
//   - The program's own mark: any keys a stop left behind go.
//   - No mark, or Companion's, on a Network that is off: the account is
//     marked and its keys go. The Network is never contacted, so it is untold.
//   - Companion's mark on a Network that is on, with the sign-in gone: an
//     older program acted on it, so that is finished and recorded.
//   - Companion's mark on a Network that is on, with the sign-in there: no
//     program acted on it, and the Network came back first. The mark goes and
//     the account connects. One that cannot be removed changes nothing.
func (s *Service) settleMark(network, dir string) (m mark, fresh bool, err error) {
	m, err = readMark(dir)
	if err != nil {
		return mark{}, false, err
	}
	if m.kept {
		return m, false, removeKeys(dir)
	}
	off := s.isOff(network)
	if !off {
		if !m.asked {
			return mark{}, false, nil
		}
		if s.networks[network].HoldsSignIn(dir) {
			if removeMark(filepath.Join(dir, keptFile)) != nil {
				s.logf("an old mark on an account folder could not be removed")
			}
			return mark{}, false, nil
		}
	}
	account := folderAccount(dir)
	if !validAccount(account) {
		// A sign-in that has not completed names no account to keep.
		return mark{}, false, errNetworkOff
	}
	m = mark{kept: true, untold: true}
	if writeMark(dir, account, true) != nil {
		s.logf("an account on a Network that is off could not be marked")
		if off {
			// With no mark on the drive the keys stay, and the next start
			// tries again. The account still does not connect.
			return m, true, nil
		}
	}
	return m, true, removeKeys(dir)
}

// folderAccount is the account a folder belongs to: its own name, or for a
// finished sign-in still in its pending folder the one its marker holds.
func folderAccount(dir string) string {
	if base := filepath.Base(dir); !strings.HasPrefix(base, ".") {
		return base
	}
	text, _ := os.ReadFile(filepath.Join(dir, markerFile))
	return strings.TrimSpace(string(text))
}

func (s *Service) isOff(network string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.off[network]
}

// SetOff replaces the list of Networks that are off, and returns those it
// turned off now. A name this build does not carry is ignored. gen orders
// the lists, since requests run side by side: one older than the last list
// taken changes nothing.
//
// Every sign-in running on a Network it turned off is cancelled, and every
// account signed in there is signed out, in the background. The list changes
// and the accounts are counted under one lock, and an account joins the list
// of open ones under that lock too (openSlot, completeSignIn). So one that
// opens meanwhile either is counted here or finds its Network off.
func (s *Service) SetOff(gen int64, names []string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if gen < s.offGen {
		return nil
	}
	off, turned := map[string]bool{}, []string{}
	for _, name := range names {
		if _, known := s.networks[name]; !known || off[name] {
			continue
		}
		off[name] = true
		if !s.off[name] {
			turned = append(turned, name)
		}
	}
	s.off, s.offGen = off, gen
	if len(turned) == 0 || s.closed {
		return turned
	}
	signingIn := map[*slot]bool{}
	for id, sl := range s.logins {
		signingIn[sl] = true
		// A request that is using the sign-in now ends it itself (doneLogin,
		// completeSignIn), so no folder goes from under a join.
		if off[sl.network] && sl.loginUses == 0 {
			delete(s.logins, id)
			s.background(func() { s.cancelLogin(sl, id) })
		}
	}
	for _, sl := range s.slots {
		if !signingIn[sl] {
			s.signOutIfOff(sl)
		}
	}
	return turned
}

// networksOff is the request behind SetOff. It answers before the sign-outs
// end; each account's account.state event says when its own has.
func (s *Service) networksOff(params json.RawMessage) (any, error) {
	var p struct {
		Networks *[]string
		Gen      *int64
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	// A list left out would read as an empty one, which turns every Network
	// back on.
	if p.Networks == nil || p.Gen == nil || *p.Gen < 0 {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	s.SetOff(*p.Gen, *p.Networks)
	return map[string]any{}, nil
}

// signOutIfOff signs a slot's account out in the background when its Network
// is off. The caller holds s.mu, and the slot is open and not a sign-in that
// is still running.
func (s *Service) signOutIfOff(sl *slot) {
	if s.closed || sl.kept || !s.off[sl.network] || sl.accountName() == "" {
		return
	}
	s.background(func() { s.signOutOff(sl) })
}

// signOutOff signs one account out because its Network is off.
func (s *Service) signOutOff(sl *slot) {
	account := sl.accountName()
	defer s.takeTurn(sl.network, account)()
	// A logout or a new sign-in may have run first and closed this slot, the
	// Network may be back on, or the program may be stopping, in which case
	// the next start is told again.
	s.mu.Lock()
	due := !s.closed && s.off[sl.network]
	open := false
	for _, other := range s.slots {
		open = open || other == sl
	}
	s.mu.Unlock()
	if !due || !open {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), offLogoutWait)
	defer cancel()
	s.finishSignOut(ctx, sl, !tellNetwork(ctx, sl.sess))
}

// tellNetwork signs a Session out at its Network and reports whether the
// Network was told. A panic counts as not told, so the account still ends
// signed out here.
func tellNetwork(ctx context.Context, sess Session) (told bool) {
	defer safe.Catch("a sign-out")
	if t, ok := sess.(SignOutTeller); ok {
		return t.SignOut(ctx)
	}
	return sess.Logout(ctx) == nil
}

// cancelLogin ends a sign-in that SetOff took off the list of running ones.
func (s *Service) cancelLogin(sl *slot, id string) {
	sl.mu.Lock()
	cancel := sl.loginCancel
	sl.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.abandonLogin(sl)
	s.emit(sl.network, "", "login.step", map[string]any{"login": id, "step": Step{Type: StepFailed}, "code": protocol.CodeUnknownNetwork})
}

// useLogin finds a running sign-in for a request that moves it on. Until the
// request calls doneLogin, SetOff leaves the sign-in to it.
func (s *Service) useLogin(id string) (*slot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.logins[id]
	if sl == nil {
		return nil, protocol.Err(protocol.CodeUnknownLogin)
	}
	if s.off[sl.network] {
		return nil, protocol.Err(protocol.CodeUnknownNetwork)
	}
	sl.loginUses++
	return sl, nil
}

// doneLogin ends a useLogin. When the sign-in is still running and its
// Network went off meanwhile, it cancels the sign-in and returns the error
// to answer. A sign-in that completed is off the list, and completeSignIn has
// seen to it.
func (s *Service) doneLogin(sl *slot) error {
	s.mu.Lock()
	sl.loginUses--
	off := s.logins[sl.loginID] == sl && s.off[sl.network]
	last := off && sl.loginUses == 0
	if last {
		delete(s.logins, sl.loginID)
	}
	s.mu.Unlock()
	if last {
		s.abandonLogin(sl)
	}
	if off {
		return protocol.Err(protocol.CodeUnknownNetwork)
	}
	return nil
}
