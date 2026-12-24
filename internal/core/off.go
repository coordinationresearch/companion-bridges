package core

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/safe"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// A Network that is off keeps its accounts as history and connects none of
// them. Companion names the Networks that are off when it starts the program
// (serve's --off) and while it runs (networks.off). The program holds the
// list in memory only, and it alone writes in account folders, under the data
// folder's lock.
//
// Two facts decide what may still happen on such a Network, and each has one
// home, under Service.mu. Service.off says whether an account may reach its
// Network, and every request that would asks signedOut, never kept alone: the
// account stays listed as open until its sign-out ends. slot.loginEnded says
// that a sign-in ended because its Network went off. Whoever is using the
// sign-in then (loginUses) ends it, so a device the Network authorizes
// meanwhile is signed out and not left behind.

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
	removeMark  = os.Remove
	removeKey   = os.RemoveAll
	replaceMark = os.Rename
)

// signOutWait bounds how long a sign-out waits for the Network to answer.
// Past it the account is signed out here as one whose Network was not told.
var signOutWait = 30 * time.Second

// signOutCloseWait bounds how long a sign-out then waits for the account's
// connection to close. A bridge gives its own disconnect 10 seconds, but one
// that hangs inside a sign-out holds that up too.
var signOutCloseWait = 15 * time.Second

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
// part way never leaves part of a mark, which would read as a whole one. When
// it cannot be written whole, the mark that was there stays as it was: text is
// never written over it in place.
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
		err = replaceMark(temp, path)
	}
	if err != nil {
		os.Remove(temp)
		return err
	}
	// The rename is synced too, before any key goes: a crash must never keep
	// a key's removal and lose the mark (rv-392840d-d8d08fcf).
	return syncDir(dir)
}

// syncDir flushes a folder's entries, such as a rename in it, to the drive.
var syncDir = func(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if closeErr := d.Close(); err == nil {
		err = closeErr
	}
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
		// A stop may have come before the answers went, too.
		s.forgetAnswers(network, folderAccount(dir))
		return m, false, removeKeys(dir)
	}
	off := s.isOff(network) || s.isUnmarked(dir)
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
	s.forgetAnswers(network, account)
	if writeMark(dir, account, true) != nil {
		s.logf("an account on a Network that is off could not be marked")
		if off {
			// With no mark on the drive the keys stay, and the next start
			// tries again. The account still does not connect.
			return m, true, nil
		}
	}
	s.mu.Lock()
	delete(s.unmarked, dir)
	s.mu.Unlock()
	return m, true, removeKeys(dir)
}

// isUnmarked reports whether a folder's sign-out began and its mark is still
// to be written.
func (s *Service) isUnmarked(dir string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unmarked[dir]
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

// signedOut reports whether nothing may reach the Network for sl's account:
// it is kept as history, its Network is off and its sign-out is on its way,
// or that sign-out has begun, which a Network turned back on does not stop.
// SetOff changes the list under the same lock, so a request that asks after
// networks.off answered finds the Network off.
func (s *Service) signedOut(sl *slot) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return sl.kept || sl.signingOff || s.off[sl.network]
}

// file is the Session's File. While an account on a Network that is off waits
// for its sign-out, it answers as the kept history will: a file fetched
// before, and ErrSignedOut for any other.
func (sl *slot) file(ctx context.Context, m store.Message, dir string) (string, error) {
	if sl.kept || !sl.svc.signedOut(sl) {
		return sl.sess.File(ctx, m, dir)
	}
	kept, err := sl.svc.networks[sl.network].OpenKept(ctx, sl.dir, sl.st, sl.accountName())
	if err != nil {
		return "", err
	}
	defer kept.Close()
	return kept.File(ctx, m, dir)
}

// SetOff replaces the list of Networks that are off, and returns those it
// turned off now. A name this build does not carry is ignored. gen orders
// the lists, since requests run side by side: one older than the last list
// taken changes nothing.
//
// Every sign-in running on a Network it turned off is ended, and every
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
		if !off[sl.network] || sl.loginEnded {
			continue
		}
		sl.loginEnded = true
		// Whoever is using the sign-in now ends it (doneLogin, afterStep), so
		// no folder goes from under a join and no device that the Network has
		// just authorized is left behind. A wait for the Network is cut short.
		if sl.loginUses == 0 {
			delete(s.logins, id)
			s.background(func() { s.cancelLogin(sl, id) })
		} else if sl.loginWaiting {
			s.background(func() { s.endWait(sl) })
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
	sl.signingOff = due && open
	s.mu.Unlock()
	if !due || !open {
		return
	}
	s.finishSignOut(context.Background(), sl, true, !tellNetwork(sl.sess))
}

// tellNetwork signs a Session out at its Network and reports whether the
// Network was told, by signOutWait at the latest.
func tellNetwork(sess Session) bool {
	return askSignOut(func(ctx context.Context) bool {
		if t, ok := sess.(SignOutTeller); ok {
			return t.SignOut(ctx)
		}
		return sess.Logout(ctx) == nil
	})
}

// askLogout is a Session's Logout, by signOutWait at the latest. It reports
// whether Logout ended with no error.
func askLogout(sess Session) bool {
	return askSignOut(func(ctx context.Context) bool { return sess.Logout(ctx) == nil })
}

// askSignOut runs a connector's sign-out and gives its answer. The caller
// holds the account's turn, and a connector can go on past the end of its
// context, so past signOutWait the answer is false and the call is left to
// end on its own. A panic answers false too. Either way the caller goes on
// to end the sign-in here.
func askSignOut(signOut func(ctx context.Context) bool) bool {
	ctx, cancel := context.WithTimeout(context.Background(), signOutWait)
	defer cancel()
	var told atomic.Bool
	return endsWithin(signOutWait, "a sign-out", func() { told.Store(signOut(ctx)) }) && told.Load()
}

// endsWithin runs fn on its own goroutine and reports whether it ended within
// limit. One that did not goes on alone.
func endsWithin(limit time.Duration, where string, fn func()) bool {
	ended := make(chan struct{})
	safe.Go(where, func() {
		defer close(ended)
		fn()
	})
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-ended:
		return true
	case <-timer.C:
		return false
	}
}

// forgetAnswers drops what an account's writes answered, which can hold
// message text, as every sign-out does. The write keys stay with their
// status, so a key from before never runs twice if the account comes back.
func (s *Service) forgetAnswers(network, account string) {
	if err := s.writes.ForgetResults(network, account); err != nil {
		s.logf("the answers of old writes were not removed")
	}
}

// forgetIfSignedOut drops the answer a write stored after its account began
// signing out. A write the sign-out didn't wait for can finish after the
// sign-out cleared the answers, and must not put one back
// (rv-392840d-6fcccd74).
func (s *Service) forgetIfSignedOut(sl *slot, account string) {
	if s.signedOut(sl) {
		s.forgetAnswers(sl.network, account)
	}
}

// cancelLogin ends a sign-in that SetOff took off the list of running ones.
func (s *Service) cancelLogin(sl *slot, id string) {
	stopWait(sl)
	s.abandonLogin(sl)
	s.loginFailed(sl, id, protocol.CodeUnknownNetwork)
}

// loginFailed sends the event of a sign-in that the program ended, with one
// of the fixed answer codes.
func (s *Service) loginFailed(sl *slot, id, code string) {
	s.emit(sl.network, "", "login.step", map[string]any{"login": id, "step": Step{Type: StepFailed}, "code": code})
}

// stopWait cuts short a sign-in's wait for the Network.
func stopWait(sl *slot) {
	sl.mu.Lock()
	cancel := sl.loginCancel
	sl.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// endWait cuts short the wait of a sign-in that SetOff ended, and waitLogin
// then ends the sign-in. A wait whose sign-in the Network has authorized
// already is left to end by itself: cut short, it would give no account to
// sign out, and the device would stay linked.
func (s *Service) endWait(sl *slot) {
	if a, ok := sl.sess.(LoginAuthorizer); ok && a.LoginAuthorized() {
		return
	}
	stopWait(sl)
}

// useLogin finds a running sign-in for a request that moves it on. Until the
// request calls doneLogin or goOn, SetOff leaves the sign-in to it.
func (s *Service) useLogin(id string) (*slot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.logins[id]
	if sl == nil {
		return nil, protocol.Err(protocol.CodeUnknownLogin)
	}
	if sl.loginEnded {
		return nil, protocol.Err(protocol.CodeUnknownNetwork)
	}
	sl.loginUses++
	return sl, nil
}

// endedByOff reports whether a sign-in is still listed as running though its
// Network went off, so the one using it has it to end.
func (s *Service) endedByOff(sl *slot) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return sl.loginEnded && s.logins[sl.loginID] == sl
}

// doneLogin ends a use of a sign-in. When the sign-in is still running and
// its Network went off meanwhile, it cancels the sign-in and returns the error
// to answer. A sign-in that completed is off the list, and completeSignIn has
// seen to it.
func (s *Service) doneLogin(sl *slot) error {
	s.mu.Lock()
	sl.loginUses--
	ended := sl.loginEnded && s.logins[sl.loginID] == sl
	last := ended && sl.loginUses == 0
	if last {
		delete(s.logins, sl.loginID)
	}
	s.mu.Unlock()
	if last {
		s.abandonLogin(sl)
	}
	if ended {
		return protocol.Err(protocol.CodeUnknownNetwork)
	}
	return nil
}

// goOn ends a request's use of a sign-in after step. When the step waits for
// the Network, waitLogin takes the use over, so at no time is a sign-in that
// waits without one.
func (s *Service) goOn(ctx context.Context, sl *slot, step *Step) error {
	s.mu.Lock()
	wait := step.Waits && !sl.loginEnded
	if wait {
		sl.loginWaiting = true
	}
	s.mu.Unlock()
	if !wait {
		return s.doneLogin(sl)
	}
	s.background(func() { s.waitLogin(ctx, sl) })
	return nil
}

// refuseSignIn ends a sign-in that the Network completed after it went off.
// The new device is signed out at the Network and nothing of the sign-in
// stays. The account's own folder, if it has one, is not touched.
func (s *Service) refuseSignIn(sl *slot) error {
	if !tellNetwork(sl.sess) {
		s.logf("a sign-in on a Network that is off may still be listed there")
	}
	s.abandonLogin(sl)
	return protocol.Err(protocol.CodeUnknownNetwork)
}
