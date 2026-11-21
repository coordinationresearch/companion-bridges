package core

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/safe"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

const (
	pendingPrefix = ".pending-"
	asidePrefix   = ".old-"
	markerFile    = "account"
	idSep         = "##"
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
	bg        sync.WaitGroup

	stop     chan struct{}
	stopOnce sync.Once
}

type slot struct {
	svc     *Service
	network string
	dir     string
	sess    Session
	st      *store.Store

	mu          sync.Mutex
	state       string
	code        string
	account     string
	loginID     string
	loginCancel context.CancelFunc
	lastStep    *Step
	progressAt  time.Time
	closed      bool
}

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
		networks: map[string]Network{}, logins: map[string]*slot{}, stop: make(chan struct{}),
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
	return s.openFolders(ctx)
}

func (s *Service) openFolders(ctx context.Context) error {
	for _, name := range s.order {
		base := filepath.Join(s.dataDir, name)
		if err := store.EnsureDir(base); err != nil {
			return err
		}
		entries, err := os.ReadDir(base)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			if s.isClosed() {
				return nil
			}
			folder := e.Name()
			if strings.HasPrefix(folder, asidePrefix) {
				// A folder moved aside by a newer sign-in holds the old
				// device's keys, and the stop came before it was removed.
				s.removeAside(filepath.Join(base, folder))
				continue
			}
			if strings.HasPrefix(folder, pendingPrefix) {
				folder = s.settlePending(base, folder)
				if folder == "" {
					continue
				}
			} else if strings.HasPrefix(folder, ".") {
				continue
			}
			if _, err := s.openSlot(ctx, name, filepath.Join(base, folder)); err != nil {
				s.logf("an account folder did not open")
			}
		}
	}
	return nil
}

// settlePending gives a finished sign-in's folder its account name, and
// removes a folder whose sign-in never finished. It runs before any
// database in the folder is open.
func (s *Service) settlePending(base, folder string) string {
	dir := filepath.Join(base, folder)
	marker, err := os.ReadFile(filepath.Join(dir, markerFile))
	account := strings.TrimSpace(string(marker))
	if err != nil || !validAccount(account) {
		os.RemoveAll(dir)
		return ""
	}
	target := filepath.Join(base, account)
	aside := ""
	if _, err := os.Stat(target); err == nil {
		aside = filepath.Join(base, fmt.Sprintf("%s%s-%d", asidePrefix, account, time.Now().Unix()))
		if os.Rename(target, aside) != nil {
			return folder
		}
	}
	if os.Rename(dir, target) != nil {
		return folder
	}
	if aside != "" {
		s.removeAside(aside)
	}
	return account
}

// removeAside deletes an account folder that a newer sign-in replaced. It
// holds the old linked device's keys, so it does not outlive the sign-in.
func (s *Service) removeAside(dir string) {
	if !strings.HasPrefix(filepath.Base(dir), asidePrefix) {
		return
	}
	if os.RemoveAll(dir) != nil {
		s.logf("an older account folder could not be removed")
	}
}

func validAccount(a string) bool {
	return a != "" && !strings.HasPrefix(a, ".") && !strings.ContainsAny(a, "/\\\x00") && !strings.Contains(a, idSep)
}

func (s *Service) openSlot(ctx context.Context, network, dir string) (*slot, error) {
	if err := store.EnsureDir(dir); err != nil {
		return nil, err
	}
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		return nil, err
	}
	sl := &slot{svc: s, network: network, dir: dir, st: st, state: StateSignedOut}
	// A settled folder is named after its account, so events sent while the
	// Session opens already carry it.
	if base := filepath.Base(dir); !strings.HasPrefix(base, ".") {
		sl.account = base
	}
	sess, err := s.networks[network].Open(ctx, dir, st, sl)
	if err != nil {
		st.Close()
		return nil, err
	}
	sl.mu.Lock()
	sl.sess = sess
	if account := sess.Account(); account != "" {
		sl.account = account
	}
	sl.mu.Unlock()
	s.mu.Lock()
	if s.closed {
		// Close has taken its list of slots, so this one closes here.
		s.mu.Unlock()
		sl.close()
		return nil, errClosed
	}
	s.slots = append(s.slots, sl)
	s.mu.Unlock()
	return sl, nil
}

func (sl *slot) close() {
	sl.mu.Lock()
	if sl.closed {
		sl.mu.Unlock()
		return
	}
	sl.closed = true
	cancel := sl.loginCancel
	sl.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	sl.sess.Close()
	sl.st.Close()
}

func (s *Service) dropSlot(sl *slot) {
	s.mu.Lock()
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
	s.mu.Unlock()
	sl.close()
}

// Close stops every Session. It first waits for a Start that is still
// opening folders, so no Session opens after its store has closed, and it
// ends only when the sign-ins it was waiting on have let go.
func (s *Service) Close() {
	s.mu.Lock()
	s.closed = true
	started := s.startDone
	s.mu.Unlock()
	if started != nil {
		<-started
	}
	s.mu.Lock()
	slots := append([]*slot(nil), s.slots...)
	s.slots = nil
	s.mu.Unlock()
	for _, sl := range slots {
		sl.close()
	}
	s.bg.Wait()
	s.writes.Close()
	s.journal.Close()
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

type chatOut struct {
	ID      string `json:"id"`
	Account string `json:"account"`
	store.Chat
	OwnChat bool `json:"own_chat"`
}

type messageOut struct {
	Chat string `json:"chat"`
	store.Message
	SenderName string `json:"sender_name,omitempty"`
}

func (sl *slot) chatOut(c store.Chat) chatOut {
	account := sl.accountName()
	return chatOut{ID: chatID(sl.network, account, c.ID), Account: accountID(sl.network, account), Chat: c, OwnChat: sl.sess != nil && sl.sess.IsOwnChat(c.ID)}
}

func (sl *slot) messageOut(m store.Message) messageOut {
	return messageOut{Chat: chatID(sl.network, sl.accountName(), m.Chat), Message: m, SenderName: sl.st.ContactName(m.Sender)}
}

// State implements Sink.
func (sl *slot) State(state, code string) {
	defer safe.Catch("an event from the Network")
	sl.mu.Lock()
	same := sl.state == state && sl.code == code
	sl.state, sl.code = state, code
	sl.mu.Unlock()
	if !same {
		sl.emit("account.state", map[string]any{"state": state, "code": code})
	}
}

// ChatChanged implements Sink.
func (sl *slot) ChatChanged(chat, reason string) {
	defer safe.Catch("an event from the Network")
	c, err := sl.st.GetChat(chat)
	if err != nil || c == nil {
		return
	}
	sl.emit("chat.changed", map[string]any{"chat": sl.chatOut(*c), "reason": reason})
}

// ChatGone implements Sink.
func (sl *slot) ChatGone(chat string) {
	defer safe.Catch("an event from the Network")
	sl.emit("chat.changed", map[string]any{"chat": map[string]any{"id": chatID(sl.network, sl.accountName(), chat)}, "reason": "gone"})
}

// MessageNew implements Sink.
func (sl *slot) MessageNew(m store.Message) {
	defer safe.Catch("an event from the Network")
	sl.emit("message.new", map[string]any{"message": sl.messageOut(m)})
}

// MessageChanged implements Sink.
func (sl *slot) MessageChanged(chat, id, part string) {
	defer safe.Catch("an event from the Network")
	m, err := sl.st.GetMessage(chat, id, part)
	if err != nil || m == nil {
		return
	}
	sl.emit("message.changed", map[string]any{"message": sl.messageOut(*m)})
}

// MessageGone implements Sink.
func (sl *slot) MessageGone(chat, id, part string) {
	defer safe.Catch("an event from the Network")
	sl.emit("message.gone", map[string]any{"chat": chatID(sl.network, sl.accountName(), chat), "id": id, "part": part})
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
	sl.emit("sync.progress", p)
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

// Handle answers one request.
func (s *Service) Handle(ctx context.Context, method string, params json.RawMessage) (any, error) {
	switch method {
	case "hello":
		return s.hello()
	case "accounts":
		return s.accounts()
	case "login.start":
		return s.loginStart(ctx, params)
	case "login.submit":
		return s.loginSubmit(ctx, params)
	case "login.cancel":
		return s.loginCancel(params)
	case "logout":
		return s.logout(ctx, params)
	case "chats.list":
		return s.chatsList(params)
	case "chats.get":
		return s.chatsGet(params)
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
	case "markRead":
		return s.markRead(ctx, params)
	case "file.get":
		return s.fileGet(ctx, params)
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
	}
	var nets []networkOut
	for _, name := range s.order {
		nets = append(nets, networkOut{ID: name, Flows: s.networks[name].Flows(), Writes: "own_chat_only"})
	}
	latest, err := s.journal.Latest()
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"program": "companion-bridges", "protocol": protocol.Version,
		"version": s.build.Version, "commit": s.build.Commit, "source": s.build.Source,
		"networks": nets, "seq": latest,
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
}

func (sl *slot) accountOut() accountOut {
	sl.mu.Lock()
	out := accountOut{ID: accountID(sl.network, sl.account), Network: sl.network, Account: sl.account, State: sl.state, Code: sl.code, Folder: sl.dir}
	sl.mu.Unlock()
	if own := sl.sess.OwnChats(); len(own) > 0 {
		out.OwnChat = chatID(sl.network, out.Account, own[0])
	}
	out.Chats, out.Messages, _ = sl.st.Counts()
	return out
}

func (s *Service) accounts() (any, error) {
	s.mu.Lock()
	slots := append([]*slot(nil), s.slots...)
	s.mu.Unlock()
	out := []accountOut{}
	for _, sl := range slots {
		if sl.accountName() == "" {
			continue
		}
		out = append(out, sl.accountOut())
	}
	return map[string]any{"accounts": out}, nil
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
	if p.Flow == "" {
		if flows := network.Flows(); len(flows) > 0 {
			p.Flow = flows[0].ID
		}
	}
	s.mu.Lock()
	for _, sl := range s.logins {
		if sl.network == p.Network {
			s.mu.Unlock()
			return nil, protocol.Err(protocol.CodeLoginRunning)
		}
	}
	s.mu.Unlock()
	loginID := randomID()
	dir := filepath.Join(s.dataDir, p.Network, pendingPrefix+loginID)
	sl, err := s.openSlot(context.WithoutCancel(ctx), p.Network, dir)
	if err != nil {
		os.RemoveAll(dir)
		return nil, protocol.Err(protocol.CodeLoginFailed)
	}
	loginCtx, cancel := context.WithCancel(context.Background())
	sl.mu.Lock()
	sl.loginID, sl.loginCancel = loginID, cancel
	sl.mu.Unlock()
	s.mu.Lock()
	s.logins[loginID] = sl
	s.mu.Unlock()
	step, err := sl.sess.LoginStart(loginCtx, p.Flow)
	if err != nil {
		s.abandonLogin(sl)
		return nil, protocol.Err(protocol.CodeLoginFailed)
	}
	if err := s.afterStep(sl, step); err != nil {
		return nil, err
	}
	if step.Waits {
		s.background(func() { s.waitLogin(loginCtx, sl) })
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
// and an older folder for the same account steps aside.
func (s *Service) afterStep(sl *slot, step *Step) error {
	if step.Type != StepComplete {
		return nil
	}
	if !validAccount(step.Account) {
		s.abandonLogin(sl)
		return protocol.Err(protocol.CodeLoginFailed)
	}
	aside := ""
	if old := s.slotFor(sl.network, step.Account); old != nil && old != sl {
		s.dropSlot(old)
		aside = filepath.Join(filepath.Dir(old.dir), fmt.Sprintf("%s%s-%d", asidePrefix, step.Account, time.Now().Unix()))
		if os.Rename(old.dir, aside) != nil {
			s.logf("an older account folder could not be moved aside")
			aside = ""
		}
	}
	marker := filepath.Join(sl.dir, markerFile)
	if err := os.WriteFile(marker, []byte(step.Account+"\n"), 0o600); err != nil {
		return err
	}
	os.Chmod(marker, 0o600)
	// The new sign-in is complete and marked, so the old device's keys go.
	// The write keys are in writes.db and stay.
	if aside != "" {
		s.removeAside(aside)
	}
	sl.mu.Lock()
	sl.account = step.Account
	sl.loginCancel = nil
	sl.mu.Unlock()
	s.mu.Lock()
	delete(s.logins, sl.loginID)
	s.mu.Unlock()
	return nil
}

// abandonLogin closes an unfinished sign-in and removes its folder.
func (s *Service) abandonLogin(sl *slot) {
	sl.sess.LoginCancel()
	s.dropSlot(sl)
	if strings.HasPrefix(filepath.Base(sl.dir), pendingPrefix) && sl.accountName() == "" {
		os.RemoveAll(sl.dir)
	}
}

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
			if ctx.Err() == nil {
				sl.svc.emit(sl.network, "", "login.step", map[string]any{"login": sl.loginID, "step": Step{Type: StepFailed}})
				s.abandonLogin(sl)
			}
			return
		}
		if err := s.afterStep(sl, step); err != nil {
			sl.svc.emit(sl.network, "", "login.step", map[string]any{"login": sl.loginID, "step": Step{Type: StepFailed}})
			return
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
	sl, err := s.loginSlot(p.Login)
	if err != nil {
		return nil, err
	}
	step, err := sl.sess.LoginSubmit(context.WithoutCancel(ctx), p.Fields)
	if err != nil {
		s.abandonLogin(sl)
		return nil, protocol.Err(protocol.CodeLoginFailed)
	}
	if err := s.afterStep(sl, step); err != nil {
		return nil, err
	}
	if step.Waits {
		sl.mu.Lock()
		loginCtx, cancel := context.WithCancel(context.Background())
		sl.loginCancel = cancel
		sl.mu.Unlock()
		s.background(func() { s.waitLogin(loginCtx, sl) })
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
	sl.mu.Lock()
	cancel := sl.loginCancel
	sl.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.abandonLogin(sl)
	return map[string]any{}, nil
}

func (s *Service) logout(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct{ Account string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	sl, err := s.slotForAccountID(p.Account)
	if err != nil {
		return nil, err
	}
	logoutErr := sl.sess.Logout(context.WithoutCancel(ctx))
	sl.State(StateSignedOut, "")
	s.dropSlot(sl)
	// The folder holds the sign-in and the account's history. Both go. The
	// account's write keys stay in writes.db without what they answered, so
	// a key from before still never runs twice if the account comes back.
	if err := s.writes.ForgetResults(sl.network, sl.accountName()); err != nil {
		s.logf("the answers of old writes were not removed")
	}
	base := filepath.Join(s.dataDir, sl.network)
	if filepath.Dir(sl.dir) == base && filepath.Base(sl.dir) != "" {
		os.RemoveAll(sl.dir)
	}
	if logoutErr != nil {
		return map[string]any{"network_told": false}, nil
	}
	return map[string]any{"network_told": true}, nil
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

func (s *Service) chatsList(params json.RawMessage) (any, error) {
	var p struct {
		Account string
		Cursor  string
		Limit   int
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
	var c store.ChatCursor
	if has, err := decodeCursor(p.Cursor, &c); err != nil {
		return nil, err
	} else if has {
		after = &c
	}
	limit := clamp(p.Limit, 100, 1000)
	// One more than asked, so "more" is true only when a next page has a Chat.
	chats, err := sl.st.ListChats(after, limit+1)
	if err != nil {
		return nil, err
	}
	more := len(chats) > limit
	if more {
		chats = chats[:limit]
	}
	out := make([]chatOut, 0, len(chats))
	for _, c := range chats {
		out = append(out, sl.chatOut(c))
	}
	res := map[string]any{"chats": out, "more": more}
	if more {
		last := chats[len(chats)-1]
		res["next"] = encodeCursor(store.ChatCursor{TS: last.LastTS, ID: last.ID})
	}
	return res, nil
}

func (s *Service) chatsGet(params json.RawMessage) (any, error) {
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
	return map[string]any{"chat": sl.chatOut(*c)}, nil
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
	if p.Older {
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
	res := map[string]any{"messages": out, "more": more, "fetched_older": fetched}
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

// guardOwnChat is the one gate every write passes before anything is stored
// or sent. In this version a write may only go to the signed-in account's
// own "message yourself" Chat. No flag, setting or parameter opens it.
func guardOwnChat(sess Session, chat string) error {
	if chat == "" || !sess.IsOwnChat(chat) {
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
// that was seen before is never run again.
func (s *Service) write(method, chatParam, key string, run func(sl *slot, chat string) (any, error)) (any, error) {
	sl, chat, err := s.slotForChat(chatParam)
	if err != nil {
		return nil, err
	}
	if err := guardOwnChat(sl.sess, chat); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, protocol.Err(protocol.CodeKeyRequired)
	}
	account := sl.accountName()
	if account == "" {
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
	w, err = s.writes.Get(sl.network, account, key)
	if err != nil {
		return nil, err
	}
	return writeStatus(w), nil
}

func (s *Service) send(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Chat, Key, Text string
		ReplyTo         string `json:"reply_to"`
		File            *struct{ Path, Name, Mime string }
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if p.Text == "" && p.File == nil {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	return s.write("send", p.Chat, p.Key, func(sl *slot, chat string) (any, error) {
		out := Outgoing{Text: p.Text}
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
			kind = "file"
			file = &store.File{Name: out.FileName, Mime: out.Mime, Size: info.Size()}
		}
		if p.ReplyTo != "" {
			target, err := sl.st.GetMessage(chat, p.ReplyTo, "")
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
		// The sending device gets no echo of its own message, so record it here.
		m := store.Message{Chat: chat, ID: sent.ID, Part: sent.Part, Ref: sent.Ref, Sender: sent.Sender, FromMe: true, TS: sent.TS, Kind: kind, Text: p.Text, ReplyTo: p.ReplyTo, File: file}
		sl.st.EnsureChat(chat, "", "")
		if _, err := sl.st.InsertMessages([]store.Message{m}, false); err != nil {
			s.logf("a sent message was not stored")
		}
		sl.MessageNew(m)
		return map[string]any{"message": sl.messageOut(m)}, nil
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
	var p struct{ Chat, Key, Message, Emoji string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if p.Message == "" || p.Emoji == "" {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	return s.write("react", p.Chat, p.Key, func(sl *slot, chat string) (any, error) {
		target, err := sl.st.GetMessage(chat, p.Message, "")
		if err != nil || target == nil {
			return nil, NotSent(errors.New("message unknown"))
		}
		if err := sl.sess.React(context.WithoutCancel(ctx), chat, *target, p.Emoji); err != nil {
			return nil, err
		}
		sl.st.PutReaction(chat, target.ID, store.Reaction{Sender: sl.accountName(), Emoji: p.Emoji, FromMe: true, TS: time.Now().UnixMilli()}, true)
		sl.MessageChanged(chat, target.ID, target.Part)
		return map[string]any{}, nil
	})
}

func (s *Service) markRead(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct{ Chat, Key string }
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	return s.write("markRead", p.Chat, p.Key, func(sl *slot, chat string) (any, error) {
		latest, err := sl.st.LatestMessage(chat)
		if err != nil {
			return nil, NotSent(err)
		}
		if err := sl.sess.MarkRead(context.WithoutCancel(ctx), chat, latest); err != nil {
			return nil, err
		}
		sl.st.SetChatUnread(chat, 0)
		sl.ChatChanged(chat, "read")
		return map[string]any{}, nil
	})
}

func (s *Service) fileGet(ctx context.Context, params json.RawMessage) (any, error) {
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
	if m.File == nil {
		return nil, protocol.Err(protocol.CodeNoFile)
	}
	dir := filepath.Join(sl.dir, "files")
	if err := store.EnsureDir(dir); err != nil {
		return nil, err
	}
	path, err := sl.sess.File(ctx, *m, dir)
	if err != nil {
		return nil, protocol.Err(protocol.CodeNetworkError)
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	return map[string]any{"path": path, "name": m.File.Name, "mime": m.File.Mime, "size": info.Size()}, nil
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
	events, gap, err := s.journal.Since(p.Seq, limit)
	if err != nil {
		return nil, err
	}
	if events == nil {
		events = []protocol.Event{}
	}
	latest, err := s.journal.Latest()
	if err != nil {
		return nil, err
	}
	return map[string]any{"events": events, "latest": latest, "gap": gap, "more": len(events) == limit}, nil
}
