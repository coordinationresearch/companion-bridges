package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// The limits on contacts.check and chats.create. WhatsApp flags an account
// that asks about many numbers, so every number the program sends to the
// Network counts against its account, and a number asked again within
// CheckWindow is answered from what the Network said the first time.
const (
	// MaxCheckPhones is the most numbers one contacts.check may ask about.
	MaxCheckPhones = 20
	// CheckWindow is the window the per-account limit counts over, and how
	// long an answer is reused.
	CheckWindow = time.Hour
	// MaxChecksPerWindow is the most numbers one account may send to the
	// Network within CheckWindow, counting those chats.create checks itself.
	MaxChecksPerWindow = 60
	// MaxGroupMembers is the most members chats.create adds to a new group,
	// besides the account. It equals MaxCheckPhones, so one check covers a group.
	MaxGroupMembers = 20
	// MaxGroupName is the longest group name chats.create takes, in
	// characters. WhatsApp's own limit on a group's name is 100.
	MaxGroupName = 100
)

// Contact is the Network's answer about one phone number.
type Contact struct {
	// Phone is the number asked about, in E.164.
	Phone string `json:"phone"`
	// OnNetwork is true when the number has an account on the Network.
	OnNetwork bool `json:"on_network"`
	// User is that account's user ID on the Network, the ID members and
	// senders carry, and what chats.create takes. Empty when OnNetwork is false.
	User string `json:"user,omitempty"`
}

// ContactChecker is a Session that can ask its Network which phone numbers
// have an account, without opening a Chat or sending anything anyone sees.
// A Session that is not one, or whose ChecksPhones is false, answers
// contacts.check with unsupported.
type ContactChecker interface {
	ChecksPhones() bool
	// CheckPhones asks about phones, each in E.164, and answers one Contact
	// for each. An error means the Network may have been asked.
	CheckPhones(ctx context.Context, phones []string) ([]Contact, error)
}

// ChatCreator is a Session that can start a Chat. A Session that is not
// one, or whose CreatesChats is false, answers chats.create with unsupported.
type ChatCreator interface {
	CreatesChats() bool
	// CreateChat makes or finds a Chat with members, Network user IDs. With
	// name "" and one member it is the one-to-one Chat with that member;
	// otherwise it is a group, named name unless that is "". It returns the Network's ID of
	// the Chat, which the store holds by then, so a write can follow. An
	// error that is not NotSent leaves the outcome unsure.
	CreateChat(ctx context.Context, members []string, name string) (Created, error)
}

// Created is the Chat a CreateChat made or found.
type Created struct {
	// Chat is the Network's ID of the Chat.
	Chat string
	// Opening is the message the connector sent as the account to open the
	// Chat, on a Network that makes a conversation only by sending into it
	// (LinkedIn's "New chat"), or nil when none showed.
	Opening *Opening
	// Unnamed is true when a group was made and the Network then did not
	// take the name asked for.
	Unnamed bool
}

// Opening is the connector's own message that opened a new Chat.
type Opening struct {
	ID, Part string
	// Deleted is true when the program deleted it for everyone, and false
	// when it could not, so the message is still there.
	Deleted bool
}

// IsE164 reports whether s is a phone number in E.164: "+" and 7 to 15
// digits, the first not 0.
func IsE164(s string) bool {
	digits, ok := strings.CutPrefix(s, "+")
	if !ok || len(digits) < 7 || len(digits) > 15 || digits[0] == '0' {
		return false
	}
	for _, r := range digits {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// checkBook keeps, per account, what the program has asked the Network
// about phone numbers. When numbers went out, and how many, is in writes.db,
// so the hourly limit holds across a restart or a crash. The answers and the
// user IDs are held in memory only and start empty with the program, so no
// number or ID is written to a file.
type checkBook struct {
	mu       sync.Mutex
	accounts map[string]*accountChecks
	// writes keeps the times numbers went out.
	writes *store.Writes
	// now is time.Now, or a test's clock.
	now func() time.Time
}

type accountChecks struct {
	// answers is the Network's answer about each number, and when it came.
	answers map[string]checkAnswer
	// users holds every user ID a check answered as on the Network. These,
	// the members of stored Chats, and numbers a check answers may be
	// members in chats.create.
	users map[string]bool
}

type checkAnswer struct {
	contact Contact
	at      time.Time
}

func (b *checkBook) clock() time.Time {
	if b.now != nil {
		return b.now()
	}
	return time.Now()
}

func (b *checkBook) account(id string) *accountChecks {
	if b.accounts == nil {
		b.accounts = map[string]*accountChecks{}
	}
	a := b.accounts[id]
	if a == nil {
		a = &accountChecks{answers: map[string]checkAnswer{}, users: map[string]bool{}}
		b.accounts[id] = a
	}
	return a
}

// reserve splits phones into those answered within CheckWindow and those to
// send, and counts the ones to send against the account in writes.db before
// any goes out. It refuses the whole call as rate_limited, counting nothing,
// when they would take the account past MaxChecksPerWindow.
func (b *checkBook) reserve(network, account string, phones []string) (known map[string]Contact, send []string, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock()
	a := b.account(accountID(network, account))
	known = map[string]Contact{}
	for _, p := range phones {
		if ans, ok := a.answers[p]; ok && now.Sub(ans.at) < CheckWindow {
			known[p] = ans.contact
		} else {
			send = append(send, p)
		}
	}
	if len(send) == 0 {
		return known, nil, nil
	}
	ok, err := b.writes.ReserveChecks(network, account, len(send), now, CheckWindow, MaxChecksPerWindow)
	if err != nil {
		return nil, nil, err
	}
	if !ok {
		return nil, nil, protocol.Err(protocol.CodeRateLimited)
	}
	return known, send, nil
}

// record keeps the Network's answers.
func (b *checkBook) record(id string, contacts []Contact) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock()
	a := b.account(id)
	for _, c := range contacts {
		a.answers[c.Phone] = checkAnswer{contact: c, at: now}
		if c.OnNetwork && c.User != "" {
			a.users[c.User] = true
		}
	}
}

func (b *checkBook) checked(id, user string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.account(id).users[user]
}

// check answers phones, all valid E.164 and none repeated, for the account
// of sl: from the book where it can, and from the Network for the rest.
func (s *Service) check(ctx context.Context, sl *slot, cc ContactChecker, phones []string) ([]Contact, error) {
	account := sl.accountName()
	id := accountID(sl.network, account)
	known, send, err := s.checks.reserve(sl.network, account, phones)
	if err != nil {
		return nil, err
	}
	if len(send) > 0 {
		got, err := cc.CheckPhones(ctx, send)
		if err != nil {
			s.logf("a number check failed")
			return nil, protocol.Err(protocol.CodeNetworkError)
		}
		// Only what was asked is kept, and a number the Network left out is
		// not on it.
		byPhone := map[string]Contact{}
		for _, c := range got {
			byPhone[c.Phone] = c
		}
		var fresh []Contact
		for _, p := range send {
			c, ok := byPhone[p]
			if !ok || !c.OnNetwork || c.User == "" {
				c = Contact{Phone: p}
			}
			fresh = append(fresh, c)
			known[p] = c
		}
		s.checks.record(id, fresh)
	}
	out := make([]Contact, 0, len(phones))
	for _, p := range phones {
		out = append(out, known[p])
	}
	return out, nil
}

// signedInSlot is the slot of a signed-in account that can reach its
// Network, by account ID.
func (s *Service) signedInSlot(account string) (*slot, error) {
	sl, err := s.slotForAccountID(account)
	if err != nil {
		return nil, err
	}
	if s.signedOut(sl) || sl.accountName() == "" {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	return sl, nil
}

func uniqueStrings(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, v := range in {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}

// contactsCheck answers which of up to MaxCheckPhones numbers are on the
// account's Network. It opens no Chat and sends nothing anyone sees.
func (s *Service) contactsCheck(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Account string
		Phones  []string
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	// A malformed or over-long request is refused before anything goes out.
	if len(p.Phones) == 0 || len(p.Phones) > MaxCheckPhones {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	for _, phone := range p.Phones {
		if !IsE164(phone) {
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
	}
	sl, err := s.signedInSlot(p.Account)
	if err != nil {
		return nil, err
	}
	// Only a Network whose writes reach any Chat checks numbers: existing_chats
	// promises none, whatever its Session can do.
	cc, ok := sl.sess.(ContactChecker)
	if !ok || !cc.ChecksPhones() || WritesOf(s.networks[sl.network]) != WritesAnyChat {
		return nil, protocol.Err(protocol.CodeUnsupported)
	}
	contacts, err := s.check(ctx, sl, cc, uniqueStrings(p.Phones))
	if err != nil {
		return nil, err
	}
	return map[string]any{"contacts": contacts}, nil
}

// validGroupName reports whether name may name a new group: not blank, at
// most MaxGroupName characters, and no control characters.
func validGroupName(name string) bool {
	if strings.TrimSpace(name) == "" || !utf8.ValidString(name) || utf8.RuneCountInString(name) > MaxGroupName {
		return false
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// validUserID reports whether id can be a Network user ID: not empty, at
// most 64 bytes, and no space or control character.
func validUserID(id string) bool {
	if id == "" || len(id) > 64 || strings.HasPrefix(id, "+") {
		return false
	}
	for _, r := range id {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// createRequest names what a chats.create asked for, its members in any
// order and its name, as a digest, so writes.db keeps no number, user ID or
// group name for it.
func createRequest(members []string, name *string) string {
	sorted := append([]string(nil), members...)
	sort.Strings(sorted)
	b, _ := json.Marshal(struct {
		Members []string `json:"members"`
		Name    *string  `json:"name"`
	}{sorted, name})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// chatsCreate makes or finds the one-to-one Chat with one member, or makes a
// new group with a name, under a write key. On a Network whose writes reach
// any Chat (WhatsApp), each member is a user ID a contacts.check answered or
// a member of a stored Chat holds, or a number in E.164 that a check answers
// now. On any other, each is a user ID the Session's ValidMember takes: the
// one-to-one Chat needs a Network whose writes reach the Chats chats.create
// gave (LinkedIn, X), and a group one that says what its groups need
// (GroupsOf). The answer names the connector's opening message when one
// showed.
func (s *Service) chatsCreate(ctx context.Context, params json.RawMessage) (any, error) {
	var p struct {
		Account, Key string
		Members      []string
		Name         *string
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	members := uniqueStrings(p.Members)
	name := ""
	if p.Name != nil {
		name = *p.Name
		if !validGroupName(name) {
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
	}
	// One member and no name is the one-to-one Chat; anything else is a group.
	group := p.Name != nil || len(members) != 1
	if len(members) == 0 || len(members) > MaxGroupMembers {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	var phones []string
	for _, m := range members {
		switch {
		case IsE164(m):
			phones = append(phones, m)
		case validUserID(m):
		default:
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
	}
	sl, err := s.slotForAccountID(p.Account)
	if err != nil {
		return nil, err
	}
	if s.signedOut(sl) {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	if p.Key == "" {
		return nil, protocol.Err(protocol.CodeKeyRequired)
	}
	account := sl.accountName()
	if account == "" {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	creator, ok := sl.sess.(ChatCreator)
	if !ok || !creator.CreatesChats() {
		return nil, protocol.Err(protocol.CodeUnsupported)
	}
	writes, rule := WritesOf(s.networks[sl.network]), GroupsOf(s.networks[sl.network])
	if group {
		if rule == nil {
			return nil, protocol.Err(protocol.CodeUnsupported)
		}
		if len(members) < rule.Least || len(members) > rule.Most ||
			(p.Name == nil && rule.Name == GroupNameRequired) || (p.Name != nil && rule.Name == GroupNameNone) {
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
	}
	var checker ContactChecker
	switch {
	case writes == WritesAnyChat:
		c, ok := sl.sess.(ContactChecker)
		if !ok || !c.ChecksPhones() {
			return nil, protocol.Err(protocol.CodeUnsupported)
		}
		checker = c
	case group || reachesCreatedChats(writes):
		// People by their user IDs: such a Network checks no numbers.
		mc, ok := sl.sess.(MemberChecker)
		if !ok {
			return nil, protocol.Err(protocol.CodeUnsupported)
		}
		if len(phones) > 0 {
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
		for _, m := range members {
			if !mc.ValidMember(m) {
				return nil, protocol.Err(protocol.CodeBadRequest)
			}
		}
	default:
		return nil, protocol.Err(protocol.CodeUnsupported)
	}
	// A key seen before answers what it did, and checks and makes nothing,
	// unless it asked for other members or another name.
	request := createRequest(members, p.Name)
	reused := func(w *store.Write) bool {
		return w.Method != "chats.create" || w.Chat != "" || w.Request != request
	}
	if w, err := s.writes.Get(sl.network, account, p.Key); err != nil {
		return nil, err
	} else if w != nil {
		if reused(w) {
			return nil, protocol.Err(protocol.CodeKeyReused)
		}
		return writeStatus(w), nil
	}
	// A user ID is one a check answered, or a member of a Chat the store
	// holds, such as a group's member known only by a hidden ID with no
	// number. Any other is refused before any number goes out. The store
	// outlives the run, so a member stays known across a restart.
	id := accountID(sl.network, account)
	for _, m := range members {
		if checker == nil || IsE164(m) || s.checks.checked(id, m) {
			continue
		}
		known, err := sl.st.IsMember(m)
		if err != nil {
			return nil, err
		}
		if !known {
			return nil, protocol.Err(protocol.CodeBadRequest)
		}
	}
	answers := map[string]Contact{}
	if len(phones) > 0 && checker != nil {
		got, err := s.check(ctx, sl, checker, phones)
		if err != nil {
			return nil, err
		}
		for _, c := range got {
			answers[c.Phone] = c
		}
	}
	var users []string
	for _, m := range members {
		if c, ok := answers[m]; ok {
			if !c.OnNetwork {
				return nil, protocol.Err(protocol.CodeBadRequest)
			}
			m = c.User
		}
		users = append(users, m)
	}
	users = uniqueStrings(users)
	if !group && len(users) != 1 {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	// Asked again last, as writeGated does: a number check may have taken a
	// while.
	if s.signedOut(sl) {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	w, started, err := s.writes.BeginRequest(sl.network, account, p.Key, "chats.create", "", request)
	if err != nil {
		return nil, err
	}
	if !started {
		if reused(w) {
			return nil, protocol.Err(protocol.CodeKeyReused)
		}
		return writeStatus(w), nil
	}
	// The making must not die with the request: once the Network has the
	// group, its outcome has to be stored.
	made, runErr := creator.CreateChat(context.WithoutCancel(ctx), users, name)
	switch {
	case runErr == nil:
		result := map[string]any{"chat": chatID(sl.network, account, made.Chat)}
		if made.Unnamed {
			result["unnamed"] = true
			s.logf(sl.network + " made a group and didn't take its name")
		}
		if o := made.Opening; o != nil {
			opening := map[string]any{"message": o.ID, "deleted": o.Deleted}
			if o.Part != "" {
				opening["part"] = o.Part
			}
			result["opening"] = opening
			// An opening the Network removed is stored as removed, as
			// messages.delete stores its own: bridgev2 dropped its record
			// with the removal, so the Network's echo finds nothing to
			// remove, and the Chat kept showing "New chat" here though
			// LinkedIn showed it deleted (the Owner's TJ invites,
			// 2026-12-13).
			if o.Deleted {
				parts, err := sl.st.MarkGoneByID(made.Chat, o.ID)
				if err != nil {
					s.logf("a removed opening was not stored")
				}
				for _, part := range parts {
					sl.MessageGone(made.Chat, o.ID, part)
				}
			}
		}
		if err := s.writes.Finish(sl.network, account, p.Key, store.WriteDone, result); err != nil {
			return nil, err
		}
	case IsNotSent(runErr):
		// A refusal is kept with the outcome, so the same key asked again
		// says why too. The log line holds only the reason and status, since
		// a code LinkedIn gives could hold an ID.
		var result any
		if r := RefusalOf(runErr); r != nil {
			result = map[string]any{"refusal": r}
			s.logf(fmt.Sprintf("%s refused a create: %s %d", sl.network, r.Reason, r.Status))
		}
		if err := s.writes.Finish(sl.network, account, p.Key, store.WriteNotDone, result); err != nil {
			return nil, err
		}
	default:
		// Outcome unknown: the key stays started, which reads as unsure.
	}
	s.forgetIfSignedOut(sl, account)
	w, err = s.writes.Get(sl.network, account, p.Key)
	if err != nil {
		return nil, err
	}
	return writeStatus(w), nil
}
