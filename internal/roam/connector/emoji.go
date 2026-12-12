package connector

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/coordinationresearch/companion-bridges/internal/picture"
	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// Custom emoji. A reaction with one carries its code twice: emojiText is
// ":invented:", the key the program stores and Roam takes back by, and
// code is ":invented::<fileId>:", which names the asset holding its
// picture. The client keeps each code's fileId on the login (emojiBook),
// from Roam's list of the account's custom emoji (ListCustomEmoji) and
// from every reaction's code, so a picture is known after a restart too.

// maxCustomEmoji is the most codes a login keeps from Roam's list, and
// the most it keeps from reactions.
const maxCustomEmoji = 5000

// maxEmojiBytes is the most a custom emoji's picture may hold.
const maxEmojiBytes = 4 << 20

// emojiResponse is a custom emoji's download, held to a picture by its
// first bytes and to maxEmojiBytes: anything else fails, and the program
// keeps none of it.
func emojiResponse(resp *http.Response) (mediaproxy.GetMediaResponse, error) {
	if resp.ContentLength > maxEmojiBytes {
		resp.Body.Close()
		return nil, picture.ErrTooBig
	}
	body, err := picture.Reader(resp.Body, maxEmojiBytes)
	if err != nil {
		resp.Body.Close()
		return nil, err
	}
	return &mediaproxy.GetMediaResponseData{
		Reader: struct {
			io.Reader
			io.Closer
		}{body, resp.Body},
		ContentType: resp.Header.Get("Content-Type"), ContentLength: max(resp.ContentLength, 0),
	}, nil
}

// emojiRetry is how long after one read of Roam's list a code the client
// doesn't know asks for the list again.
const emojiRetry = 10 * time.Minute

// emojiKey is a custom emoji's code as a reaction's emojiText holds it,
// ":invented:", from a code in either shape Roam gives, or "".
func emojiKey(code string) string {
	name := strings.Trim(code, ":")
	if before, _, ok := strings.Cut(name, "::"); ok {
		name = before
	}
	if name == "" || strings.ContainsAny(name, ": \t\n/") || len(name) > 100 {
		return ""
	}
	return ":" + name + ":"
}

// emojiName is a custom emoji key's name with no colons, or "" for a key
// that is not ":name:".
func emojiName(key string) string {
	if emojiKey(key) != key {
		return ""
	}
	return strings.Trim(key, ":")
}

// reactionFileID is the asset a reaction's code names, when its emojiText
// is a custom emoji's key: ":invented::<fileId>:" with ":invented:".
func reactionFileID(code, text string) string {
	if emojiName(text) == "" {
		return ""
	}
	rest, ok := strings.CutPrefix(code, text)
	if !ok || len(rest) < 3 || rest[0] != ':' || rest[len(rest)-1] != ':' {
		return ""
	}
	id := rest[1 : len(rest)-1]
	if !validFileID(id) {
		return ""
	}
	return id
}

// validFileID holds for an asset ID as Roam gives one, a UUID, which goes
// into a link's path.
func validFileID(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for _, r := range id {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

// emojiBook is each custom emoji's asset as the login keeps it. listed is
// Roam's last list, by key; chats is what each Chat's reactions named, by
// Chat and then key. A reaction's own code wins in its Chat, since one key
// may name a different picture in each workspace. The list answers for a
// Chat no reaction has named it in only when the key is one workspace's:
// a key the list or another Chat's reaction gives a second picture has no
// picture there, so a reaction never goes out as the wrong workspace's
// emoji (the Owner chose refusing over guessing, 2026-12-12).
//
// Save serializes the login's metadata from any goroutine, so every read
// and write, MarshalJSON's among them, holds mu.
type emojiBook struct {
	mu     sync.Mutex
	listed map[string]string
	chats  map[string]map[string]learnedEmoji
}

// learnedEmoji is the asset a Chat's reaction named for a key, and the
// time of the newest message whose reaction named it, in Roam's
// microseconds. Roam gives a reaction no time of its own.
type learnedEmoji struct {
	ID string `json:"id"`
	At int64  `json:"at,omitempty"`
}

// UnmarshalJSON also reads an asset ID alone, with no time.
func (e *learnedEmoji) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] == '"' {
		e.At = 0
		return json.Unmarshal(data, &e.ID)
	}
	type plain learnedEmoji
	return json.Unmarshal(data, (*plain)(e))
}

// emojiBookJSON keeps the list under "list". A login saved before shared
// codes were left out kept the list's first pick for each under "listed",
// which is read as no list at all: the list is asked for again at sign-in,
// and until then only a Chat's own reactions answer, so no write goes out
// on an old guess.
type emojiBookJSON struct {
	Listed map[string]string                  `json:"list,omitempty"`
	Chats  map[string]map[string]learnedEmoji `json:"chats,omitempty"`
}

func (b *emojiBook) MarshalJSON() ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return json.Marshal(emojiBookJSON{Listed: b.listed, Chats: b.chats})
}

func (b *emojiBook) UnmarshalJSON(data []byte) error {
	var v emojiBookJSON
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.listed, b.chats = v.Listed, v.Chats
	return nil
}

// setList replaces the listed codes with Roam's list, in its order, up to
// maxCustomEmoji. A code the list gives two pictures, one in each of two
// workspaces, is left out. It reports whether anything changed.
func (b *emojiBook) setList(list []roam.CustomEmoji) bool {
	first, shared := map[string]string{}, map[string]bool{}
	for _, e := range list {
		key := emojiKey(e.Code)
		if key == "" || !validFileID(e.FileID) {
			continue
		}
		if id, ok := first[key]; !ok {
			first[key] = e.FileID
		} else if id != e.FileID {
			shared[key] = true
		}
	}
	next := map[string]string{}
	for _, e := range list {
		if len(next) >= maxCustomEmoji {
			break
		}
		if key := emojiKey(e.Code); first[key] != "" && !shared[key] {
			next[key] = first[key]
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if maps.Equal(next, b.listed) {
		return false
	}
	b.listed = next
	return true
}

// learn keeps the codes the reactions on one of a Chat's messages named;
// at is that message's time. The newest message wins: a code already kept
// for the Chat is replaced only by a message as new as the one it came
// from, so older history read later changes nothing. Past maxCustomEmoji
// across every Chat, the code with the oldest time makes room, unless the
// new one is older still. It reports whether anything changed.
func (b *emojiBook) learn(chat string, at int64, pairs map[string]string) bool {
	if chat == "" || len(pairs) == 0 {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	changed := false
	for key, id := range pairs {
		have, known := b.chats[chat][key]
		if known && (at < have.At || have == (learnedEmoji{id, at})) {
			continue
		}
		if !known && !b.makeRoom(at) {
			continue
		}
		if b.chats == nil {
			b.chats = map[string]map[string]learnedEmoji{}
		}
		in := maps.Clone(b.chats[chat])
		if in == nil {
			in = map[string]learnedEmoji{}
		}
		in[key] = learnedEmoji{id, at}
		b.chats[chat] = in
		changed = true
	}
	return changed
}

// makeRoom reports whether a new code from a message at the given time
// may go in. When the Chats hold maxCustomEmoji it drops the code with
// the oldest time across every Chat, or reports false when the new one is
// older than that. It runs under mu.
func (b *emojiBook) makeRoom(at int64) bool {
	n := 0
	var chat, key string
	oldest, found := int64(0), false
	for c, in := range b.chats {
		n += len(in)
		for k, e := range in {
			if !found || e.At < oldest {
				chat, key, oldest, found = c, k, e.At, true
			}
		}
	}
	if n < maxCustomEmoji {
		return true
	}
	if at < oldest {
		return false
	}
	in := maps.Clone(b.chats[chat])
	delete(in, key)
	if len(in) == 0 {
		delete(b.chats, chat)
	} else {
		b.chats[chat] = in
	}
	return true
}

// file is the asset of a key's picture in a Chat: the Chat's own reaction
// first, Roam's list after, unless another Chat's reaction named a
// different picture for the key.
func (b *emojiBook) file(chat, key string) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if e, ok := b.chats[chat][key]; ok {
		return e.ID, true
	}
	id, ok := b.listed[key]
	if !ok {
		return "", false
	}
	for _, in := range b.chats {
		if e, named := in[key]; named && e.ID != id {
			return "", false
		}
	}
	return id, true
}

// learnEmoji keeps the codes the reactions on one of a Chat's messages
// named, and saves the login when anything changed.
func (c *RoamClient) learnEmoji(ctx context.Context, chat string, at int64, pairs map[string]string) {
	if c.meta.CustomEmoji.learn(chat, at, pairs) {
		c.login.Save(ctx)
	}
}

// loadEmoji reads Roam's list of the account's custom emoji, which
// replaces the one kept.
func (c *RoamClient) loadEmoji(ctx context.Context) {
	c.mu.Lock()
	c.emojiAsked = time.Now()
	c.mu.Unlock()
	list, err := c.api().ListCustomEmoji(ctx)
	if err != nil {
		c.login.Log.Debug().Msg("Roam's list of custom emoji did not load")
		return
	}
	if c.meta.CustomEmoji.setList(list) {
		c.login.Save(ctx)
	}
}

// emojiFile is the asset of a custom emoji's picture in a Chat, by its
// key. A key the client doesn't know asks for Roam's list again, at most
// once in emojiRetry, in the background and only while signed in: this
// read answers without it.
func (c *RoamClient) emojiFile(chat, key string) (string, bool) {
	id, ok := c.meta.CustomEmoji.file(chat, key)
	if ok {
		return id, true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.meta.Token != "" && c.connCtx != nil && c.connCtx.Err() == nil && time.Since(c.emojiAsked) > emojiRetry {
		c.emojiAsked = time.Now()
		go c.loadEmoji(c.connCtx)
	}
	return "", false
}

// emojiCode is the code Roam's app sends with a custom emoji's key in a
// Chat, or "" when its picture is not known.
func (c *RoamClient) emojiCode(chat, key string) string {
	if emojiName(key) == "" {
		return ""
	}
	id, _ := c.meta.CustomEmoji.file(chat, key)
	if id == "" {
		return ""
	}
	return key + ":" + id + ":"
}

// KnowsCustomEmoji reports whether login's client knows the asset of a
// custom emoji's picture in a Chat, by its key, so a reaction with it goes
// out with its code (emojiCode).
func KnowsCustomEmoji(login *bridgev2.UserLogin, chat, key string) bool {
	if login == nil || emojiName(key) == "" {
		return false
	}
	c, ok := clientOf(login)
	if !ok {
		return false
	}
	_, ok = c.emojiFile(chat, key)
	return ok
}

// ReactionPicture is a custom emoji's name and the content URI of its
// picture, by the Chat and the reaction key the program stores, or "" for
// both.
func ReactionPicture(ctx context.Context, login *bridgev2.UserLogin, chat, key string) (name, uri string) {
	name = emojiName(key)
	if login == nil || name == "" {
		return "", ""
	}
	c, ok := clientOf(login)
	if !ok {
		return "", ""
	}
	id, ok := c.emojiFile(chat, key)
	if !ok {
		return "", ""
	}
	got, err := c.Main.br.Matrix.GenerateContentURI(ctx, mediaRef{Kind: mediaAsset, Login: login.ID, ID: id, Name: roam.CustomEmojiFile}.MediaID())
	if err != nil {
		return "", ""
	}
	return name, string(got)
}
