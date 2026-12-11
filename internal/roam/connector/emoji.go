package connector

import (
	"context"
	"io"
	"net/http"
	"strings"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/coordinationresearch/companion-bridges/internal/picture"
	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// Custom emoji. A reaction with one carries its code twice: emojiText is
// ":invented:", the key the program stores and Roam takes back by, and
// code is ":invented::<fileId>:", which names the asset holding its
// picture. The client keeps each code's fileId on the login, from Roam's
// list of the account's custom emoji (ListCustomEmoji) and from every
// reaction's code, so a picture is known after a restart too.

// maxCustomEmoji is the most codes a login keeps.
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

// learnEmoji keeps each key's fileId. From Roam's list (fresh) a key takes
// the list's fileId; from a reaction's code only a key not yet known is
// kept, so an old reaction never puts back a picture the list replaced.
// The login is saved when anything changed.
func (c *RoamClient) learnEmoji(ctx context.Context, pairs map[string]string, fresh bool) {
	if len(pairs) == 0 {
		return
	}
	c.mu.Lock()
	old := c.meta.CustomEmoji
	var next map[string]string
	for key, id := range pairs {
		have, known := old[key]
		if have == id || (known && !fresh) {
			continue
		}
		if next == nil {
			// The saved map is replaced, never changed in place: a Save
			// elsewhere may be reading it.
			next = make(map[string]string, len(old)+len(pairs))
			for k, v := range old {
				next[k] = v
			}
		}
		if _, ok := next[key]; !ok && len(next) >= maxCustomEmoji {
			continue
		}
		next[key] = id
	}
	if next != nil {
		c.meta.CustomEmoji = next
	}
	c.mu.Unlock()
	if next != nil {
		c.login.Save(ctx)
	}
}

// loadEmoji reads Roam's list of the account's custom emoji. With one code
// in two workspaces, the first the list names is kept.
func (c *RoamClient) loadEmoji(ctx context.Context) {
	c.mu.Lock()
	c.emojiAsked = time.Now()
	c.mu.Unlock()
	list, err := c.api().ListCustomEmoji(ctx)
	if err != nil {
		c.login.Log.Debug().Msg("Roam's list of custom emoji did not load")
		return
	}
	pairs := map[string]string{}
	for _, e := range list {
		key := emojiKey(e.Code)
		if key == "" || !validFileID(e.FileID) {
			continue
		}
		if _, ok := pairs[key]; !ok {
			pairs[key] = e.FileID
		}
	}
	c.learnEmoji(ctx, pairs, true)
}

// emojiFile is the asset of a custom emoji's picture, by its key. A key
// the client doesn't know asks for Roam's list again, at most once in
// emojiRetry, in the background: this read answers without it.
func (c *RoamClient) emojiFile(key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	id, ok := c.meta.CustomEmoji[key]
	if !ok && c.connCtx != nil && c.connCtx.Err() == nil && time.Since(c.emojiAsked) > emojiRetry {
		c.emojiAsked = time.Now()
		go c.loadEmoji(c.connCtx)
	}
	return id, ok
}

// emojiCode is the code Roam's app sends with a custom emoji's key, or ""
// when its picture is not known.
func (c *RoamClient) emojiCode(key string) string {
	if emojiName(key) == "" {
		return ""
	}
	c.mu.Lock()
	id := c.meta.CustomEmoji[key]
	c.mu.Unlock()
	if id == "" {
		return ""
	}
	return key + ":" + id + ":"
}

// ReactionPicture is a custom emoji's name and the content URI of its
// picture, by the reaction key the program stores, or "" for both.
func ReactionPicture(ctx context.Context, login *bridgev2.UserLogin, key string) (name, uri string) {
	name = emojiName(key)
	if login == nil || name == "" {
		return "", ""
	}
	c, ok := clientOf(login)
	if !ok {
		return "", ""
	}
	id, ok := c.emojiFile(key)
	if !ok {
		return "", ""
	}
	got, err := c.Main.br.Matrix.GenerateContentURI(ctx, mediaRef{Kind: mediaAsset, Login: login.ID, ID: id, Name: roam.CustomEmojiFile}.MediaID())
	if err != nil {
		return "", ""
	}
	return name, string(got)
}
