package bridge

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

const (
	xNewGroup     = "g5550000900"
	xNewGroupChat = "x##" + xAccount + "##" + xNewGroup
	xKeyVersion   = "1700000000000"
	// xOldKey is an older key version of everyone's, whose key is no key.
	xOldKey = "900000000000"
)

// xGroupSite is a fake of X's four group calls. Each request it hears is kept
// by its operation's name.
type xGroupSite struct {
	t    *testing.T
	priv map[string]*ecdsa.PrivateKey

	mu     sync.Mutex
	heard  []string
	bodies map[string][]byte
	header map[string]http.Header

	// noKey has no public key. Missing permissions are left out of the keys'
	// answer, so the program asks for them by the second call.
	noKey       string
	permissions map[string]any
	users       map[string]any
	// answers replaces an operation's answer.
	answers map[string]http.HandlerFunc
}

func newXGroupSite(t *testing.T) *xGroupSite {
	t.Helper()
	s := &xGroupSite{t: t, priv: map[string]*ecdsa.PrivateKey{}, bodies: map[string][]byte{}, header: map[string]http.Header{},
		permissions: map[string]any{}, users: map[string]any{}, answers: map[string]http.HandlerFunc{}}
	for _, id := range []string{xAccount, xNew, xOther, xThird} {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		s.priv[id] = key
		s.permissions[id] = map[string]any{"can_be_added_to_group": true}
	}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	api, transport, live := xAPI, xTransport, xLive
	// Each site starts with no cookies kept, so a session one test ends stays
	// ended for that test alone.
	xAPI, xTransport, xLive = srv.URL, func() http.RoundTripper { return http.DefaultTransport }, &sync.Map{}
	t.Cleanup(func() { xAPI, xTransport, xLive = api, transport, live })
	return s
}

func (s *xGroupSite) scalar(id string) string {
	raw, err := s.priv[id].Bytes()
	if err != nil {
		s.t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(raw)
}

func (s *xGroupSite) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	op := parts[len(parts)-1]
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	s.heard = append(s.heard, op)
	s.bodies[op], s.header[op] = body, r.Header
	answer := s.answers[op]
	s.mu.Unlock()
	if answer != nil {
		answer(w, r)
		return
	}
	switch op {
	case xPublicKeys.name:
		var users []any
		for _, id := range []string{xOther, xNew, xAccount, xThird} {
			if !strings.Contains(r.URL.RawQuery, id) {
				continue
			}
			keys := []any{}
			if id != s.noKey {
				spki, err := crypto.EncodePublicKeySPKI(&s.priv[id].PublicKey)
				if err != nil {
					s.t.Error(err)
				}
				keys = []any{xTokenKey(spki, xKeyVersion), xTokenKey("not a key", xOldKey)}
			}
			result := map[string]any{"get_public_keys": map[string]any{"public_keys_with_token_map": keys}}
			if p := s.permissions[id]; p != nil {
				result["chat_permissions"] = p
			}
			users = append(users, map[string]any{"rest_id": id, "result": result})
		}
		xJSON(w, map[string]any{"user_results_by_rest_ids": users})
	case xChatUsers.name:
		var results []any
		for id, p := range s.users {
			results = append(results, map[string]any{"id": id, "member_results": map[string]any{"rest_id": id, "result": map[string]any{"chat_permissions": p}}})
		}
		xJSON(w, map[string]any{"get_member_results": map[string]any{"results": results}})
	case xInitGroup.name:
		xJSON(w, map[string]any{"xchat_initialize_group": xMadeGroup(xNewGroup)})
	case xCreateGroup.name:
		xJSON(w, map[string]any{"xchat_create_group": xMadeGroup(xNewGroup)})
	default:
		s.t.Errorf("X heard %s", r.URL.Path)
		http.NotFound(w, r)
	}
}

func xTokenKey(key, version string) any {
	return map[string]any{"public_key_with_metadata": map[string]any{"public_key": map[string]any{"public_key": key}, "version": version}}
}

func xMadeGroup(id string) any {
	return map[string]any{"__typename": "Fixture", "conversation_id": map[string]any{"rest_id": id}}
}

func xJSON(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

// xError answers a group mutation with one of X's error codes.
func xError(result, code string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		xJSON(w, map[string]any{result: map[string]any{"__typename": "Fixture", "error_code": code}})
	}
}

func xStatus(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }
}

func (s *xGroupSite) calls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.heard)
}

func (s *xGroupSite) count(op string) int {
	n := 0
	for _, h := range s.calls() {
		if h == op {
			n++
		}
	}
	return n
}

// xGroupSignedIn is a signed-in X account whose login holds cookies and an X
// Chat key pair, against a fake of X's group calls.
func xGroupSignedIn(t *testing.T) (*xHarness, *xGroupSite) {
	t.Helper()
	site := newXGroupSite(t)
	h := startFake(t, "x", func(conn *xConn) Adapter {
		conn.metaTypes = database.MetaTypes{
			Portal:    func() any { return &twitter.PortalMetadata{} },
			UserLogin: func() any { return &twitter.UserLoginMetadata{} },
		}
		return xAdapter{conn: conn}
	})
	t.Cleanup(h.svc.Close)
	h.signIn()
	h.conn.mu.Lock()
	h.conn.login.Metadata = &twitter.UserLoginMetadata{Cookies: xReadCookies, SecretKey: site.scalar(xAccount), SigningKey: site.scalar(xAccount), SigningKeyVersion: xKeyVersion}
	h.conn.mu.Unlock()
	return h, site
}

func xCreateParams(key, name string, members ...string) map[string]any {
	params := map[string]any{"account": xAccountID, "key": key, "members": members}
	if name != "" {
		params["name"] = name
	}
	return params
}

// xGroupPortal is the portal stored for the new group, nil when none is.
func xGroupPortal(t *testing.T, h *xHarness) *database.Portal {
	t.Helper()
	all, err := h.session().br.DB.Portal.GetAll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range all {
		if p.ID == networkid.PortalID(xNewGroup) {
			return p
		}
	}
	return nil
}

// X's group create reads the keys, asks for an ID, then sends one signed
// create: the group's key wrapped for each member and the account, the name
// under that key, and both events signed over the fields X's client signs.
func TestXGroupCreate(t *testing.T) {
	h, site := xGroupSignedIn(t)
	res := h.ok("chats.create", xCreateParams("group", "Test Group", xOther, xNew))
	if res["status"] != core.StatusDone || res["result"].(map[string]any)["chat"] != xNewGroupChat {
		t.Fatalf("create: %v", res)
	}
	if got, want := site.calls(), []string{xPublicKeys.name, xInitGroup.name, xCreateGroup.name}; !reflect.DeepEqual(got, want) {
		t.Fatalf("X heard %v, want %v", got, want)
	}
	head := site.header[xCreateGroup.name]
	if head.Get("X-Csrf-Token") != "fixture-csrf" || !strings.Contains(head.Get("Cookie"), "auth_token=fixture-auth") || head.Get("Content-Type") != "application/json" {
		t.Errorf("the create's headers: %v", head)
	}

	var sent struct {
		Variables xCreateVars `json:"variables"`
	}
	if err := json.Unmarshal(site.bodies[xCreateGroup.name], &sent); err != nil {
		t.Fatal(err)
	}
	v := sent.Variables
	members := []string{xOther, xNew, xAccount}
	slices.Sort(v.MemberUserIDs[:2])
	sorted := slices.Clone(members)
	slices.Sort(sorted[:2])
	if !reflect.DeepEqual(v.MemberUserIDs, sorted) || !reflect.DeepEqual(v.AdminUserIDs, []string{xAccount}) || v.ConversationID != xNewGroup || v.GroupType != "Normal" {
		t.Fatalf("the create's variables: %+v", v)
	}
	if len(v.ParticipantKeys) != 3 || len(v.Actions) != 2 || v.GroupTitle == nil {
		t.Fatalf("the create sent %d keys, %d events, name %v", len(v.ParticipantKeys), len(v.Actions), v.GroupTitle)
	}

	// Everyone unwraps the same key, with their newest key pair, and it opens
	// the name.
	var key []byte
	for _, p := range v.ParticipantKeys {
		got, err := crypto.UnwrapConversationKey(p.EncryptedConversationKey, site.scalar(p.UserID))
		if err != nil || p.PublicKeyVersion != xKeyVersion {
			t.Fatalf("%s's key: %v, version %s", p.UserID, err, p.PublicKeyVersion)
		}
		if key != nil && !reflect.DeepEqual(got, key) {
			t.Fatalf("%s got another key", p.UserID)
		}
		key = got
	}
	sealed, err := base64.StdEncoding.DecodeString(*v.GroupTitle)
	if err != nil {
		t.Fatal(err)
	}
	if name, err := crypto.SecretboxDecrypt(sealed, key); err != nil || string(name) != "Test Group" {
		t.Fatalf("the name opens to %q, %v", name, err)
	}

	// Both signatures cover exactly what X's client signs.
	var order struct {
		Variables struct {
			Members []string `json:"member_user_ids"`
		} `json:"variables"`
	}
	if err := json.Unmarshal(site.bodies[xCreateGroup.name], &order); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{
		"ConversationKeyChangeEvent," + v.Actions[0].MessageID + "," + xAccount + "," + xNewGroup + "," + v.KeyVersion + "," + base64.RawStdEncoding.EncodeToString(key),
		"GroupChangeEvent.GroupCreate," + v.Actions[1].MessageID + "," + xAccount + "," + v.KeyVersion + "," + strings.Join(order.Variables.Members, ",") + ",false," + *v.GroupTitle + ",null",
	} {
		sig := v.Actions[i].MessageEventSignature
		if err := crypto.Verify(&site.priv[xAccount].PublicKey, []byte(want), sig.Signature); err != nil {
			t.Errorf("event %d isn't signed over %s: %v", i, want, err)
		}
		if sig.PublicKeyVersion != xKeyVersion || sig.SignatureVersion != crypto.SignatureVersion7 {
			t.Errorf("event %d's signature: %+v", i, sig)
		}
	}
	raw, err := base64.StdEncoding.DecodeString(v.Actions[1].EncodedMessageEventDetail)
	if err != nil {
		t.Fatal(err)
	}
	var detail xGroupEventDetail
	if err := payload.Decode(raw, &detail); err != nil {
		t.Fatal(err)
	}
	made := detail.GroupChangeEvent.GroupChange.GroupCreate
	if !reflect.DeepEqual(made.MemberIDs, order.Variables.Members) || !reflect.DeepEqual(made.AdminIDs, []string{xAccount}) || *made.Title != *v.GroupTitle ||
		*made.ConversationKeyVersion != v.KeyVersion || *made.IsLegacyGroupUpgrade || made.TTLMsec != nil || *made.GroupType != xNormalGroup {
		t.Fatalf("the group's event: %+v", made)
	}

	// The key is stored, and the Chat is a group of three a create gave.
	portal := xGroupPortal(t, h)
	if portal == nil {
		t.Fatal("no portal for the group")
	}
	if kept := portal.Metadata.(*twitter.PortalMetadata).ConversationKeys[v.KeyVersion]; kept == nil || !reflect.DeepEqual(kept.Key, key) {
		t.Fatal("the group's key was not kept")
	}
	row := h.chatRow(xNewGroupChat)
	if row["created_chat"] != true || row["writable"] != true || row["name"] != "Test Group" {
		t.Fatalf("the group's row: %v", row)
	}

	// The same key makes nothing more, a send reaches the group.
	again := h.ok("chats.create", xCreateParams("group", "Test Group", xNew, xOther))
	if again["result"].(map[string]any)["chat"] != xNewGroupChat || site.count(xCreateGroup.name) != 1 {
		t.Fatalf("the retried key: %v, X heard %v", again, site.calls())
	}
	if res := h.ok("send", map[string]any{"chat": xNewGroupChat, "key": "group-send", "text": "fixture"}); res["status"] != core.StatusDone {
		t.Fatalf("send to the new group: %v", res)
	}
}

// A group needs no name on X: the title is null in the request and in what
// is signed.
func TestXGroupCreateUnnamed(t *testing.T) {
	h, site := xGroupSignedIn(t)
	if res := h.ok("chats.create", xCreateParams("unnamed", "", xOther, xNew)); res["status"] != core.StatusDone {
		t.Fatalf("create: %v", res)
	}
	var sent struct {
		Variables map[string]json.RawMessage `json:"variables"`
	}
	if err := json.Unmarshal(site.bodies[xCreateGroup.name], &sent); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"group_title", "avatar_url", "ttl_msec"} {
		if got, ok := sent.Variables[field]; !ok || string(got) != "null" {
			t.Errorf("%s is %s, sent %v", field, got, ok)
		}
	}
	var v xCreateVars
	raw, _ := json.Marshal(sent.Variables)
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	want := "GroupChangeEvent.GroupCreate," + v.Actions[1].MessageID + "," + xAccount + "," + v.KeyVersion + "," + strings.Join(v.MemberUserIDs, ",") + ",false,null,null"
	if err := crypto.Verify(&site.priv[xAccount].PublicKey, []byte(want), v.Actions[1].MessageEventSignature.Signature); err != nil {
		t.Errorf("the unnamed group's signature: %v", err)
	}
}

// Every failure before the create is sure and sends no create, with X's
// reason when it gave one.
func TestXGroupCreateStopsBeforeTheCreate(t *testing.T) {
	no := map[string]any{"can_be_added_to_group": false}
	for name, c := range map[string]struct {
		set    func(h *xHarness, s *xGroupSite)
		reason string
	}{
		"a member with no key":     {func(_ *xHarness, s *xGroupSite) { s.noKey = xNew }, core.RefusalRefused},
		"the account with no key":  {func(_ *xHarness, s *xGroupSite) { s.noKey = xAccount }, ""},
		"a member X won't add":     {func(_ *xHarness, s *xGroupSite) { s.permissions[xNew] = no }, core.RefusalRefused},
		"one only asking tells of": {func(_ *xHarness, s *xGroupSite) { s.permissions[xNew], s.users[xNew] = nil, no }, core.RefusalRefused},
		"no keys at all":           {func(_ *xHarness, s *xGroupSite) { s.answers[xPublicKeys.name] = xStatus(500) }, ""},
		"a rate limit":             {func(_ *xHarness, s *xGroupSite) { s.answers[xPublicKeys.name] = xStatus(429) }, core.RefusalRateLimited},
		"a dead session":           {func(_ *xHarness, s *xGroupSite) { s.answers[xInitGroup.name] = xStatus(401) }, core.RefusalSignedOut},
		"no ID": {func(_ *xHarness, s *xGroupSite) {
			s.answers[xInitGroup.name] = xError("xchat_initialize_group", "Fixture")
		}, core.RefusalRefused},
		"an ID of no group": {func(_ *xHarness, s *xGroupSite) {
			s.answers[xInitGroup.name] = func(w http.ResponseWriter, _ *http.Request) {
				xJSON(w, map[string]any{"xchat_initialize_group": xMadeGroup(xNew)})
			}
		}, ""},
		"no cookies": {func(h *xHarness, _ *xGroupSite) { h.conn.login.Metadata.(*twitter.UserLoginMetadata).Cookies = "" }, core.RefusalSignedOut},
		"no signing key": {func(h *xHarness, _ *xGroupSite) {
			h.conn.login.Metadata.(*twitter.UserLoginMetadata).SigningKey = ""
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			h, site := xGroupSignedIn(t)
			c.set(h, site)
			res := h.ok("chats.create", xCreateParams("stop", "Test Group", xOther, xNew))
			xWantRefusal(t, res, c.reason)
			if site.count(xCreateGroup.name) != 0 {
				t.Errorf("X heard %v", site.calls())
			}
			if xGroupPortal(t, h) != nil {
				t.Error("a portal stayed")
			}
		})
	}
}

// xWantRefusal asserts a not_done answer with the reason, or with none.
func xWantRefusal(t *testing.T, res map[string]any, reason string) {
	t.Helper()
	if res["status"] != core.StatusNotDone {
		t.Fatalf("answered %v", res)
	}
	var got any
	if result, ok := res["result"].(map[string]any); ok {
		got = result["refusal"].(map[string]any)["reason"]
	}
	if reason == "" && got != nil || reason != "" && got != reason {
		t.Errorf("reason %v, want %q", got, reason)
	}
}

// X says nothing about whether some people may be added. The program asks
// once more, and leaves a person X still says nothing about to the create.
func TestXGroupCreateAsksWhoMayBeAdded(t *testing.T) {
	h, site := xGroupSignedIn(t)
	site.permissions[xNew] = nil
	if res := h.ok("chats.create", xCreateParams("asks", "", xOther, xNew)); res["status"] != core.StatusDone {
		t.Fatalf("create: %v", res)
	}
	if got, want := site.calls(), []string{xPublicKeys.name, xChatUsers.name, xInitGroup.name, xCreateGroup.name}; !reflect.DeepEqual(got, want) {
		t.Fatalf("X heard %v, want %v", got, want)
	}
}

// Once the create went out, only X's own clear refusal is not_done. Any other
// failure may have made the group, so it is unsure. Every answer keeps the
// group's key, and none is ever sent again.
func TestXGroupCreateAnswers(t *testing.T) {
	drop := func(w http.ResponseWriter, _ *http.Request) {
		if c, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = c.Close()
		}
	}
	const result = "xchat_create_group"
	for name, c := range map[string]struct {
		answer http.HandlerFunc
		sure   bool
		reason string
	}{
		"401":                  {xStatus(401), true, core.RefusalSignedOut},
		"403":                  {xStatus(403), true, core.RefusalBlocked},
		"429":                  {xStatus(429), true, core.RefusalRateLimited},
		"400":                  {xStatus(400), true, core.RefusalRefused},
		"a bad signature":      {xError(result, "InvalidActionSignature"), true, core.RefusalRefused},
		"too many members":     {xError(result, "TooManyGroupMembers"), true, core.RefusalRefused},
		"500":                  {xStatus(500), false, ""},
		"302":                  {xStatus(302), false, ""},
		"a dropped line":       {drop, false, ""},
		"GroupCreateError":     {xError(result, "GroupCreateError"), false, ""},
		"CannotAddAllMembers":  {xError(result, "CannotAddAllMembers"), false, ""},
		"a code not known":     {xError(result, "Fixture"), false, ""},
		"an answer of nothing": {func(w http.ResponseWriter, _ *http.Request) { xJSON(w, map[string]any{}) }, false, ""},
		"an answer of no JSON": {func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("fixture")) }, false, ""},
		"another group's ID": {func(w http.ResponseWriter, _ *http.Request) {
			xJSON(w, map[string]any{result: xMadeGroup("g5550000901")})
		}, false, ""},
		"no group and a dead session": {xEndsSession(xError(result, "Fixture")), false, ""},
		"a group with no ID yet":      {func(w http.ResponseWriter, _ *http.Request) { xJSON(w, map[string]any{result: map[string]any{}}) }, false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			h, site := xGroupSignedIn(t)
			site.answers[xCreateGroup.name] = c.answer
			params := xCreateParams("answer", "Test Group", xOther, xNew)
			res := h.ok("chats.create", params)
			if c.sure {
				xWantRefusal(t, res, c.reason)
			} else if res["status"] != core.StatusUnsure {
				t.Fatalf("answered %v", res)
			}
			if p := xGroupPortal(t, h); p == nil || p.MXID != "" || len(p.Metadata.(*twitter.PortalMetadata).ConversationKeys) != 1 {
				t.Errorf("the group's portal: %+v", p)
			}
			if again := h.ok("chats.create", params); again["status"] != res["status"] || site.count(xCreateGroup.name) != 1 {
				t.Errorf("the retried key answered %v, X heard %v", again, site.calls())
			}
		})
	}
}

// xEndsSession is an answer that also deletes the account's auth_token.
func xEndsSession(answer http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: "auth_token", Value: "", MaxAge: -1})
		answer(w, r)
	}
}

// X can make the group and end the session on one answer. The group is made.
func TestXGroupCreateAsTheSessionEnds(t *testing.T) {
	h, site := xGroupSignedIn(t)
	site.answers[xCreateGroup.name] = xEndsSession(func(w http.ResponseWriter, _ *http.Request) {
		xJSON(w, map[string]any{"xchat_create_group": xMadeGroup(xNewGroup)})
	})
	res := h.ok("chats.create", xCreateParams("ends", "Test Group", xOther, xNew))
	if res["status"] != core.StatusDone || res["result"].(map[string]any)["chat"] != xNewGroupChat {
		t.Fatalf("create: %v", res)
	}
}

// What an event stores in the new group's portal while the create is out
// stays when X refuses the create, and the group's key was there first.
func TestXGroupCreateRefusedKeepsWhatAnEventStored(t *testing.T) {
	h, site := xGroupSignedIn(t)
	br := h.session().br
	h.conn.mu.Lock()
	key := twitter.MakePortalKeyForConversation(xNewGroup, h.conn.login.ID, br.Config.SplitPortals)
	h.conn.mu.Unlock()
	site.answers[xCreateGroup.name] = func(w http.ResponseWriter, r *http.Request) {
		defer xStatus(400)(w, r)
		portal, err := br.GetPortalByKey(context.Background(), key)
		if err != nil {
			t.Error(err)
			return
		}
		keys := portal.Metadata.(*twitter.PortalMetadata).ConversationKeys
		if len(keys) != 1 {
			t.Errorf("%d keys stored before the create, want 1", len(keys))
			return
		}
		keys[xOldKey] = &twitter.ConversationKeyData{KeyVersion: xOldKey, Key: []byte("fixture")}
		if err := portal.Save(context.Background()); err != nil {
			t.Error(err)
		}
	}
	xWantRefusal(t, h.ok("chats.create", xCreateParams("joined", "Test Group", xOther, xNew)), core.RefusalRefused)
	kept := xGroupPortal(t, h)
	if kept == nil || len(kept.Metadata.(*twitter.PortalMetadata).ConversationKeys) != 2 {
		t.Fatalf("the portal after the refusal: %+v", kept)
	}
}

// An ID that names a Chat already here stops the create, and that Chat keeps
// its keys.
func TestXGroupCreateLeavesAChatAlreadyHere(t *testing.T) {
	h, site := xGroupSignedIn(t)
	site.answers[xCreateGroup.name] = xStatus(400)
	ctx, br := context.Background(), h.session().br
	h.conn.mu.Lock()
	key := twitter.MakePortalKeyForConversation(xNewGroup, h.conn.login.ID, br.Config.SplitPortals)
	h.conn.mu.Unlock()
	portal, err := br.GetPortalByKey(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	portal.Metadata.(*twitter.PortalMetadata).ConversationKeys = map[string]*twitter.ConversationKeyData{xOldKey: {KeyVersion: xOldKey, Key: []byte("fixture")}}
	if err := portal.Save(ctx); err != nil {
		t.Fatal(err)
	}
	xWantRefusal(t, h.ok("chats.create", xCreateParams("here", "Test Group", xOther, xNew)), "")
	if site.count(xCreateGroup.name) != 0 {
		t.Errorf("X heard %v", site.calls())
	}
	kept := xGroupPortal(t, h)
	if kept == nil || len(kept.Metadata.(*twitter.PortalMetadata).ConversationKeys) != 1 {
		t.Fatalf("the Chat already here: %+v", kept)
	}
}

// A group's members are X user IDs, two or more besides the account, and
// anything else is refused before X hears of it.
func TestXGroupCreateRefusesBadMembers(t *testing.T) {
	h, site := xGroupSignedIn(t)
	for _, c := range []struct {
		name    string
		members []string
	}{
		{"Test Group", []string{xNew}},
		{"Test Group", []string{xNew, "+15555550102"}},
		{"Test Group", []string{xNew, "55500000a4"}},
		{"", []string{xNew, xAccount}},
	} {
		if _, code := h.call("chats.create", xCreateParams("bad", c.name, c.members...)); code != protocol.CodeBadRequest {
			t.Errorf("%q %v answered %q", c.name, c.members, code)
		}
	}
	if got := site.calls(); len(got) != 0 {
		t.Errorf("X heard %v", got)
	}
}
