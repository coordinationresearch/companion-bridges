package bridge

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// xAPI is where X's client sends its X Chat calls. Tests point it at their
// own server.
var xAPI = "https://api.x.com"

// xCall is one X Chat operation: its query ID and name, as X's own client
// script gives them. They are compiled in, as the connector's own are for
// every X Chat call (the first two are its constants), and not read from the
// script as xQueries does: a new ID could want another request than the one
// signed here. X answers an ID it dropped with 404, which makes nothing.
type xCall struct{ id, name string }

var (
	xPublicKeys  = xCall{"C-YphxeIcPLOGtFNGhkuOw", "GetPublicKeysQuery"}
	xChatUsers   = xCall{"Z5JAtnND9clU-zWgoUTvLg", "GetUsersByIdsForXChat"}
	xInitGroup   = xCall{"5zG9k_50ppvLTtPZbOC1NQ", "InitializeGroupConversationMutation"}
	xCreateGroup = xCall{"FVM6gSKol41kNajTf_kpnw", "CreateGroupConversationMutation"}
)

func (c xCall) url() string { return xAPI + "/graphql/" + c.id + "/" + c.name }

// xAdminLevel is the power level the connector gives a group's admin.
const xAdminLevel = 50

// GroupRule implements GroupMaker: X takes a group with no name.
func (X) GroupRule() core.GroupRule {
	return core.GroupRule{Name: core.GroupNameOptional, Least: 2, Most: core.MaxGroupMembers}
}

// GroupType implements GroupMaker. X makes one kind.
func (X) GroupType() string { return "group" }

// MakeGroup implements GroupCreator, since the connector makes no group. It
// makes an X Chat group as X's own web client does:
//
//  1. It reads each member's public key, and whether X lets the account add
//     them, and stops when any member has no key or may not be added.
//  2. It asks X for a conversation ID (xInitGroup), which makes nothing
//     anyone sees.
//  3. It makes the group's key, wraps it for each member, and signs the two
//     events that start a group: the key, then the group itself.
//  4. It sends both in one request (xCreateGroup), once.
//
// Every failure before the last request is sure. After it, only X's clear
// refusal is (xCreateAnswer); anything else may have come with a group made.
//
// The key is saved before that request, so the group reads when X's stream
// brings it, even when the answer was lost.
func (X) MakeGroup(ctx context.Context, login *bridgev2.UserLogin, params *bridgev2.GroupCreateParams) (*bridgev2.CreateChatResponse, error) {
	s, err := xSessionOf(login)
	if err != nil {
		return nil, core.NotSentFor(err, core.Refusal{Reason: core.RefusalSignedOut})
	}
	meta := login.Metadata.(*twitter.UserLoginMetadata)
	self := twitter.ParseUserLoginID(login.ID)
	signer, err := crypto.LoadSigningKeyPair(self, meta.SigningKeyVersion, meta.SigningKey, meta.SecretKey)
	if err != nil || signer == nil || signer.SigningKey == nil {
		return nil, core.NotSent(errors.New("the login holds no X Chat signing key"))
	}
	members := xGroupMembers(params.Participants, self)
	if len(members) < 3 {
		return nil, core.NotSent(errors.New("a group takes two people besides the account"))
	}
	name := ""
	if params.Name != nil {
		name = strings.TrimSpace(params.Name.Name)
	}

	keys, err := s.memberKeys(ctx, members, self)
	if err != nil {
		return nil, xBeforeCreate(err)
	}
	id, err := s.newGroupID(ctx)
	if err != nil {
		return nil, xBeforeCreate(err)
	}
	g, err := newXGroupRequest(id, self, name, members, keys, signer)
	if err != nil {
		return nil, core.NotSent(err)
	}
	body, err := json.Marshal(payload.NewGroupMutationPayload(xCreateGroup.name, xCreateGroup.id, g.vars))
	if err != nil {
		return nil, core.NotSent(err)
	}

	portalKey := twitter.MakePortalKeyForConversation(id, login.ID, login.Bridge.Config.SplitPortals)
	// A refused create deletes the portal it made, so it never takes one that
	// was here before it: that is another group, with its own keys.
	if had, err := login.Bridge.GetExistingPortalByKey(ctx, portalKey); err != nil || had != nil {
		return nil, core.NotSent(errors.New("X's new conversation ID may be a Chat already here"))
	}
	portal, err := login.Bridge.GetPortalByKey(ctx, portalKey)
	if err != nil || portal == nil {
		return nil, core.NotSent(errors.New("no portal for the new group"))
	}
	pm, ok := portal.Metadata.(*twitter.PortalMetadata)
	if !ok {
		return nil, core.NotSent(errors.New("the portal holds no X Chat keys"))
	}
	if pm.ConversationKeys == nil {
		pm.ConversationKeys = map[string]*twitter.ConversationKeyData{}
	}
	pm.ConversationKeys[g.version] = &twitter.ConversationKeyData{KeyVersion: g.version, Key: g.key, CreatedAt: time.Now()}
	if err := portal.Save(ctx); err != nil {
		return nil, core.NotSent(fmt.Errorf("save the group's key: %w", err))
	}

	status, answer, err := s.call(ctx, http.MethodPost, xCreateGroup.url(), body)
	if err = xCreateAnswer(id, status, answer, err); err != nil {
		if core.IsNotSent(err) {
			// No group came of the ID, so its portal goes. One left behind has
			// no room, so it shows nowhere.
			if derr := portal.Delete(context.WithoutCancel(ctx)); derr != nil {
				login.Log.Warn().Err(derr).Msg("A refused group's portal stayed")
			}
		}
		return nil, err
	}
	return &bridgev2.CreateChatResponse{PortalKey: portalKey, Portal: portal, PortalInfo: xGroupInfo(members, self, name)}, nil
}

// xGroupMembers is the member list as X's client orders it: the people, each
// once, then the account.
func xGroupMembers(people []networkid.UserID, self string) []string {
	seen := map[string]bool{self: true}
	var out []string
	for _, p := range people {
		if id := string(p); !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return append(out, self)
}

func xGroupInfo(members []string, self, name string) *bridgev2.ChatInfo {
	list := bridgev2.ChatMemberMap{}
	for _, m := range members {
		member := bridgev2.ChatMember{
			EventSender: bridgev2.EventSender{IsFromMe: m == self, SenderLogin: twitter.MakeUserLoginID(m), Sender: twitter.MakeUserID(m)},
			Membership:  event.MembershipJoin,
		}
		if m == self {
			member.PowerLevel = ptr.Ptr(xAdminLevel)
		}
		list[member.Sender] = member
	}
	info := &bridgev2.ChatInfo{
		Type:    ptr.Ptr(database.RoomTypeDefault),
		Members: &bridgev2.ChatMemberList{IsFull: true, TotalMemberCount: len(members), MemberMap: list},
	}
	if name != "" {
		info.Name = &name
	}
	return info
}

// xRefused is a call X answered with a refusal.
type xRefused struct {
	core.Refusal
	what string
}

func (e *xRefused) Error() string { return "x: " + e.what }

// xRefusedFor turns a refusal code of xRefusal into one.
func xRefusedFor(code string, status int) *xRefused {
	r := core.Refusal{Reason: core.RefusalRefused}
	switch code {
	case protocol.CodeCookiesRejected, protocol.CodeNotSignedIn:
		r.Reason = core.RefusalSignedOut
	case protocol.CodeRateLimited:
		r.Reason = core.RefusalRateLimited
	case protocol.CodeCheckpoint:
		r.Reason = core.RefusalBlocked
	}
	// A refusal can come on a 200 (a deleted cookie) or a redirect, whose
	// status says nothing about it.
	if status >= 400 {
		r.Status = status
	}
	return &xRefused{Refusal: r, what: code}
}

// xBeforeCreate marks a failure from before the create request as sure,
// with X's reason when it gave one.
func xBeforeCreate(err error) error {
	var r *xRefused
	if errors.As(err, &r) {
		return core.NotSentFor(err, r.Refusal)
	}
	return core.NotSent(err)
}

// call makes one X Chat call as twittermeow's makeAPIRequest does and gives
// X's status and body, the body beside a refusal too, since X can end the
// session on the answer that says it made the group. It never sends a call
// twice. Its errors name no URL, since a query's holds people's IDs.
func (s *xSession) call(ctx context.Context, method, target string, body []byte) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, xReadTimeout)
	defer cancel()
	h := s.apiHeaders(method, target, twittermeow.BearerToken, xSite+"/")
	h.Set("Origin", xSite)
	if body != nil {
		h.Set("Content-Type", "application/json")
	}
	resp, err := xSend(ctx, method, target, body, h)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, nil, err
	}
	defer resp.Body.Close()
	s.cookies.UpdateFromResponse(resp)
	out, err := io.ReadAll(io.LimitReader(resp.Body, core.MaxReadBody+1))
	resp.Body = io.NopCloser(bytes.NewReader(out)) // xRefusal reads a 403's
	if code := xRefusal(resp, time.Now()); code != "" {
		return resp.StatusCode, out, xRefusedFor(code, resp.StatusCode)
	}
	if err != nil {
		return resp.StatusCode, nil, err
	}
	if len(out) > core.MaxReadBody {
		return resp.StatusCode, nil, errors.New("x: the answer is too long")
	}
	return resp.StatusCode, out, nil
}

// query reads one X Chat query into out.
func (s *xSession) query(ctx context.Context, c xCall, vars interface{ Encode() ([]byte, error) }, out any) error {
	q, err := vars.Encode()
	if err != nil {
		return err
	}
	status, body, err := s.call(ctx, http.MethodGet, c.url()+"?"+string(q), nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("x: %s answered HTTP %d", c.name, status)
	}
	if json.Unmarshal(body, out) != nil {
		return fmt.Errorf("x: %s gave no answer the program reads", c.name)
	}
	return nil
}

// xAddable is a person's chat_permissions. The connector's own type reads a
// missing can_be_added_to_group as false.
type xAddable struct {
	CanBeAddedToGroup *bool `json:"can_be_added_to_group"`
}

type xKeysAnswer struct {
	Data struct {
		Users []struct {
			RestID string `json:"rest_id"`
			Result struct {
				Permissions *xAddable                    `json:"chat_permissions"`
				Keys        response.GetPublicKeysResult `json:"get_public_keys"`
			} `json:"result"`
		} `json:"user_results_by_rest_ids"`
	} `json:"data"`
}

type xUsersAnswer struct {
	Data struct {
		Members struct {
			Results []struct {
				ID     string `json:"id"`
				Member *struct {
					RestID string `json:"rest_id"`
					Result *struct {
						Permissions *xAddable `json:"chat_permissions"`
					} `json:"result"`
				} `json:"member_results"`
			} `json:"results"`
		} `json:"get_member_results"`
	} `json:"data"`
}

// xMemberKey is a member's newest X Chat public key.
type xMemberKey struct{ key, version string }

// memberKeys reads the newest public key of each member, the account
// included. It refuses a person with no key, whom X's client can't add
// either, and one X says the account may not add. A person X says nothing
// about goes on: X answers for them at the create.
func (s *xSession) memberKeys(ctx context.Context, members []string, self string) (map[string]xMemberKey, error) {
	var answer xKeysAnswer
	if err := s.query(ctx, xPublicKeys, payload.NewGetPublicKeysQueryVariables(members), &answer); err != nil {
		return nil, err
	}
	if len(answer.Data.Users) == 0 {
		return nil, errors.New("x: no public keys came back")
	}
	keys, addable := map[string]xMemberKey{}, map[string]*bool{}
	for _, u := range answer.Data.Users {
		if u.Result.Permissions != nil {
			addable[u.RestID] = u.Result.Permissions.CanBeAddedToGroup
		}
		for _, k := range u.Result.Keys.PublicKeysWithTokenMap {
			version, key := k.PublicKeyWithMetadata.Version, k.PublicKeyWithMetadata.PublicKey.PublicKey
			best, ok := keys[u.RestID]
			if !ok || methods.CompareSnowflake(version, best.version) > 0 {
				keys[u.RestID] = xMemberKey{key: key, version: version}
			}
		}
	}
	if k := keys[self]; k.key == "" || k.version == "" {
		return nil, errors.New("x: the account has no X Chat public key")
	}
	var unsaid []string
	for _, m := range members {
		if k := keys[m]; k.key == "" || k.version == "" {
			return nil, &xRefused{Refusal: core.Refusal{Reason: core.RefusalRefused}, what: "a member has no X Chat public key"}
		}
		if m != self && addable[m] == nil {
			unsaid = append(unsaid, m)
		}
	}
	if len(unsaid) > 0 {
		var users xUsersAnswer
		if err := s.query(ctx, xChatUsers, payload.NewGetUsersByIdsForXChatVariables(unsaid), &users); err != nil {
			return nil, err
		}
		for _, r := range users.Data.Members.Results {
			if r.Member == nil || r.Member.Result == nil || r.Member.Result.Permissions == nil {
				continue
			}
			id := r.Member.RestID
			if id == "" {
				id = r.ID
			}
			addable[id] = r.Member.Result.Permissions.CanBeAddedToGroup
		}
	}
	for _, m := range members {
		if a := addable[m]; m != self && a != nil && !*a {
			return nil, &xRefused{Refusal: core.Refusal{Reason: core.RefusalRefused}, what: "a member can't be added to a group by the account"}
		}
	}
	return keys, nil
}

// xGroupAnswer is X's answer to either group mutation.
type xGroupAnswer struct {
	Data map[string]*struct {
		Typename       string `json:"__typename"`
		ConversationID *struct {
			RestID string `json:"rest_id"`
		} `json:"conversation_id"`
		ErrorCode string `json:"error_code"`
	} `json:"data"`
}

// newGroupID asks X for a new group's conversation ID.
func (s *xSession) newGroupID(ctx context.Context) (string, error) {
	body, err := json.Marshal(payload.NewGroupMutationPayload(xInitGroup.name, xInitGroup.id, struct{}{}))
	if err != nil {
		return "", err
	}
	status, out, err := s.call(ctx, http.MethodPost, xInitGroup.url(), body)
	if err != nil {
		return "", err
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("x: %s answered HTTP %d", xInitGroup.name, status)
	}
	var answer xGroupAnswer
	if json.Unmarshal(out, &answer) != nil {
		return "", errors.New("x: no conversation ID came back")
	}
	got := answer.Data["xchat_initialize_group"]
	if got != nil && got.ErrorCode != "" {
		return "", &xRefused{Refusal: core.Refusal{Reason: core.RefusalRefused}, what: "X gave no conversation ID"}
	}
	if got == nil || got.ConversationID == nil || !xChatGroup(networkid.PortalID(got.ConversationID.RestID)) {
		return "", errors.New("x: no conversation ID came back")
	}
	return got.ConversationID.RestID, nil
}

// xSureCreateErrors are the create's error codes that say X took nothing
// from the request, about the request or a member of it. Any other code,
// GroupCreateError and CannotAddAllMembers among them, doesn't say whether
// a group was made, so it stays unsure.
var xSureCreateErrors = map[string]bool{
	"AvatarSizeExceeded": true, "ClientRequiresUpdate": true, "InvalidActionSignature": true,
	"InvalidIdentityKeyPair": true, "InvalidParticipantKeyList": true, "InvalidRequest": true,
	"InvalidRequestingUser": true, "MissingPublicKey": true, "SubscriptionRequired": true,
	"TooManyGroupMembers": true, "UnauthorizedRequestingUser": true,
}

// xCreateAnswer reads the create request's outcome: nil when X says it made
// the group id, a NotSentError when X's own status or error code says it
// refused, and any other error when the group may exist.
func xCreateAnswer(id string, status int, body []byte, err error) error {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests:
		if err != nil {
			return xBeforeCreate(err)
		}
	case http.StatusBadRequest, http.StatusNotFound, http.StatusUnprocessableEntity:
		// X didn't take the request as one it knows.
		return core.NotSentFor(fmt.Errorf("x: the create answered HTTP %d", status), core.Refusal{Reason: core.RefusalRefused, Status: status})
	}
	// On a 200 the body says whether the group was made, even when X ended the
	// session with it.
	var refused *xRefused
	if err != nil && (status != http.StatusOK || !errors.As(err, &refused)) {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("x: the create answered HTTP %d", status)
	}
	var answer xGroupAnswer
	if json.Unmarshal(body, &answer) != nil {
		return errors.New("x: the create gave no answer the program reads")
	}
	got := answer.Data["xchat_create_group"]
	switch {
	case got == nil:
		return errors.New("x: the create gave no result")
	case xSureCreateErrors[got.ErrorCode]:
		return core.NotSentFor(errors.New("x: the create was refused: "+got.ErrorCode), core.Refusal{Reason: core.RefusalRefused})
	case got.ErrorCode != "":
		return errors.New("x: the create failed with a code that doesn't say whether a group was made")
	case got.ConversationID == nil || got.ConversationID.RestID != id:
		return errors.New("x: the create named no group, or another one")
	}
	return nil
}

// xGroupRequest is a new group's create request, ready to send.
type xGroupRequest struct {
	key     []byte
	version string
	vars    xCreateVars
}

// xCreateVars are the create's variables, each sent even when null, as X's
// client does.
type xCreateVars struct {
	AdminUserIDs    []string                               `json:"admin_user_ids"`
	MemberUserIDs   []string                               `json:"member_user_ids"`
	KeyVersion      string                                 `json:"conversation_key_version"`
	ParticipantKeys []payload.GroupParticipantKey          `json:"conversation_participant_keys"`
	GroupTitle      *string                                `json:"group_title"`
	AvatarURL       *string                                `json:"avatar_url"`
	Actions         []payload.DeleteMessageActionSignature `json:"action_signatures"`
	ConversationID  string                                 `json:"conversation_id"`
	TTLMsec         *string                                `json:"ttl_msec"`
	GroupType       string                                 `json:"group_type"`
}

// The create's event in X's thrift, whole. The connector's own GroupCreate
// stops at field 5.
type (
	xGroupEventDetail struct {
		GroupChangeEvent *xGroupChangeEvent `thrift:"groupChangeEvent,4"`
	}
	xGroupChangeEvent struct {
		GroupChange *xGroupChange `thrift:"group_change,1"`
	}
	xGroupChange struct {
		GroupCreate *xGroupCreate `thrift:"group_create,1"`
	}
	xGroupCreate struct {
		MemberIDs              []string `thrift:"member_ids,1"`
		AdminIDs               []string `thrift:"admin_ids,2"`
		Title                  *string  `thrift:"title,3"`
		AvatarURL              *string  `thrift:"avatar_url,4"`
		ConversationKeyVersion *string  `thrift:"conversation_key_version,5"`
		IsLegacyGroupUpgrade   *bool    `thrift:"is_legacy_group_upgrade,6"`
		TTLMsec                *int64   `thrift:"ttl_msec,7"`
		GroupType              *int32   `thrift:"group_type,8"`
	}
)

// xNormalGroup is GroupType's NORMAL.
const xNormalGroup int32 = 0

// newXGroupRequest makes the group's key and the signed events that start it.
func newXGroupRequest(id, self, name string, members []string, keys map[string]xMemberKey, signer *crypto.SigningKeyPair) (*xGroupRequest, error) {
	g := &xGroupRequest{key: make([]byte, 32), version: strconv.FormatInt(time.Now().UnixMilli(), 10)}
	if _, err := rand.Read(g.key); err != nil {
		return nil, err
	}
	var title *string
	if name != "" {
		sealed, err := crypto.SecretboxEncrypt([]byte(name), g.key)
		if err != nil {
			return nil, errors.New("x: the group's name did not encrypt")
		}
		title = ptr.Ptr(base64.StdEncoding.EncodeToString(sealed))
	}
	g.vars = xCreateVars{
		AdminUserIDs: []string{self}, MemberUserIDs: members, KeyVersion: g.version,
		GroupTitle: title, ConversationID: id, GroupType: "Normal",
	}
	var wrapped []*payload.ConversationParticipantKey
	for _, m := range members {
		k := keys[m]
		sealed, err := crypto.WrapConversationKey(g.key, k.key)
		if err != nil {
			return nil, errors.New("x: a member's public key did not take the group's key")
		}
		g.vars.ParticipantKeys = append(g.vars.ParticipantKeys, payload.GroupParticipantKey{EncryptedConversationKey: sealed, PublicKeyVersion: k.version, UserID: m})
		wrapped = append(wrapped, &payload.ConversationParticipantKey{UserId: ptr.Ptr(m), EncryptedConversationKey: ptr.Ptr(sealed), PublicKeyVersion: ptr.Ptr(k.version)})
	}

	keyChange, err := xSigned(signer, "ConversationKeyChangeEvent", self, &payload.MessageEventDetail{
		ConversationKeyChangeEvent: &payload.ConversationKeyChangeEvent{
			ConversationKeyVersion: &g.version, ConversationParticipantKeys: wrapped, ForKeyRotation: ptr.Ptr(false),
		},
	}, id, g.version, base64.RawStdEncoding.EncodeToString(g.key))
	if err != nil {
		return nil, err
	}
	// A group's create signs no conversation ID: the key version comes right
	// after the sender. At this signature version X signs neither the admins
	// nor the group type.
	fields := append([]string{g.version}, members...)
	signedTitle := "null"
	if title != nil {
		signedTitle = *title
	}
	fields = append(fields, "false", signedTitle, "null")
	create, err := xSigned(signer, "GroupChangeEvent.GroupCreate", self, &xGroupEventDetail{
		GroupChangeEvent: &xGroupChangeEvent{GroupChange: &xGroupChange{GroupCreate: &xGroupCreate{
			MemberIDs: members, AdminIDs: []string{self}, Title: title, ConversationKeyVersion: &g.version,
			IsLegacyGroupUpgrade: ptr.Ptr(false), GroupType: ptr.Ptr(xNormalGroup),
		}}},
	}, fields...)
	if err != nil {
		return nil, err
	}
	g.vars.Actions = []payload.DeleteMessageActionSignature{*keyChange, *create}
	return g, nil
}

// xSigned encodes and signs one event as the connector's signXChatEvent
// does. fields are what the signature covers after the event's name, its
// message ID and the sender.
func xSigned(signer *crypto.SigningKeyPair, name, self string, detail any, fields ...string) (*payload.DeleteMessageActionSignature, error) {
	encoded, err := payload.Encode(detail)
	if err != nil {
		return nil, fmt.Errorf("encode %s: %w", name, err)
	}
	messageID := uuid.NewString()
	preimage, err := crypto.SignaturePayloadV7(name, messageID, self, fields[0], fields[1:]...)
	if err != nil {
		return nil, fmt.Errorf("sign %s: %w", name, err)
	}
	sig, err := crypto.Sign(signer.SigningKey, []byte(preimage))
	if err != nil {
		return nil, fmt.Errorf("sign %s: %w", name, err)
	}
	return &payload.DeleteMessageActionSignature{
		MessageID: messageID, EncodedMessageEventDetail: base64.StdEncoding.EncodeToString(encoded),
		MessageEventSignature: &payload.DeleteMessageEventSignatureJSON{Signature: sig, PublicKeyVersion: signer.KeyVersion, SignatureVersion: crypto.SignatureVersion7},
	}, nil
}
