package bridge

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	slackgo "github.com/slack-go/slack"
	"go.mau.fi/mautrix-meta/pkg/messagix/graphql"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	metatypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// wrapped is err as a connector wraps a failed create.
func wrapped(err error) error {
	return fmt.Errorf("%w: %w", bridgev2.RespError(mautrix.MUnknown.WithMessage("fixture")), err)
}

// A group create's error is a sure refusal only when it is the Network's own
// answer to the create. One that came bare is from reading the group once it
// was made, and one the program doesn't know may come with a group made.
func TestGroupCreateRefusals(t *testing.T) {
	for _, c := range []struct {
		name string
		ad   GroupMaker
		err  error
		want string
		sure bool
	}{
		{"instagram rate limit", NewInstagram(), wrapped(httpclient.ErrRateLimited), core.RefusalRateLimited, true},
		{"instagram signed out", NewInstagram(), wrapped(metatypes.ErrPleaseLogIn), core.RefusalSignedOut, true},
		{"instagram checkpoint", NewInstagram(), wrapped(httpclient.ErrCheckpointRequired), core.RefusalBlocked, true},
		{"instagram unavailable", NewInstagram(), wrapped(metatypes.ErrContentUnavailable), core.RefusalRefused, true},
		{"instagram rate limit after the group", NewInstagram(), fmt.Errorf("failed to sync: %w", httpclient.ErrRateLimited), "", false},
		{"instagram timeout", NewInstagram(), wrapped(context.DeadlineExceeded), "", false},
		{"instagram unknown", NewInstagram(), wrapped(errors.New("fixture")), "", false},
		{"slack rate limit", Slack{}, wrapped(&slackgo.RateLimitedError{}), core.RefusalRateLimited, true},
		{"slack signed out", Slack{}, wrapped(slackgo.SlackErrorResponse{Err: "invalid_auth"}), core.RefusalSignedOut, true},
		{"slack refused", Slack{}, wrapped(slackgo.SlackErrorResponse{Err: "users_not_found"}), core.RefusalRefused, true},
		{"slack failed partway", Slack{}, wrapped(slackgo.SlackErrorResponse{Err: "internal_error"}), "", false},
		{"slack after the group", Slack{}, fmt.Errorf("failed to wrap chat info: %w", slackgo.SlackErrorResponse{Err: "users_not_found"}), "", false},
		{"slack timeout", Slack{}, wrapped(context.DeadlineExceeded), "", false},
	} {
		got, sure := c.ad.CreateRefused(c.err)
		if sure != c.sure || got.Reason != c.want {
			t.Errorf("%s: %v sure %v, want %q sure %v", c.name, got, sure, c.want, c.sure)
		}
	}
}

func TestGroupMembersAreTheNetworksOwnIDs(t *testing.T) {
	for _, c := range []struct {
		ad   GroupMaker
		user networkid.UserID
		want bool
	}{
		{NewInstagram(), "17800000000000001", true}, {NewInstagram(), "017800000000000001", false}, {NewInstagram(), "-5", false}, {NewInstagram(), "+15555550123", false}, {NewInstagram(), "", false},
		{Slack{}, "t0fixture-u0other", true}, {Slack{}, "e0fixture-w0other", true}, {Slack{}, "t0fixture", false}, {Slack{}, "t0fixture-b0bot", false}, {Slack{}, "T0FIXTURE-U0OTHER", false}, {Slack{}, "t0fixture-u0/other", false},
		{X{}, xNew, true}, {X{}, "+15555550123", false}, {X{}, "55500000a4", false}, {X{}, "", false},
	} {
		if got := c.ad.ValidMember(c.user); got != c.want {
			t.Errorf("%T takes %q: %v, want %v", c.ad, c.user, got, c.want)
		}
	}
	// Slack's people belong to one workspace each.
	login := &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "T0FIXTURE-U0ME"}}
	if !(Slack{}).MemberOf(login, "t0fixture-u0other") || (Slack{}).MemberOf(login, "t0else-u0other") || (Slack{}).MemberOf(nil, "t0fixture-u0other") {
		t.Error("Slack takes a member of another workspace, or none of its own")
	}
}

// The connector would ask Instagram for a second group after a 5xx or a
// dropped connection.
func TestInstagramGroupCreateGoesOnce(t *testing.T) {
	doc, ok := graphql.GraphQLDocs[instagramCreateGroup]
	if !ok || !doc.NoRetry {
		t.Fatalf("the create's document: found %v, NoRetry %v", ok, doc.NoRetry)
	}
}

func (c *igFakeClient) ResolveIdentifier(context.Context, string, bool) (*bridgev2.ResolveIdentifierResponse, error) {
	return nil, errors.New("the program resolves no identifier")
}

// CreateGroup answers as Instagram's connector does: only the members were
// sent, so the group comes back with no name.
func (c *igFakeClient) CreateGroup(_ context.Context, params *bridgev2.GroupCreateParams) (*bridgev2.CreateChatResponse, error) {
	c.f.note("group " + string(params.Type))
	members := bridgev2.ChatMemberMap{}
	for _, p := range params.Participants {
		members[p] = bridgev2.ChatMember{EventSender: bridgev2.EventSender{Sender: p}, Membership: event.MembershipJoin}
	}
	return &bridgev2.CreateChatResponse{
		PortalKey:  networkid.PortalKey{ID: igGroup, Receiver: c.login.ID},
		PortalInfo: &bridgev2.ChatInfo{Type: ptr.Ptr(database.RoomTypeDefault), Members: &bridgev2.ChatMemberList{MemberMap: members}},
	}, nil
}

// HandleMatrixRoomName takes any name but "Refused" and "Ignored", and "Raced"
// comes back with someone else's newer name already in. No notice of the
// rename follows the others.
func (c *igFakeClient) HandleMatrixRoomName(_ context.Context, msg *bridgev2.MatrixRoomName) (bool, error) {
	c.f.note("name " + string(msg.Portal.ID))
	switch msg.Content.Name {
	case "Refused":
		return false, errors.New("fixture refusal")
	case "Ignored":
		return false, nil
	case "Raced":
		c.login.QueueRemoteEvent(&simplevent.ChatInfoChange{
			EventMeta:      simplevent.EventMeta{Type: bridgev2.RemoteEventChatInfoChange, PortalKey: msg.Portal.PortalKey, Timestamp: time.Now()},
			ChatInfoChange: &bridgev2.ChatInfoChange{ChatInfo: &bridgev2.ChatInfo{Name: ptr.Ptr("Newer Name")}},
		})
	}
	return true, nil
}

// Instagram's group is named after it is made. The name is stored before the
// create answers, and a name Instagram didn't take is said, never stored.
func TestInstagramNamesAGroupOnceItIsMade(t *testing.T) {
	for _, tc := range []struct {
		name, stored string
		unnamed      bool
		calls        int
	}{{"Test Group", "Test Group", false, 2}, {"Refused", "", true, 2}, {"Ignored", "", true, 2}, {"Raced", "Newer Name", false, 2}, {"", "", false, 1}} {
		t.Run("name "+tc.name, func(t *testing.T) {
			f := newIGFake()
			sess, st := openIG(t, igAdapter{Instagram: NewInstagram(), f: f}, filepath.Join(t.TempDir(), igMain), igMain)
			defer sess.Close()
			out, err := sess.CreateChat(context.Background(), []string{igPerson, igPerson2}, tc.name)
			if err != nil || out.Chat != igGroup || out.Unnamed != tc.unnamed {
				t.Fatalf("create: %+v %v", out, err)
			}
			if got := f.written(); len(got) != tc.calls {
				t.Errorf("reached the Network: %v", got)
			}
			c, err := st.GetChat(igGroup)
			if err != nil || c == nil || c.Name != tc.stored {
				t.Errorf("stored %+v %v, want the name %q", c, err, tc.stored)
			}
		})
	}
}
