package bridge

import (
	"context"
	"errors"
	"fmt"
	"testing"

	slackgo "github.com/slack-go/slack"
	"go.mau.fi/mautrix-meta/pkg/messagix/graphql"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	metatypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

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
