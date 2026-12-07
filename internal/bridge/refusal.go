package bridge

import (
	"errors"

	linkedin "go.mau.fi/mautrix-linkedin/pkg/connector"
	"go.mau.fi/mautrix-meta/pkg/messagix/loginerrors"
	slack "go.mau.fi/mautrix-slack/pkg/connector"
	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"maunium.net/go/mautrix/bridgev2"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	roam "github.com/coordinationresearch/companion-bridges/internal/roam/connector"
)

// refusalCodes maps the connectors' fixed error codes, bridgev2's
// RespError.ErrCode, to the wire's refusal codes. A wrong X passcode is not
// here: the connector asks again with a new input step whose instructions
// say how many tries are left.
var refusalCodes = map[string]string{
	linkedin.ErrLoginBadCookies.ErrCode:      protocol.CodeCookiesRejected,
	twitter.ErrLoginBadCookies.ErrCode:       protocol.CodeCookiesRejected,
	loginerrors.MissingCookies.ErrCode:       protocol.CodeCookiesRejected,
	loginerrors.TokenInvalidated.ErrCode:     protocol.CodeCookiesRejected,
	slack.ErrLoginInvalidAuth.ErrCode:        protocol.CodeCookiesRejected,
	slack.ErrLoginTokenRevoked.ErrCode:       protocol.CodeCookiesRejected,
	linkedin.ErrLoginRateLimited.ErrCode:     protocol.CodeRateLimited,
	twitter.ErrLoginRateLimited.ErrCode:      protocol.CodeRateLimited,
	twitter.ErrJuiceboxRateLimited.ErrCode:   protocol.CodeRateLimited,
	loginerrors.RateLimited.ErrCode:          protocol.CodeRateLimited,
	slack.ErrLoginRateLimited.ErrCode:        protocol.CodeRateLimited,
	linkedin.ErrLoginBlocked.ErrCode:         protocol.CodeCheckpoint,
	twitter.ErrLoginAccountLocked.ErrCode:    protocol.CodeCheckpoint,
	loginerrors.Checkpoint.ErrCode:           protocol.CodeCheckpoint,
	loginerrors.Challenge.ErrCode:            protocol.CodeCheckpoint,
	loginerrors.Consent.ErrCode:              protocol.CodeCheckpoint,
	twitter.ErrLoginAccountSuspended.ErrCode: protocol.CodeAccountSuspended,
	loginerrors.AccountSuspended.ErrCode:     protocol.CodeAccountSuspended,
	slack.ErrLoginAccountInactive.ErrCode:    protocol.CodeAccountSuspended,
	slack.ErrLoginTeamDisabled.ErrCode:       protocol.CodeAccountSuspended,
	twitter.ErrJuiceboxLocked.ErrCode:        protocol.CodePasscodeLocked,
	roam.ErrLoginRefused.ErrCode:             protocol.CodeCookiesRejected,
	roam.ErrLoginThrottled.ErrCode:           protocol.CodeRateLimited,
}

// refusalCode is the wire's code for a connector's refusal: the one its
// fixed error code maps to, or login_failed.
func refusalCode(err error) string {
	var re bridgev2.RespError
	if errors.As(err, &re) {
		if code, ok := refusalCodes[re.ErrCode]; ok {
			return code
		}
	}
	return protocol.CodeLoginFailed
}
