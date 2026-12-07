package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mau.fi/util/l10n"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"

	"github.com/coordinationresearch/companion-bridges/internal/roam"
)

// The sign-in's one flow and its steps.
const (
	LoginFlowID         = "roam"
	LoginStepIDBrowser  = "com.roam.login.browser"
	LoginStepIDComplete = "com.roam.login.complete"
)

// SuccessURLPattern is the page Roam's site shows once the account has
// signed in for a desktop client. The window closes when it gets there.
const SuccessURLPattern = `^https://ro\.am/r/#/login/desktop/success`

// CouponField is an optional value the window may give: a coupon from the
// success page's "Launch Roam" link (roamhq://auth-token-coupon/<id>), or
// the bare ID. The step asks for no field, so no window gives it today; a
// submit that carries it is redeemed in place of waiting for the tokens.
const CouponField = "coupon"

// Fixed sign-in refusals, which the program maps to its own codes.
var (
	ErrLoginTimedOut  = bridgev2.RespError{ErrCode: "COM.ROAM.LOGIN_TIMED_OUT", Err: "Roam did not finish the sign-in in time", StatusCode: http.StatusGatewayTimeout}
	ErrLoginRefused   = bridgev2.RespError{ErrCode: "COM.ROAM.LOGIN_REFUSED", Err: "Roam refused the sign-in", StatusCode: http.StatusUnauthorized}
	ErrLoginThrottled = bridgev2.RespError{ErrCode: "COM.ROAM.LOGIN_THROTTLED", Err: "Roam asked to wait before signing in again", StatusCode: http.StatusTooManyRequests}
	ErrLoginNoTokens  = bridgev2.RespError{ErrCode: "COM.ROAM.LOGIN_NO_TOKENS", Err: "Roam gave no account", StatusCode: http.StatusBadGateway}
)

var (
	l                   = l10n.NewNamespace("companion-roam")
	msgFlowName         = l.Define("login.flow.roam.name", "Roam")
	msgFlowDescription  = l.Define("login.flow.roam.description", "Sign in on Roam's own page in a window")
	msgStepInstructions = l.Define("login.step.browser.instructions", "Sign in to Roam in the window. It closes by itself once Roam says the sign-in worked.")
	msgStepComplete     = l.Define("login.step.complete.instructions", "Signed in to Roam.")
)

func (rc *RoamConnector) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{{
		Name:        msgFlowName.Message(),
		Description: msgFlowDescription.Message(),
		ID:          LoginFlowID,
	}}
}

func (rc *RoamConnector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	if flowID != LoginFlowID {
		return nil, bridgev2.ErrInvalidLoginFlowID
	}
	return &Login{User: user, Main: rc, tokens: make(chan map[string]string, 1)}, nil
}

// Login is one sign-in: an anonymous socket held open from Start until
// the server pushes the account's tokens, the submit redeems a coupon, or
// the sign-in's lifetime runs out.
type Login struct {
	User *bridgev2.User
	Main *RoamConnector

	mu     sync.Mutex
	conn   *roam.Conn
	opts   roam.Options
	tokens chan map[string]string
	timer  *time.Timer
}

var _ bridgev2.LoginProcessCookies = (*Login)(nil)

func (l *Login) Start(ctx context.Context) (*bridgev2.LoginStep, error) {
	cfg := l.Main.Config
	l.opts = roam.Options{
		URL: cfg.SocketURL, ClientGUID: newUUID(), StartTime: time.Now(),
		HTTPClient: cfg.HTTPClient, PingInterval: cfg.PingInterval, Log: l.User.Log,
	}
	conn, data, err := roam.Dial(context.WithoutCancel(ctx), l.opts, l.push)
	if err != nil {
		return nil, loginError(err)
	}
	l.opts.ClientDataJWT, l.opts.SessionJWT = data.ClientDataJWT, data.SessionJWT
	l.mu.Lock()
	l.conn = conn
	l.timer = time.AfterFunc(cfg.LoginLifetime, l.Cancel)
	l.mu.Unlock()
	api := roam.API{RPC: conn}
	// Roam's app turns AnyWorld on while its sign-in screen shows, and
	// redeeming a coupon waits for it. A refusal here does not stop the
	// sign-in, as it did not in the live check.
	if err := api.ConnectAnyWorld(ctx); err != nil {
		l.User.Log.Debug().Msg("roam ConnectAnyWorld refused")
	}
	started, err := api.StartElectronLogin(ctx)
	if err != nil || started.LoginURL == "" {
		l.Cancel()
		if err == nil {
			err = ErrLoginNoTokens
		}
		return nil, loginError(err)
	}
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeCookies,
		StepID:       LoginStepIDBrowser,
		Instructions: msgStepInstructions.Message(),
		CookiesParams: &bridgev2.LoginCookiesParams{
			URL:               started.LoginURL,
			Fields:            []bridgev2.LoginCookieField{},
			WaitForURLPattern: SuccessURLPattern,
		},
	}, nil
}

// push hears the anonymous socket. Only the tokens matter.
func (l *Login) push(kind string, payload json.RawMessage) {
	if kind != "srv_auth_AddTokens" {
		return
	}
	var p roam.AddTokensPush
	if json.Unmarshal(payload, &p) != nil || len(p.AddressEmailTokens) == 0 {
		return
	}
	select {
	case l.tokens <- p.AddressEmailTokens:
	default:
	}
}

var couponLink = regexp.MustCompile(`^(?:roamhq://auth-token-coupon/)?([A-Za-z0-9_-]{8,128})$`)

func (l *Login) SubmitCookies(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	l.mu.Lock()
	conn := l.conn
	l.mu.Unlock()
	if conn == nil {
		return nil, ErrLoginTimedOut
	}
	defer l.Cancel()
	var tokens map[string]string
	select {
	case tokens = <-l.tokens:
	default:
	}
	if tokens == nil {
		if m := couponLink.FindStringSubmatch(strings.TrimSpace(input[CouponField])); m != nil {
			got, err := roam.API{RPC: conn}.RedeemAuthTokenCoupons(ctx, m[1])
			if err != nil {
				return nil, loginError(err)
			}
			tokens = got
		}
	}
	if tokens == nil {
		wait := time.NewTimer(l.Main.Config.SubmitWait)
		defer wait.Stop()
		select {
		case tokens = <-l.tokens:
		case <-conn.Done():
			return nil, loginError(conn.Err())
		case <-wait.C:
			return nil, ErrLoginTimedOut
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	email, token := pickToken(tokens)
	if email == "" || token == "" {
		return nil, ErrLoginNoTokens
	}
	meta := &UserLoginMetadata{
		Email: email, AddressID: jwtAddressID(token), Token: token,
		ClientGUID: l.opts.ClientGUID, ClientDataJWT: l.opts.ClientDataJWT, SessionJWT: l.opts.SessionJWT,
	}
	ul, err := l.User.NewLogin(ctx, &database.UserLogin{
		ID:            MakeUserLoginID(email),
		RemoteName:    email,
		RemoteProfile: profileOf(email),
		Metadata:      meta,
	}, &bridgev2.NewLoginParams{DeleteOnConflict: true})
	if err != nil {
		return nil, err
	}
	go ul.Client.Connect(ul.Log.WithContext(context.Background()))
	return &bridgev2.LoginStep{
		Type:           bridgev2.LoginStepTypeComplete,
		StepID:         LoginStepIDComplete,
		Instructions:   msgStepComplete.Message(),
		CompleteParams: &bridgev2.LoginCompleteParams{UserLoginID: ul.ID, UserLogin: ul},
	}, nil
}

// pickToken takes the one email the sign-in gave. Roam can sign several
// emails in to one app; a sign-in through one page gives one, and when it
// gives more the first by name is taken.
func pickToken(tokens map[string]string) (email, token string) {
	emails := make([]string, 0, len(tokens))
	for e, t := range tokens {
		if strings.TrimSpace(e) != "" && t != "" {
			emails = append(emails, e)
		}
	}
	if len(emails) == 0 {
		return "", ""
	}
	sort.Strings(emails)
	return emails[0], tokens[emails[0]]
}

// Cancel closes the anonymous socket. A submit that has not started ends
// with ErrLoginTimedOut.
func (l *Login) Cancel() {
	l.mu.Lock()
	conn := l.conn
	l.conn = nil
	if l.timer != nil {
		l.timer.Stop()
	}
	l.mu.Unlock()
	if conn != nil {
		conn.Close()
	}
}

func loginError(err error) error {
	var throttled *roam.ThrottledError
	switch {
	case err == nil:
		return nil
	case errors.Is(err, roam.ErrUnauthorized), errors.Is(err, roam.ErrBlocked):
		return ErrLoginRefused
	case errors.Is(err, roam.ErrThrottledClosed), errors.As(err, &throttled):
		return ErrLoginThrottled
	case errors.Is(err, roam.ErrProtocolUpdated):
		return bridgev2.RespError{ErrCode: "COM.ROAM.PROTOCOL_UPDATED", Err: "Roam updated its protocol", StatusCode: http.StatusBadGateway}
	}
	return errorf("sign-in failed: %w", err)
}
