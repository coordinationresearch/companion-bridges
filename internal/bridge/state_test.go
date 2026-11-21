package bridge

import (
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector"
	"maunium.net/go/mautrix/bridgev2/status"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// The connector's own error codes and messages are free text. Whatever
// they say, account.state gets a state and one of core's fixed codes.
func TestBridgeStatesMapToFixedCodes(t *testing.T) {
	cases := []struct {
		in          status.BridgeState
		state, code string
		ok          bool
	}{
		{status.BridgeState{StateEvent: status.StateConnecting}, core.StateConnecting, "", true},
		{status.BridgeState{StateEvent: status.StateConnected}, core.StateConnected, "", true},
		{status.BridgeState{StateEvent: status.StateBackfilling}, core.StateConnected, "", true},
		{status.BridgeState{StateEvent: status.StateTransientDisconnect, Error: "fixture-keepalive-15555550123"}, core.StateReconnecting, core.StateCodeNetworkUnreachable, true},
		{status.BridgeState{StateEvent: status.StateBadCredentials, Error: "fixture-logged-out", Message: "fixture text"}, core.StateSignedOutByNetwork, core.StateCodeSignedOutByNetwork, true},
		// A temporary ban arrives as bad credentials, as the connector sends it.
		{status.BridgeState{StateEvent: status.StateBadCredentials, Error: connector.WATemporaryBan, UserAction: status.UserActionRestart, Message: "fixture text"}, core.StateError, core.StateCodeTemporarilyBanned, true},
		{status.BridgeState{StateEvent: status.StateUnknownError, Error: "fixture-connect-failure-405", Message: "15555550123@fixture"}, core.StateError, core.StateCodeInternal, true},
		{status.BridgeState{StateEvent: status.StateUnknownError, Error: "fixture-stream-replaced", BlockAutoReconnect: true}, core.StateError, core.StateCodeStoppedByNetwork, true},
		{status.BridgeState{StateEvent: status.StateLoggedOut}, core.StateSignedOut, "", true},
		{status.BridgeState{StateEvent: status.StateStarting}, "", "", false},
		{status.BridgeState{StateEvent: status.StateRunning}, "", "", false},
		{status.BridgeState{StateEvent: status.StateUnconfigured}, "", "", false},
	}
	for _, c := range cases {
		state, code, ok := accountState(&c.in)
		if state != c.state || code != c.code || ok != c.ok {
			t.Errorf("%s: got %q %q %v, want %q %q %v", c.in.StateEvent, state, code, ok, c.state, c.code, c.ok)
		}
		if core.FixedStateCode(code) != code {
			t.Errorf("%s: %q is not one of the fixed codes", c.in.StateEvent, code)
		}
	}
	m, sink := newStandIn(t)
	m.SendBridgeStatus(t.Context(), &status.BridgeState{StateEvent: status.StateUnknownError, Error: "fixture-connect-failure-405"})
	m.SendBridgeStatus(t.Context(), &status.BridgeState{StateEvent: status.StateStarting})
	if sink.count("state "+core.StateError) != 1 || len(sink.events) != 1 {
		t.Errorf("events: %v", sink.events)
	}
}

// The README says an account in the error state reconnects by itself. That
// is bridgev2's doing, and only with these two settings: it makes no retry
// when the wait is under a minute or the count has run out.
func TestErrorStateRetriesByItself(t *testing.T) {
	cfg := bridgeConfig()
	if cfg.UnknownErrorAutoReconnect < time.Minute || cfg.UnknownErrorAutoReconnect != errorRetry {
		t.Errorf("the retry wait is %v, and bridgev2 ignores a wait under a minute", cfg.UnknownErrorAutoReconnect)
	}
	if cfg.UnknownErrorMaxAutoReconnects < 1<<20 {
		t.Errorf("retries stop after %d", cfg.UnknownErrorMaxAutoReconnects)
	}
	if cfg.Permissions[string(ownerMXID)].Commands || cfg.CommandPrefix != commandPrefix {
		t.Error("bridge commands must stay off")
	}
}
