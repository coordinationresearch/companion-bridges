package bridge

import (
	twitter "go.mau.fi/mautrix-twitter/pkg/connector"
	"maunium.net/go/mautrix/bridgev2"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// X is the Adapter for mautrix-twitter. It signs in through the cookies flow
// only. After the cookies the connector asks for the X Chat passcode as an
// input step, which Companion asks the Owner for once and keeps nowhere.
type X struct{ signInOnly }

func (X) Name() string { return "x" }

func (X) Flows() []core.Flow {
	return listedFlows((&twitter.TwitterConnector{}).GetLoginFlows(), twitter.LoginFlowIDCookies)
}

func (X) Connector() (bridgev2.NetworkConnector, error) {
	conn := &twitter.TwitterConnector{}
	// The name template ends every person's name with " (Twitter)".
	// Companion shows the name alone.
	if err := exampleConfig(twitter.ExampleConfig, ` (Twitter)`, &conn.Config); err != nil {
		return nil, err
	}
	// The connector names itself X, not Twitter.
	conn.Config.X = true
	return conn, nil
}
