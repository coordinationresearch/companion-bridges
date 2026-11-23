package bridge

import (
	linkedin "go.mau.fi/mautrix-linkedin/pkg/connector"
	"maunium.net/go/mautrix/bridgev2"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// LinkedIn is the Adapter for mautrix-linkedin. It signs in through the
// cookies flow only: Companion's window reads the Cookie header and two
// LinkedIn headers from the site's own page.
type LinkedIn struct{ signInOnly }

func (LinkedIn) Name() string { return "linkedin" }

func (LinkedIn) Flows() []core.Flow {
	return listedFlows((&linkedin.LinkedInConnector{}).GetLoginFlows(), linkedin.FlowIDCookies)
}

func (LinkedIn) Connector() (bridgev2.NetworkConnector, error) {
	conn := &linkedin.LinkedInConnector{}
	// The name template ends every person's name with " (LinkedIn)".
	// Companion shows the name alone.
	if err := exampleConfig(linkedin.ExampleConfig, ` (LinkedIn)`, &conn.Config); err != nil {
		return nil, err
	}
	return conn, nil
}
