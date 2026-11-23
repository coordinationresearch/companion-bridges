package bridge

import (
	"go.mau.fi/mautrix-meta/pkg/igconnector"
	"maunium.net/go/mautrix/bridgev2"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// Instagram is the Adapter for mautrix-meta's Instagram connector, and no
// other mode of mautrix-meta. It signs in through the cookies flow only:
// Companion's window reads Instagram's cookies from the site's own page.
type Instagram struct{ signInOnly }

func (Instagram) Name() string { return "instagram" }

func (Instagram) Flows() []core.Flow {
	return listedFlows((&igconnector.IGConnector{}).GetLoginFlows(), igconnector.FlowIDCookies)
}

func (Instagram) Connector() (bridgev2.NetworkConnector, error) {
	conn := &igconnector.IGConnector{}
	if err := exampleConfig(igconnector.ExampleConfig, "", &conn.Config); err != nil {
		return nil, err
	}
	return conn, nil
}
