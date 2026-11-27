package bridge

import (
	"context"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/core"
)

// signInOnly is the part LinkedIn, Instagram and X share while the program
// adds only their sign-in. Once signed in, each connector connects, and the
// Chats and history it sends are stored in the account's folder as
// WhatsApp's are. Each owns no Chat, so every write stays refused by
// guardOwnChat and by deliver. Their own slices replace these methods.
type signInOnly struct{}

// OwnChats is empty: these Networks have no Chat of the account with itself
// that the program writes to.
func (signInOnly) OwnChats(*bridgev2.UserLogin) []networkid.PortalID { return nil }

// IsOwnChat is false for every Chat, so no write leaves the program.
func (signInOnly) IsOwnChat(*bridgev2.UserLogin, networkid.PortalID) bool { return false }

func (signInOnly) Self(*bridgev2.UserLogin) networkid.UserID { return "" }

// Handle gives every user ID as the Network's own: none of these Networks
// keys people by phone number.
func (signInOnly) Handle(user networkid.UserID) core.Handle {
	return core.NetworkIDHandle(string(user))
}

func (signInOnly) HistoryComplete(context.Context, *bridgev2.UserLogin, networkid.PortalID) bool {
	return false
}

// CodeLifetime is 0: these sign-ins show no codes.
func (signInOnly) CodeLifetime(int) time.Duration { return 0 }

func (signInOnly) Watch(*bridgev2.UserLogin, func(int)) {}

// listedFlows keeps the connector's flows whose IDs are named, in the
// connector's order. The others, such as password flows, are not offered.
func listedFlows(all []bridgev2.LoginFlow, ids ...string) []core.Flow {
	var out []core.Flow
	for _, f := range all {
		for _, id := range ids {
			if f.ID == id {
				out = append(out, core.Flow{ID: f.ID, Name: f.Name.String(), Description: f.Description.String()})
			}
		}
	}
	return out
}

// exampleConfig reads a connector's example config into cfg, which sets the
// connector's defaults, after taking suffix out of it. A suffix is the
// Network's name that a name template adds to every person's name.
func exampleConfig(example, suffix string, cfg any) error {
	if suffix != "" {
		example = strings.Replace(example, suffix, "", 1)
	}
	return yaml.Unmarshal([]byte(example), cfg)
}
