package bridge

import (
	"context"

	"maunium.net/go/mautrix/bridgev2"

	"github.com/coordinationresearch/companion-bridges/internal/core"
	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// PageReader is an Adapter that reads its Network's own site with the
// account's own session (core.NetworkReader).
type PageReader interface {
	// ReadsPath reports whether path is one the Adapter lists.
	ReadsPath(path string) bool
	ReadPage(ctx context.Context, login *bridgev2.UserLogin, path string) (*core.Page, error)
}

// ReadsNetwork implements core.NetworkReader.
func (s *Session) ReadsNetwork() bool {
	_, ok := s.ad.(PageReader)
	return ok
}

// ReadNetwork implements core.NetworkReader: a path the Adapter doesn't list
// is refused before anything goes out, and so is a read while signed out.
func (s *Session) ReadNetwork(ctx context.Context, path string) (*core.Page, error) {
	pr, ok := s.ad.(PageReader)
	if !ok {
		return nil, protocol.Err(protocol.CodeUnsupported)
	}
	if !pr.ReadsPath(path) {
		return nil, protocol.Err(protocol.CodeBadRequest)
	}
	login, err := s.ready()
	if err != nil {
		return nil, protocol.Err(protocol.CodeNotSignedIn)
	}
	return pr.ReadPage(ctx, login, path)
}
