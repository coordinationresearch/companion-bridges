package bridge

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.mau.fi/util/configupgrade"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"

	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// hangConnector is a Network whose client never finishes a disconnect.
type hangConnector struct {
	once    sync.Once
	entered chan struct{} // closes when a disconnect begins
	release chan struct{} // closes to let the disconnect end
}

func (c *hangConnector) Init(*bridgev2.Bridge)       {}
func (c *hangConnector) Start(context.Context) error { return nil }
func (c *hangConnector) GetName() bridgev2.BridgeName {
	return bridgev2.BridgeName{DisplayName: "Fixture", NetworkID: "fixture", BeeperBridgeType: "fixture"}
}
func (c *hangConnector) GetDBMetaTypes() database.MetaTypes { return database.MetaTypes{} }
func (c *hangConnector) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{}
}
func (c *hangConnector) GetConfig() (string, any, configupgrade.Upgrader) { return "", nil, nil }
func (c *hangConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	login.Client = &hangClient{conn: c}
	return nil
}
func (c *hangConnector) GetLoginFlows() []bridgev2.LoginFlow { return nil }
func (c *hangConnector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	return nil, errors.New("the fixture has no sign-in")
}
func (c *hangConnector) GetBridgeInfoVersion() (info, capabilities int) { return 1, 1 }

type hangClient struct{ conn *hangConnector }

func (c *hangClient) Connect(ctx context.Context) {}
func (c *hangClient) Disconnect() {
	c.conn.once.Do(func() { close(c.conn.entered) })
	<-c.conn.release
}
func (c *hangClient) IsLoggedIn() bool                 { return true }
func (c *hangClient) LogoutRemote(ctx context.Context) {}
func (c *hangClient) IsThisUser(ctx context.Context, user networkid.UserID) bool {
	return user == fixtureAccount
}
func (c *hangClient) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	return nil, errors.New("the fixture has no Chats")
}
func (c *hangClient) GetUserInfo(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	return nil, errors.New("the fixture has no people")
}
func (c *hangClient) GetCapabilities(ctx context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	return &event.RoomFeatures{}
}
func (c *hangClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	return nil, errors.New("the fixture sends nothing")
}

// hangAdapter runs the real Session and bridgev2 over hangConnector.
type hangAdapter struct {
	WhatsApp
	conn *hangConnector
}

func (a hangAdapter) Connector() (bridgev2.NetworkConnector, error) { return a.conn, nil }

// A Network whose disconnect hangs must not hold the program's exit. Close
// waits for it at most stopTimeout and then goes on to close the bridge.
func TestCloseDoesNotWaitForADisconnectThatHangs(t *testing.T) {
	if stopTimeout != 10*time.Second {
		t.Errorf("the stop limit is %v, and the README says 10 seconds", stopTimeout)
	}
	old := stopTimeout
	stopTimeout = 300 * time.Millisecond
	defer func() { stopTimeout = old }()

	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	conn := &hangConnector{entered: make(chan struct{}), release: make(chan struct{})}
	defer close(conn.release)
	opened, err := (&Network{Adapter: hangAdapter{conn: conn}}).Open(ctx, dir, st, &recSink{})
	if err != nil {
		t.Fatal(err)
	}
	sess := opened.(*Session)
	user, err := sess.br.GetUserByMXID(ctx, ownerMXID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := user.NewLogin(ctx, &database.UserLogin{ID: fixtureAccount, RemoteName: "fixture"}, nil); err != nil {
		t.Fatal(err)
	}
	if sess.Account() != fixtureAccount {
		t.Fatalf("the fixture account is not signed in: %q", sess.Account())
	}

	began := time.Now()
	closed := make(chan struct{})
	go func() {
		sess.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close is still waiting for a disconnect that hangs")
	}
	select {
	case <-conn.entered:
	default:
		t.Error("Close never asked the Network to disconnect")
	}
	if waited := time.Since(began); waited < stopTimeout {
		t.Errorf("Close gave the disconnect %v, less than the limit of %v", waited, stopTimeout)
	}
}
