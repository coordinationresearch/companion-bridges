package bridge

import (
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/connector"
	"go.mau.fi/whatsmeow/types"
)

// A one-to-one Chat takes its person's name: the one the User's phone saved
// first, then their business or WhatsApp name, then their number, never
// with " (WA)" after it.
func TestWhatsAppNamesByContact(t *testing.T) {
	conn, err := WhatsApp{}.Connector()
	if err != nil {
		t.Fatal(err)
	}
	config := conn.(*connector.WhatsAppConnector).Config
	jid := types.NewJID("4917600000000", types.DefaultUserServer)
	for _, c := range []struct {
		contact types.ContactInfo
		want    string
	}{
		{types.ContactInfo{FullName: "Daniel Example", PushName: "D"}, "Daniel Example"},
		{types.ContactInfo{PushName: "D"}, "D"},
		{types.ContactInfo{BusinessName: "Shop", PushName: "D"}, "Shop"},
		{types.ContactInfo{}, "+4917600000000"},
	} {
		if got := config.FormatDisplayname(jid, "", c.contact); got != c.want {
			t.Errorf("FormatDisplayname(%+v) = %q, want %q", c.contact, got, c.want)
		}
	}
}
