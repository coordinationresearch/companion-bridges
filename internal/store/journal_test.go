package store

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
)

// Append stores an event and then writes it to stdout, both under the
// journal's lock. Latest and Since must wait for that lock: a reader that
// got the new seq before the event had left would be told "you have seen
// everything up to here" about a line it has not been sent.
func TestLatestAndSinceWaitForAnEventBeingDelivered(t *testing.T) {
	j, err := OpenJournal(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if _, err := j.Append("fixture.first", "fake", "", nil, nil); err != nil {
		t.Fatal(err)
	}

	delivering, release := make(chan struct{}), make(chan struct{})
	appended := make(chan int64, 1)
	go func() {
		// The row is stored, and the event is on its way out.
		ev, _ := j.Append("fixture.second", "fake", "", nil, func(protocol.Event) {
			close(delivering)
			<-release
		})
		appended <- ev.Seq
	}()
	<-delivering

	type read struct {
		name   string
		latest int64
		events int
	}
	reads := make(chan read, 2)
	go func() {
		latest, _ := j.Latest()
		reads <- read{name: "Latest", latest: latest}
	}()
	go func() {
		events, latest, _, _ := j.Since(0, 10)
		reads <- read{name: "Since", latest: latest, events: len(events)}
	}()
	select {
	case r := <-reads:
		t.Fatalf("%s answered latest %d with %d events while an event was still being delivered", r.name, r.latest, r.events)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	second := <-appended
	for range 2 {
		select {
		case r := <-reads:
			if r.latest != second || (r.name == "Since" && r.events != 2) {
				t.Errorf("%s after the delivery: latest %d with %d events, want latest %d", r.name, r.latest, r.events, second)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a read never answered")
		}
	}
}
