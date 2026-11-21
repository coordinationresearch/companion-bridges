package core

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const secondAccount = "15555550145"

// One account whose bridge does not stop must not hold the exit, and must
// not stop the other stores from closing. Its own store stays open, because
// its bridge is still running on it.
func TestCloseWithinDoesNotWaitForAnAccountThatHangs(t *testing.T) {
	dir, fake := signedIn(t)
	hung := filepath.Join(dir, "fake", secondAccount)
	if err := os.MkdirAll(hung, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{"bridge.db": secondAccount, "hangs": ""} {
		if err := os.WriteFile(filepath.Join(hung, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fake.closeGate = make(chan struct{})
	h := start(t, dir, fake)
	good, bad := h.svc.slotFor("fake", fakeAccount), h.svc.slotFor("fake", secondAccount)
	if good == nil || bad == nil {
		t.Fatal("the two accounts did not open")
	}
	// A write that was answered before the stop.
	if st := h.ok("send", map[string]any{"chat": ownChatID, "key": "kept", "text": "x"}); st["status"] != StatusDone {
		t.Fatalf("send: %v", st)
	}

	const limit = 300 * time.Millisecond
	began := time.Now()
	result := make(chan bool, 1)
	go func() { result <- h.svc.CloseWithin(limit) }()
	select {
	case inTime := <-result:
		if inTime {
			t.Error("CloseWithin says everything closed while one account still hangs")
		}
		if waited := time.Since(began); waited < limit {
			t.Errorf("CloseWithin gave up after %v, before its limit of %v", waited, limit)
		}
	case <-time.After(limit + storeGrace + 5*time.Second):
		t.Fatal("CloseWithin is still waiting for an account that hangs")
	}
	if fake.called("stopped") != 1 {
		t.Errorf("%d bridges stopped, want the one that does not hang", fake.called("stopped"))
	}
	if _, _, err := good.st.Counts(); err == nil {
		t.Error("the store of the account that stopped is still open")
	}
	if _, _, err := bad.st.Counts(); err != nil {
		t.Errorf("the store of an account whose bridge is still running was closed: %v", err)
	}
	if _, err := h.svc.journal.Latest(); err == nil {
		t.Error("events.db is still open")
	}
	if _, err := h.svc.writes.Get("fake", fakeAccount, "kept"); err == nil {
		t.Error("writes.db is still open")
	}
	close(fake.closeGate)
	deadline := time.Now().Add(5 * time.Second)
	for fake.called("stopped") != 2 {
		if time.Now().After(deadline) {
			t.Fatal("the account that hung never stopped")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// The answered write is there at the next start.
	h2 := start(t, dir, newFake())
	defer h2.svc.Close()
	if st := h2.ok("send.status", map[string]any{"account": accountKey, "key": "kept"}); st["status"] != StatusDone {
		t.Errorf("an answered write was lost by the bounded close: %v", st)
	}
}

// A folder that is still opening must not hold the exit either.
func TestCloseWithinDoesNotWaitForAStartThatHangs(t *testing.T) {
	dir, fake := signedIn(t)
	fake.openGate = make(chan struct{})
	svc, err := New(dir, Build{}, nil, nil, fake)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan error, 1)
	go func() { started <- svc.Start(context.Background()) }()
	deadline := time.Now().Add(5 * time.Second)
	for fake.called("open") == 0 {
		if time.Now().After(deadline) {
			t.Fatal("Start never opened the folder")
		}
		time.Sleep(5 * time.Millisecond)
	}
	result := make(chan bool, 1)
	go func() { result <- svc.CloseWithin(200 * time.Millisecond) }()
	select {
	case inTime := <-result:
		if inTime {
			t.Error("CloseWithin says everything closed while a folder is still opening")
		}
	case <-time.After(storeGrace + 5*time.Second):
		t.Fatal("CloseWithin is still waiting for a folder that is opening")
	}
	close(fake.openGate)
	if err := <-started; err != nil {
		t.Fatalf("Start: %v", err)
	}
	// The folder that opened late closed itself.
	if opened, shut := fake.called("open"), fake.called("close"); opened != 1 || shut != 1 {
		t.Errorf("opened %d Sessions and closed %d", opened, shut)
	}
}

// With nothing hanging, the bounded close is the whole close.
func TestCloseWithinClosesEverythingInTime(t *testing.T) {
	dir, fake := signedIn(t)
	h := start(t, dir, fake)
	sl := h.svc.slotFor("fake", fakeAccount)
	if !h.svc.CloseWithin(10 * time.Second) {
		t.Fatal("a close with nothing hanging ran out of time")
	}
	if fake.called("stopped") != 1 {
		t.Errorf("%d bridges stopped, want 1", fake.called("stopped"))
	}
	if _, _, err := sl.st.Counts(); err == nil {
		t.Error("the account's store is still open")
	}
	if _, err := h.svc.journal.Latest(); err == nil {
		t.Error("events.db is still open")
	}
}
