package core

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/coordinationresearch/companion-bridges/internal/protocol"
	"github.com/coordinationresearch/companion-bridges/internal/store"
)

// requestNet is the fake Network saying what its writes reach, with a
// Session that holds the other Chat as a message request: CanWrite says no,
// and CanSendToRequest, when the Session has it, says yes.
type requestNet struct {
	*fakeNet
	writes string
	// sender gives the Session CanSendToRequest.
	sender bool
}

func (n requestNet) Writes() string { return n.writes }

func (n requestNet) Open(ctx context.Context, dir string, st *store.Store, sink Sink) (Session, error) {
	s, err := n.fakeNet.Open(ctx, dir, st, sink)
	if err != nil {
		return nil, err
	}
	if n.sender {
		return requestSess{s.(*fakeSess)}, nil
	}
	return requestOnlySess{s.(*fakeSess)}, nil
}

// requestOnlySess is a Session whose every Chat but the own is a message
// request: no write reaches one, and a read mark does.
type requestOnlySess struct{ *fakeSess }

func (requestOnlySess) CanWrite(string) bool { return false }
func (s requestOnlySess) CanRead(chat string) bool {
	c, err := s.st.GetChat(chat)
	return err == nil && c != nil
}

// requestSess is requestOnlySess with a text send let into the request.
type requestSess struct{ *fakeSess }

func (requestSess) CanWrite(string) bool { return false }
func (s requestSess) CanRead(chat string) bool {
	return requestOnlySess(s).CanRead(chat)
}
func (s requestSess) CanSendToRequest(chat string) bool {
	return requestOnlySess(s).CanRead(chat)
}

func (f *fakeNet) count(call string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c == call {
			n++
		}
	}
	return n
}

// The send gate opens a message request only when the Network's writes
// reach the Chats it sent and the Session says a text send may go there.
// A refused send uses no key. A done one replays under its key without a
// second send. A file, a reaction, an edit and a delete stay shut.
func TestSendGateAsksTheSessionForARequest(t *testing.T) {
	cases := []struct {
		name   string
		writes string
		sender bool
		open   bool
	}{
		{"existing chats and the session", WritesExistingChats, true, true},
		{"existing and created chats and the session", WritesExistingAndCreatedChats, true, true},
		{"any chat and the session", WritesAnyChat, true, true},
		{"existing chats, network only", WritesExistingChats, false, false},
		{"existing and created chats, network only", WritesExistingAndCreatedChats, false, false},
		{"created chats", WritesCreatedChats, true, false},
		{"own chat only", WritesOwnChatOnly, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir, fake := signedIn(t)
			h, _ := otherChatWithOwnMessage(t, requestNet{fakeNet: fake, writes: c.writes, sender: c.sender}, fake, dir)
			row := h.ok("chats.get", map[string]any{"chat": otherChatID})["chat"].(map[string]any)
			if reachesSentChats(c.writes) {
				if row["writable"] != false || row["sendable"] != c.open {
					t.Errorf("the request reads writable %v, sendable %v", row["writable"], row["sendable"])
				}
			} else if _, ok := row["sendable"]; ok {
				t.Errorf("sendable on a Network whose writes don't reach the Chats it sent: %v", row["sendable"])
			}
			res, code := h.call("send", map[string]any{"chat": otherChatID, "key": "req-1", "text": "fixture"})
			if c.open {
				if code != "" || res["status"] != StatusDone {
					t.Fatalf("send: %v %q", res, code)
				}
				again := h.ok("send", map[string]any{"chat": otherChatID, "key": "req-1", "text": "fixture"})
				if again["status"] != StatusDone {
					t.Errorf("the key again: %v", again)
				}
				if n := fake.count("send " + fakeOtherChat); n != 1 {
					t.Errorf("the Session sent %d times, want once", n)
				}
			} else {
				if code != protocol.CodeNotOwnChat {
					t.Fatalf("send answered %q, want not_own_chat", code)
				}
				if st := h.ok("send.status", map[string]any{"account": accountKey, "key": "req-1"}); st["status"] != StatusNeverStarted {
					t.Errorf("a refused send's key reads %v", st["status"])
				}
				if n := fake.count("send " + fakeOtherChat); n != 0 {
					t.Errorf("the Session sent %d times", n)
				}
			}
			file := filepath.Join(t.TempDir(), "fixture.txt")
			must(t, os.WriteFile(file, []byte("fixture"), 0o600))
			for _, w := range []struct {
				method string
				params map[string]any
			}{
				{"send", map[string]any{"text": "fixture", "file": map[string]any{"path": file}}},
				{"react", map[string]any{"message": "theirs", "emoji": "👍"}},
				{"edit", map[string]any{"message": "mine", "text": "fixture changed"}},
				{"delete", map[string]any{"message": "mine"}},
			} {
				w.params["chat"], w.params["key"] = otherChatID, "shut-"+w.method
				if _, code := h.call(w.method, w.params); code != protocol.CodeNotOwnChat {
					t.Errorf("%s answered %q, want not_own_chat", w.method, code)
				}
			}
			want := 0
			if c.open {
				want = 1
			}
			if n := fake.count("send " + fakeOtherChat); n != want {
				t.Errorf("the Session sent %d times, want %d", n, want)
			}
		})
	}
}
