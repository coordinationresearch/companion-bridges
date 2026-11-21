package protocol

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/coordinationresearch/companion-bridges/internal/safe"
)

type echo struct {
	stop    chan struct{}
	entered chan struct{}
	release chan struct{}
}

func (e *echo) Stopped() <-chan struct{} { return e.stop }

func (e *echo) Handle(ctx context.Context, method string, params json.RawMessage) (any, error) {
	switch method {
	case "echo":
		return map[string]any{"params": params}, nil
	case "nothing":
		return nil, nil
	case "slow":
		close(e.entered)
		<-e.release
		return map[string]any{"finished": true}, nil
	case "boom":
		panic("boom")
	case "stop":
		close(e.stop)
		return nil, nil
	}
	return nil, Err(CodeUnknownMethod)
}

func run(t *testing.T, input string) map[string]Response {
	t.Helper()
	var out bytes.Buffer
	if err := Serve(context.Background(), strings.NewReader(input), NewWriter(&out), &echo{stop: make(chan struct{})}); err != nil {
		t.Fatalf("serve: %v", err)
	}
	answers := map[string]Response{}
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if line == "" {
			continue
		}
		var r Response
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("answer is not one JSON object per line: %q", line)
		}
		answers[string(r.ID)] = r
	}
	return answers
}

func TestEachLineIsOneRequestAndOneAnswer(t *testing.T) {
	got := run(t, `{"id":1,"method":"echo","params":{"a":1}}`+"\n\n"+`{"id":"two","method":"nothing"}`+"\r\n"+`{"id":3,"method":"missing"}`)
	if len(got) != 3 {
		t.Fatalf("want 3 answers, got %d", len(got))
	}
	if r := got["1"]; !r.OK || r.Code != "" {
		t.Errorf("number id: %+v", r)
	}
	if r := got[`"two"`]; !r.OK || r.Result == nil {
		t.Errorf("string id with an empty result: %+v", r)
	}
	if r := got["3"]; r.OK || r.Code != CodeUnknownMethod {
		t.Errorf("unknown method: %+v", r)
	}
}

func TestBadLinesGetFixedCodes(t *testing.T) {
	got := run(t, "not json\n"+`{"method":"echo"}`+"\n"+`{"id":{"x":1},"method":"echo"}`+"\n"+`{"id":7}`+"\n"+`{"id":8,"method":"boom"}`+"\n")
	if r := got["null"]; r.OK || (r.Code != CodeBadJSON && r.Code != CodeBadRequest) {
		t.Errorf("null id answer: %+v", r)
	}
	if r := got["7"]; r.OK || r.Code != CodeBadRequest {
		t.Errorf("missing method: %+v", r)
	}
	if r := got["8"]; r.OK || r.Code != CodeInternal {
		t.Errorf("a panic must answer internal: %+v", r)
	}
}

func TestBadJSONAndMissingIDCodes(t *testing.T) {
	if r := run(t, "{oops\n")["null"]; r.Code != CodeBadJSON {
		t.Errorf("bad JSON: %+v", r)
	}
	if r := run(t, `{"method":"echo"}`+"\n")["null"]; r.Code != CodeBadRequest {
		t.Errorf("missing id: %+v", r)
	}
}

func TestLongLineIsRefusedAndTheNextOneStillAnswers(t *testing.T) {
	long := `{"id":1,"method":"echo","params":"` + strings.Repeat("a", MaxLine) + `"}`
	got := run(t, long+"\n"+`{"id":2,"method":"echo"}`+"\n")
	if r := got["null"]; r.Code != CodeTooLarge {
		t.Errorf("long line: %+v", r)
	}
	if r := got["2"]; !r.OK {
		t.Errorf("line after a long one: %+v", r)
	}
}

func TestServeEndsWhenInputClosesOrHandlerStops(t *testing.T) {
	// Input closing is covered by every run above. Here the handler stops
	// while input stays open.
	pr, pw := io.Pipe()
	defer pw.Close()
	done := make(chan error, 1)
	var out bytes.Buffer
	go func() {
		done <- Serve(context.Background(), pr, NewWriter(&out), &echo{stop: make(chan struct{})})
	}()
	pw.Write([]byte(`{"id":1,"method":"stop"}` + "\n"))
	if err := <-done; err != nil {
		t.Fatalf("serve: %v", err)
	}
}

// A signal ends ctx. Serve then takes no more requests, and returns only
// after the request that was running has been answered.
func TestServeWaitsForRunningRequestsWhenContextEnds(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := &echo{stop: make(chan struct{}), entered: make(chan struct{}), release: make(chan struct{})}
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, pr, NewWriter(&out), h) }()
	pw.Write([]byte(`{"id":1,"method":"slow"}` + "\n"))
	<-h.entered
	cancel()
	select {
	case <-done:
		t.Fatal("Serve returned while a request was still running")
	case <-time.After(100 * time.Millisecond):
	}
	close(h.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve never returned after ctx ended")
	}
	if !strings.Contains(out.String(), `"finished":true`) {
		t.Errorf("the running request was not answered: %q", out.String())
	}
}

// A panic in a request answers internal and prints one fixed line with the
// panic's type. Its value and stack, which can hold IDs, are not printed.
func TestAPanicInARequestPrintsOnlyItsType(t *testing.T) {
	var stderr bytes.Buffer
	defer safe.SetOutput(&stderr)()
	if r := run(t, `{"id":8,"method":"boom"}`+"\n")["8"]; r.OK || r.Code != CodeInternal {
		t.Errorf("a panic must answer internal: %+v", r)
	}
	if got, want := stderr.String(), "companion-bridges: a panic of type string was stopped in a request\n"; got != want {
		t.Errorf("stderr: %q, want %q", got, want)
	}
}
