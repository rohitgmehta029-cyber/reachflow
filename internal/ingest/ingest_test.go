package ingest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/workflow"
)

type fakeOrch struct {
	started   []workflow.Request
	completed []string
	err       error
}

func (f *fakeOrch) Start(_ context.Context, r workflow.Request) error {
	f.started = append(f.started, r)
	return f.err
}

func (f *fakeOrch) Complete(_ context.Context, id string) error {
	f.completed = append(f.completed, id)
	return f.err
}

const entered = `{"id":"e1","type":"stage_entered","user_id":"u1","journey":"onboarding",
 "stage":"verify_email","occurred_at":"2026-03-02T10:00:00Z","time_zone":"Asia/Kolkata",
 "priority":"high","contact":{"email":"a@example.com"}}`

func TestDecodeValidates(t *testing.T) {
	if _, err := Decode([]byte(entered)); err != nil {
		t.Fatalf("valid event rejected: %v", err)
	}
	for name, raw := range map[string]string{
		"not json":     `{`,
		"missing user": `{"type":"stage_entered","journey":"j","stage":"s"}`,
		"bad type":     `{"type":"stage_left","user_id":"u","journey":"j","stage":"s"}`,
		"bad tz":       `{"type":"stage_entered","user_id":"u","journey":"j","stage":"s","time_zone":"Nowhere/Land"}`,
	} {
		if _, err := Decode([]byte(raw)); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

func TestEnteredAndCompletedShareWorkflowID(t *testing.T) {
	orch := &fakeOrch{}
	h := &Handler{Orch: orch}
	e, _ := Decode([]byte(entered))
	// Redelivery: the same event twice must target the same workflow ID.
	for i := 0; i < 2; i++ {
		if err := h.Handle(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}
	e.Type = StageCompleted
	if err := h.Handle(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	if len(orch.started) != 2 || orch.started[0].ID() != orch.started[1].ID() {
		t.Fatalf("starts %+v should share one ID", orch.started)
	}
	if orch.completed[0] != orch.started[0].ID() {
		t.Fatalf("completion %q does not match workflow %q", orch.completed[0], orch.started[0].ID())
	}
	if orch.started[0].Policy.MaxNudges == 0 {
		t.Fatal("default policy should be applied")
	}
}

func TestHTTPHandler(t *testing.T) {
	orch := &fakeOrch{}
	srv := (&Handler{Orch: orch}).HTTPHandler()

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, httptest.NewRequest("POST", "/events", strings.NewReader(entered)))
	if rr.Code != http.StatusAccepted {
		t.Fatalf("got %d: %s", rr.Code, rr.Body)
	}

	rr = httptest.NewRecorder()
	srv.ServeHTTP(rr, httptest.NewRequest("POST", "/events", strings.NewReader(`{}`)))
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("invalid event: got %d", rr.Code)
	}

	orch.err = errors.New("temporal unavailable")
	rr = httptest.NewRecorder()
	srv.ServeHTTP(rr, httptest.NewRequest("POST", "/events", strings.NewReader(entered)))
	if rr.Code != http.StatusBadGateway {
		t.Fatalf("orchestrator down: got %d", rr.Code)
	}
}
