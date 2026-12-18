package demo

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newServer() http.Handler {
	now := time.Date(2026, 3, 2, 14, 0, 0, 0, time.UTC)
	return (&Server{Now: func() time.Time { return now }}).Handler()
}

func TestPlanGETDefersQuietHours(t *testing.T) {
	// 20:30 in New York: first reminder due 21:30, inside quiet hours.
	rr := httptest.NewRecorder()
	newServer().ServeHTTP(rr, httptest.NewRequest("GET",
		"/v1/plan?time_zone=America/New_York&entered_at=2026-03-02T20:30:00-05:00", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rr.Code, rr.Body)
	}
	var resp PlanResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Steps) != 4 {
		t.Fatalf("got %d steps, want 4", len(resp.Steps))
	}
	first := resp.Steps[0]
	if !first.Deferred || !strings.Contains(first.LocalSendAt, "09:00") {
		t.Fatalf("first reminder should move to 09:00 local, got %+v", first)
	}
}

func TestPlanPOSTCustomPolicyAndErrors(t *testing.T) {
	body := `{"time_zone":"Asia/Kolkata","entered_at":"2026-03-02T10:00:00+05:30",
	  "policy":{"first_delay":0,"interval":3600000000000,"max_reminders":2,"max_send_attempts":2,
	  "channels":["sms"],"quiet_start":0,"quiet_end":0}}`
	rr := httptest.NewRecorder()
	newServer().ServeHTTP(rr, httptest.NewRequest("POST", "/v1/plan", strings.NewReader(body)))
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rr.Code, rr.Body)
	}
	var resp PlanResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	if len(resp.Steps) != 2 || resp.Steps[1].Channel != "sms" {
		t.Fatalf("unexpected plan: %+v", resp.Steps)
	}

	for name, tc := range map[string]struct {
		method, target, body string
		want                 int
	}{
		"bad tz":      {"GET", "/v1/plan?time_zone=Mars/Base", "", 400},
		"bad time":    {"GET", "/v1/plan?entered_at=yesterday", "", 400},
		"bad policy":  {"POST", "/v1/plan", `{"policy":{"max_reminders":0}}`, 422},
		"unknown key": {"POST", "/v1/plan", `{"surprise":1}`, 400},
	} {
		rr := httptest.NewRecorder()
		newServer().ServeHTTP(rr, httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body)))
		if rr.Code != tc.want {
			t.Errorf("%s: got %d, want %d", name, rr.Code, tc.want)
		}
	}
}

func TestIndexAndHealth(t *testing.T) {
	for _, p := range []string{"/", "/healthz"} {
		rr := httptest.NewRecorder()
		newServer().ServeHTTP(rr, httptest.NewRequest("GET", p, nil))
		if rr.Code != http.StatusOK {
			t.Errorf("%s: %d", p, rr.Code)
		}
	}
}
