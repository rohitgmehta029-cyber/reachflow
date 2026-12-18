// Package demo serves the scheduling rules over HTTP so the project can run
// on a free host with no Temporal or Kafka. It answers "if a user entered
// this task now, when would each reminder go out, and on which channel?"
package demo

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/rohitgmehta029-cyber/reachflow/internal/reminder"
)

// PlanRequest is the body of POST /v1/plan. Zero fields take defaults.
type PlanRequest struct {
	EnteredAt time.Time        `json:"entered_at"`
	TimeZone  string           `json:"time_zone"`
	Policy    *reminder.Policy `json:"policy,omitempty"`
}

// PlanResponse lists the reminders in UTC and in the user's local time.
type PlanResponse struct {
	EnteredAt time.Time       `json:"entered_at"`
	TimeZone  string          `json:"time_zone"`
	Policy    reminder.Policy `json:"policy"`
	Steps     []LocalStep     `json:"steps"`
}

// LocalStep is a reminder.Step with the send time shown in local time.
type LocalStep struct {
	reminder.Step
	LocalSendAt string `json:"local_send_at"`
}

// Server is the demo HTTP API.
type Server struct {
	Now    func() time.Time
	Source string
}

// Handler returns the routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.index)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /v1/plan", s.planGET)
	mux.HandleFunc("POST /v1/plan", s.planPOST)
	return mux
}

func (s *Server) index(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"service": "reachflow (demo mode)",
		"source":  s.Source,
		"about":   "Kafka task events start Temporal workflows that reminder users over email, SMS and WhatsApp with quiet hours, retry caps, priority and cancellation. This hosted demo runs only the scheduling rules; the full system runs locally with docker compose.",
		"try": []string{
			"GET /v1/plan?time_zone=Asia/Kolkata",
			"GET /v1/plan?time_zone=America/New_York&entered_at=2026-03-02T20:30:00-05:00",
			"POST /v1/plan with {\"time_zone\":\"Europe/London\",\"policy\":{...}}",
		},
		"default_policy": reminder.DefaultPolicy(),
	})
}

func (s *Server) planGET(w http.ResponseWriter, r *http.Request) {
	req := PlanRequest{TimeZone: r.URL.Query().Get("time_zone")}
	if v := r.URL.Query().Get("entered_at"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "entered_at must be RFC 3339")
			return
		}
		req.EnteredAt = t
	}
	s.respond(w, req)
}

func (s *Server) planPOST(w http.ResponseWriter, r *http.Request) {
	var req PlanRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	s.respond(w, req)
}

func (s *Server) respond(w http.ResponseWriter, req PlanRequest) {
	if req.TimeZone == "" {
		req.TimeZone = "UTC"
	}
	loc, err := time.LoadLocation(req.TimeZone)
	if err != nil {
		writeError(w, http.StatusBadRequest, "unknown time_zone")
		return
	}
	if req.EnteredAt.IsZero() {
		req.EnteredAt = s.Now().UTC().Truncate(time.Minute)
	}
	policy := reminder.DefaultPolicy()
	if req.Policy != nil {
		policy = *req.Policy
	}
	if err := policy.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	resp := PlanResponse{EnteredAt: req.EnteredAt, TimeZone: req.TimeZone, Policy: policy}
	for _, st := range reminder.Plan(policy, req.EnteredAt, loc) {
		resp.Steps = append(resp.Steps, LocalStep{
			Step:        st,
			LocalSendAt: st.SendAt.In(loc).Format("Mon 2 Jan 15:04 MST"),
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
