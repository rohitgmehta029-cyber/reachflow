package ingest

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// HTTPHandler accepts a single event as JSON. It is handy for local testing
// and for producers that cannot reach Kafka.
func (h *Handler) HTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
		if err != nil {
			http.Error(w, "read error", http.StatusBadRequest)
			return
		}
		e, err := Decode(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := h.Handle(r.Context(), e); err != nil {
			status := http.StatusBadGateway
			if errors.Is(err, ErrInvalid) {
				status = http.StatusBadRequest
			}
			http.Error(w, err.Error(), status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "accepted", "type": e.Type})
	})
}
