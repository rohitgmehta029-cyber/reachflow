package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
)

// VoiceWebhook asks an AI calling provider to place a call. Providers differ,
// so this adapter posts a small, documented JSON body to a URL you choose:
// either the provider's "create call" endpoint, if its shape fits, or a thin
// function of your own that translates it.
//
//	VOICE_WEBHOOK_URL   required
//	VOICE_API_KEY       optional, sent as "Authorization: Bearer <key>"
//	VOICE_AGENT_ID      optional, passed through as agent_id
//
// Body: {"to": "+1555...", "agent_id": "...", "script": "...", "metadata": {"reminder_key": "..."}}
type VoiceWebhook struct {
	URL, APIKey, AgentID string
	Client               *http.Client
}

// Send implements Sender.
func (v *VoiceWebhook) Send(ctx context.Context, m Message) error {
	b, _ := json.Marshal(map[string]any{
		"to":       m.To,
		"agent_id": v.AgentID,
		"script":   m.Body,
		"metadata": map[string]string{"reminder_key": m.IdempotencyKey, "user_id": m.UserID},
	})
	req, _ := http.NewRequest(http.MethodPost, v.URL, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", m.IdempotencyKey)
	if v.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+v.APIKey)
	}
	return do(ctx, v.Client, req, "voice")
}
