package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
)

// SendGrid sends email through SendGrid's v3 Mail Send API.
//
//	SENDGRID_API_KEY      required
//	SENDGRID_FROM_EMAIL   required, a verified sender
//	SENDGRID_FROM_NAME    optional
type SendGrid struct {
	APIKey, FromEmail, FromName string
	Subject                     string
	BaseURL                     string // default https://api.sendgrid.com
	Client                      *http.Client
}

// Send implements Sender.
func (s *SendGrid) Send(ctx context.Context, m Message) error {
	base := s.BaseURL
	if base == "" {
		base = "https://api.sendgrid.com"
	}
	subject := s.Subject
	if subject == "" {
		subject = "A quick reminder"
	}
	payload := map[string]any{
		"personalizations": []map[string]any{{
			"to": []map[string]string{{"email": m.To}},
			// custom_args travel with the message to SendGrid's event webhook,
			// so delivery events can be matched back to this reminder.
			"custom_args": map[string]string{"reminder_key": m.IdempotencyKey},
		}},
		"from":    map[string]string{"email": s.FromEmail, "name": s.FromName},
		"subject": subject,
		"content": []map[string]string{{"type": "text/plain", "value": m.Body}},
	}
	b, _ := json.Marshal(payload)
	req, _ := http.NewRequest(http.MethodPost, base+"/v3/mail/send", bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer "+s.APIKey)
	req.Header.Set("Content-Type", "application/json")
	return do(ctx, s.Client, req, "sendgrid")
}
