package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
)

// Interakt sends WhatsApp template messages through Interakt's public API.
// WhatsApp only allows business-initiated messages from approved templates,
// so the reminder text is passed as the template's first body variable.
//
//	INTERAKT_API_KEY        required (the key from Interakt's developer settings)
//	INTERAKT_TEMPLATE_NAME  required, an approved template with one body variable
//	INTERAKT_TEMPLATE_LANG  optional, default "en"
//
// Check the payload against Interakt's current API docs before going live.
type Interakt struct {
	APIKey, Template, Language string
	BaseURL                    string // default https://api.interakt.ai
	Client                     *http.Client
}

// Send implements Sender. m.To must be E.164, e.g. +919800000000.
func (i *Interakt) Send(ctx context.Context, m Message) error {
	base := i.BaseURL
	if base == "" {
		base = "https://api.interakt.ai"
	}
	lang := i.Language
	if lang == "" {
		lang = "en"
	}
	cc, num := splitE164(m.To)
	payload := map[string]any{
		"countryCode":  cc,
		"phoneNumber":  num,
		"type":         "Template",
		"callbackData": m.IdempotencyKey,
		"template": map[string]any{
			"name":         i.Template,
			"languageCode": lang,
			"bodyValues":   []string{m.Body},
		},
	}
	b, _ := json.Marshal(payload)
	req, _ := http.NewRequest(http.MethodPost, base+"/v1/public/message/", bytes.NewReader(b))
	req.Header.Set("Authorization", "Basic "+i.APIKey)
	req.Header.Set("Content-Type", "application/json")
	return do(ctx, i.Client, req, "interakt")
}

// splitE164 splits "+919800000000" into "+91" and "9800000000". It assumes a
// country code of 1 to 3 digits and favours the common ones; for anything
// unusual, store country code and number separately in your user record.
func splitE164(n string) (string, string) {
	n = strings.TrimPrefix(strings.TrimSpace(n), "+")
	for _, cc := range []string{"1", "7", "20", "27", "30", "31", "33", "34", "39", "44", "49", "55", "61", "62", "65", "81", "86", "91", "92", "971", "966", "880", "234", "254"} {
		if strings.HasPrefix(n, cc) && len(n)-len(cc) >= 7 {
			return "+" + cc, n[len(cc):]
		}
	}
	return "+" + n[:min(2, len(n))], n[min(2, len(n)):]
}
