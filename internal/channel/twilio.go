package channel

import (
	"context"
	"net/http"
	"net/url"
	"strings"
)

// TwilioSMS sends SMS through Twilio's Messages API.
//
//	TWILIO_ACCOUNT_SID   required
//	TWILIO_AUTH_TOKEN    required
//	TWILIO_FROM_NUMBER   required, E.164 (e.g. +15550100)
type TwilioSMS struct {
	AccountSID, AuthToken, From string
	BaseURL                     string // default https://api.twilio.com
	Client                      *http.Client
}

// Send implements Sender.
func (t *TwilioSMS) Send(ctx context.Context, m Message) error {
	base := t.BaseURL
	if base == "" {
		base = "https://api.twilio.com"
	}
	form := url.Values{"To": {m.To}, "From": {t.From}, "Body": {m.Body}}
	req, _ := http.NewRequest(http.MethodPost,
		base+"/2010-04-01/Accounts/"+url.PathEscape(t.AccountSID)+"/Messages.json",
		strings.NewReader(form.Encode()))
	req.SetBasicAuth(t.AccountSID, t.AuthToken)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return do(ctx, t.Client, req, "twilio")
}
