package channel

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/rohitgmehta029-cyber/reachflow/internal/reminder"
)

type captured struct {
	path, auth, ctype, body string
	header                  http.Header
}

func server(t *testing.T, status int) (*httptest.Server, *captured) {
	t.Helper()
	c := &captured{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		*c = captured{r.URL.Path, r.Header.Get("Authorization"), r.Header.Get("Content-Type"), string(b), r.Header}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, c
}

var msg = Message{IdempotencyKey: "reminder/j/s/u#0", UserID: "u", To: "+919800000000", Body: "Finish your profile"}

func TestSendGridRequest(t *testing.T) {
	srv, c := server(t, http.StatusAccepted)
	s := &SendGrid{APIKey: "SG.key", FromEmail: "hi@example.com", BaseURL: srv.URL}
	m := msg
	m.To = "user@example.com"
	if err := s.Send(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	if c.path != "/v3/mail/send" || c.auth != "Bearer SG.key" {
		t.Fatalf("got %s %s", c.path, c.auth)
	}
	var body map[string]any
	_ = json.Unmarshal([]byte(c.body), &body)
	p := body["personalizations"].([]any)[0].(map[string]any)
	if p["to"].([]any)[0].(map[string]any)["email"] != "user@example.com" {
		t.Fatalf("recipient missing: %s", c.body)
	}
	if p["custom_args"].(map[string]any)["reminder_key"] != m.IdempotencyKey {
		t.Fatalf("reminder key missing: %s", c.body)
	}
}

func TestTwilioRequest(t *testing.T) {
	srv, c := server(t, http.StatusCreated)
	s := &TwilioSMS{AccountSID: "AC123", AuthToken: "tok", From: "+15550100", BaseURL: srv.URL}
	if err := s.Send(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if c.path != "/2010-04-01/Accounts/AC123/Messages.json" {
		t.Fatalf("path %s", c.path)
	}
	if !strings.HasPrefix(c.auth, "Basic ") || c.ctype != "application/x-www-form-urlencoded" {
		t.Fatalf("auth %q ctype %q", c.auth, c.ctype)
	}
	form, _ := url.ParseQuery(c.body)
	if form.Get("To") != msg.To || form.Get("From") != "+15550100" || form.Get("Body") != msg.Body {
		t.Fatalf("form %v", form)
	}
}

func TestInteraktRequest(t *testing.T) {
	srv, c := server(t, http.StatusCreated)
	s := &Interakt{APIKey: "base64key", Template: "reminder_v1", BaseURL: srv.URL}
	if err := s.Send(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if c.path != "/v1/public/message/" || c.auth != "Basic base64key" {
		t.Fatalf("got %s %s", c.path, c.auth)
	}
	var body map[string]any
	_ = json.Unmarshal([]byte(c.body), &body)
	if body["countryCode"] != "+91" || body["phoneNumber"] != "9800000000" || body["type"] != "Template" {
		t.Fatalf("body %s", c.body)
	}
	tpl := body["template"].(map[string]any)
	if tpl["name"] != "reminder_v1" || tpl["bodyValues"].([]any)[0] != msg.Body {
		t.Fatalf("template %v", tpl)
	}
}

func TestVoiceWebhookRequest(t *testing.T) {
	srv, c := server(t, http.StatusOK)
	s := &VoiceWebhook{URL: srv.URL + "/calls", APIKey: "vk", AgentID: "agent_1"}
	if err := s.Send(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if c.path != "/calls" || c.auth != "Bearer vk" || c.header.Get("Idempotency-Key") != msg.IdempotencyKey {
		t.Fatalf("got %s %s %v", c.path, c.auth, c.header)
	}
	if !strings.Contains(c.body, `"agent_id":"agent_1"`) || !strings.Contains(c.body, `"script":"Finish your profile"`) {
		t.Fatalf("body %s", c.body)
	}
}

func TestStatusMapping(t *testing.T) {
	for status, want := range map[int]error{
		http.StatusTooManyRequests: ErrTransient,
		http.StatusBadGateway:      ErrTransient,
		http.StatusUnauthorized:    ErrPermanent,
		http.StatusBadRequest:      ErrPermanent,
	} {
		srv, _ := server(t, status)
		err := (&TwilioSMS{AccountSID: "AC", BaseURL: srv.URL}).Send(context.Background(), msg)
		if !errors.Is(err, want) {
			t.Errorf("HTTP %d: got %v, want %v", status, err, want)
		}
	}
	// Unreachable host is transient.
	err := (&VoiceWebhook{URL: "http://127.0.0.1:1/none"}).Send(context.Background(), msg)
	if !errors.Is(err, ErrTransient) {
		t.Errorf("network error: got %v", err)
	}
}

func TestSplitE164(t *testing.T) {
	for in, want := range map[string][2]string{
		"+919800000000": {"+91", "9800000000"},
		"+14155550100":  {"+1", "4155550100"},
		"+447700900123": {"+44", "7700900123"},
		"+971501234567": {"+971", "501234567"},
	} {
		cc, n := splitE164(in)
		if cc != want[0] || n != want[1] {
			t.Errorf("%s: got %s %s", in, cc, n)
		}
	}
}

func TestFromEnv(t *testing.T) {
	env := map[string]string{"SENDGRID_API_KEY": "k", "SENDGRID_FROM_EMAIL": "a@b.c"}
	r, err := FromEnv(func(k string) string { return env[k] }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := r[reminder.Email].(*SendGrid); !ok {
		t.Errorf("email should use SendGrid, got %T", r[reminder.Email])
	}
	for _, ch := range []reminder.Channel{reminder.SMS, reminder.WhatsApp, reminder.Voice} {
		if _, ok := r[ch].(*Fake); !ok {
			t.Errorf("%s should use the mock, got %T", ch, r[ch])
		}
	}

	env = map[string]string{"TWILIO_ACCOUNT_SID": "AC"} // half-configured
	if _, err := FromEnv(func(k string) string { return env[k] }, nil); err == nil ||
		!strings.Contains(err.Error(), "TWILIO_AUTH_TOKEN") {
		t.Fatalf("expected a missing-key error, got %v", err)
	}
}
