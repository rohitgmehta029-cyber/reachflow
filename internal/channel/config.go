package channel

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/rohitgmehta029-cyber/reachflow/internal/reminder"
)

// FromEnv builds a Router from environment variables. Each channel uses its
// real provider when that provider's required keys are all set, and the
// logging fake otherwise, so the project runs with no keys at all.
//
// getenv is os.Getenv in production and a map lookup in tests.
func FromEnv(getenv func(string) string, log *slog.Logger) (Router, error) {
	if log == nil {
		log = slog.Default()
	}
	r := Router{}
	for _, p := range providers {
		set, missing := 0, []string{}
		for _, k := range p.required {
			if getenv(k) != "" {
				set++
			} else {
				missing = append(missing, k)
			}
		}
		switch {
		case set == len(p.required):
			r[p.channel] = p.build(getenv)
			log.Info("channel enabled", "channel", p.channel, "provider", p.name)
		case set == 0:
			r[p.channel] = NewFake(p.channel, log)
			log.Info("channel using mock sender", "channel", p.channel, "enable_with", strings.Join(p.required, ", "))
		default:
			// Half-configured is almost always a mistake; fail loudly.
			return nil, fmt.Errorf("%s: missing %s", p.name, strings.Join(missing, ", "))
		}
	}
	return r, nil
}

type provider struct {
	channel  reminder.Channel
	name     string
	required []string
	build    func(func(string) string) Sender
}

// providers is the one place to register an adapter. To add one, write a
// type with a Send method and add an entry here.
var providers = []provider{
	{reminder.Email, "sendgrid", []string{"SENDGRID_API_KEY", "SENDGRID_FROM_EMAIL"},
		func(g func(string) string) Sender {
			return &SendGrid{APIKey: g("SENDGRID_API_KEY"), FromEmail: g("SENDGRID_FROM_EMAIL"), FromName: g("SENDGRID_FROM_NAME")}
		}},
	{reminder.SMS, "twilio", []string{"TWILIO_ACCOUNT_SID", "TWILIO_AUTH_TOKEN", "TWILIO_FROM_NUMBER"},
		func(g func(string) string) Sender {
			return &TwilioSMS{AccountSID: g("TWILIO_ACCOUNT_SID"), AuthToken: g("TWILIO_AUTH_TOKEN"), From: g("TWILIO_FROM_NUMBER")}
		}},
	{reminder.WhatsApp, "interakt", []string{"INTERAKT_API_KEY", "INTERAKT_TEMPLATE_NAME"},
		func(g func(string) string) Sender {
			return &Interakt{APIKey: g("INTERAKT_API_KEY"), Template: g("INTERAKT_TEMPLATE_NAME"), Language: g("INTERAKT_TEMPLATE_LANG")}
		}},
	{reminder.Voice, "voice-webhook", []string{"VOICE_WEBHOOK_URL"},
		func(g func(string) string) Sender {
			return &VoiceWebhook{URL: g("VOICE_WEBHOOK_URL"), APIKey: g("VOICE_API_KEY"), AgentID: g("VOICE_AGENT_ID")}
		}},
}
