package nudge

import (
	"testing"
	"time"
)

func TestLoadShippedPolicies(t *testing.T) {
	p, err := LoadPolicies("../../config/policies.json")
	if err != nil {
		t.Fatal(err)
	}
	if got := p.For("onboarding", "verify_email").FirstDelay; got != 15*time.Minute {
		t.Fatalf("verify_email first delay %v", got)
	}
	if got := p.For("unknown", "stage").MaxNudges; got != 4 {
		t.Fatalf("fallback should be default, got max_nudges %d", got)
	}
	if !p.For("checkout", "payment_pending").Channels[2].Valid() {
		t.Fatal("voice should be a valid channel")
	}
}

func TestParsePoliciesRejectsBadEntries(t *testing.T) {
	for _, raw := range []string{
		`{"default":{"first_delay":"soon","interval":"1h","max_nudges":1,"max_send_attempts":1,"channels":["sms"]}}`,
		`{"default":{"first_delay":"1h","interval":"1h","max_nudges":0,"max_send_attempts":1,"channels":["sms"]}}`,
		`{"default":{"first_delay":"1h","interval":"1h","max_nudges":1,"max_send_attempts":1,"channels":["telegram"]}}`,
	} {
		if _, err := ParsePolicies([]byte(raw)); err == nil {
			t.Errorf("expected error for %s", raw)
		}
	}
}
