package nudge

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// fileEntry is a Policy as written in config/policies.json, with durations
// as strings such as "15m" or "24h".
type fileEntry struct {
	FirstDelay      string    `json:"first_delay"`
	Interval        string    `json:"interval"`
	MaxNudges       int       `json:"max_nudges"`
	MaxSendAttempts int32     `json:"max_send_attempts"`
	Channels        []Channel `json:"channels"`
	QuietStart      int       `json:"quiet_start"`
	QuietEnd        int       `json:"quiet_end"`
}

// Policies maps "journey/stage" to a policy, with "default" as the fallback.
type Policies map[string]Policy

// For returns the policy for a journey stage.
func (p Policies) For(journey, stage string) Policy {
	if pol, ok := p[journey+"/"+stage]; ok {
		return pol
	}
	if pol, ok := p["default"]; ok {
		return pol
	}
	return DefaultPolicy()
}

// LoadPolicies reads and validates a policies file.
func LoadPolicies(path string) (Policies, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParsePolicies(b)
}

// ParsePolicies parses and validates policies JSON.
func ParsePolicies(b []byte) (Policies, error) {
	var raw map[string]fileEntry
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, fmt.Errorf("policies: %w", err)
	}
	out := Policies{}
	for key, e := range raw {
		first, err := time.ParseDuration(e.FirstDelay)
		if err != nil {
			return nil, fmt.Errorf("policies %q: first_delay: %w", key, err)
		}
		interval, err := time.ParseDuration(e.Interval)
		if err != nil {
			return nil, fmt.Errorf("policies %q: interval: %w", key, err)
		}
		p := Policy{
			FirstDelay: first, Interval: interval,
			MaxNudges: e.MaxNudges, MaxSendAttempts: e.MaxSendAttempts,
			Channels: e.Channels, QuietStart: e.QuietStart, QuietEnd: e.QuietEnd,
		}
		if err := p.Validate(); err != nil {
			return nil, fmt.Errorf("policies %q: %w", key, err)
		}
		out[key] = p
	}
	return out, nil
}
