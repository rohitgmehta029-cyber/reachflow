// Package reminder holds the pure scheduling rules shared by the Temporal
// workflow and the hosted demo: quiet hours, spacing, caps and channel order.
// Nothing here touches the network or the clock, so it is trivially testable
// and safe to call from deterministic workflow code.
package reminder

import (
	"errors"
	"fmt"
	"time"
)

// Channel is a delivery route for a reminder.
type Channel string

const (
	Email    Channel = "email"
	SMS      Channel = "sms"
	WhatsApp Channel = "whatsapp"
	Voice    Channel = "voice" // an automated (AI) phone call
)

// Valid reports whether c is a known channel.
func (c Channel) Valid() bool {
	switch c {
	case Email, SMS, WhatsApp, Voice:
		return true
	}
	return false
}

// Priority orders work when the system is busy. It maps onto Temporal's
// priority keys, where a lower key runs first.
type Priority string

const (
	High   Priority = "high"
	Normal Priority = "normal"
	Low    Priority = "low"
)

// Key returns the Temporal priority key (1 = most urgent).
func (p Priority) Key() int {
	switch p {
	case High:
		return 1
	case Low:
		return 5
	default:
		return 3
	}
}

// Policy describes how a single flow task is reminded.
type Policy struct {
	// FirstDelay is how long after the user enters the task the first reminder
	// is due. Interval is the gap between later reminders.
	FirstDelay time.Duration `json:"first_delay"`
	Interval   time.Duration `json:"interval"`
	// MaxReminders caps how many reminders one task can produce.
	MaxReminders int `json:"max_reminders"`
	// MaxSendAttempts caps delivery retries for one reminder on one channel.
	MaxSendAttempts int32 `json:"max_send_attempts"`
	// Channels are tried in rotation: reminder i goes to Channels[i%len].
	Channels []Channel `json:"channels"`
	// QuietStart and QuietEnd are local hours (0-23). Nothing is sent in
	// [QuietStart, QuietEnd). The window may wrap midnight, e.g. 21 to 9.
	// Equal values disable quiet hours.
	QuietStart int `json:"quiet_start"`
	QuietEnd   int `json:"quiet_end"`
}

// DefaultPolicy is a sensible starting point: a reminder after an hour, then
// one a day, at most four, never between 9 PM and 9 AM.
func DefaultPolicy() Policy {
	return Policy{
		FirstDelay:      time.Hour,
		Interval:        24 * time.Hour,
		MaxReminders:    4,
		MaxSendAttempts: 3,
		Channels:        []Channel{WhatsApp, Email, SMS},
		QuietStart:      21,
		QuietEnd:        9,
	}
}

// Validate checks that a policy can be scheduled.
func (p Policy) Validate() error {
	var errs []error
	if p.FirstDelay < 0 || p.Interval <= 0 {
		errs = append(errs, errors.New("first_delay must be >= 0 and interval > 0"))
	}
	if p.MaxReminders < 1 || p.MaxReminders > 20 {
		errs = append(errs, errors.New("max_reminders must be between 1 and 20"))
	}
	if p.MaxSendAttempts < 1 || p.MaxSendAttempts > 10 {
		errs = append(errs, errors.New("max_send_attempts must be between 1 and 10"))
	}
	if len(p.Channels) == 0 {
		errs = append(errs, errors.New("at least one channel is required"))
	}
	for _, c := range p.Channels {
		if !c.Valid() {
			errs = append(errs, fmt.Errorf("unknown channel %q", c))
		}
	}
	if p.QuietStart < 0 || p.QuietStart > 23 || p.QuietEnd < 0 || p.QuietEnd > 23 {
		errs = append(errs, errors.New("quiet hours must be between 0 and 23"))
	}
	return errors.Join(errs...)
}

// ChannelFor returns the channel for the i-th reminder (0-based).
func (p Policy) ChannelFor(i int) Channel {
	return p.Channels[i%len(p.Channels)]
}

// Next returns when the i-th reminder (0-based) is nominally due and when it may
// actually be sent. The first is due FirstDelay after start; each later one is
// due Interval after the previous reminder's send time, not after its nominal
// due time. That keeps reminders spaced out after quiet hours instead of letting
// several that fell overnight all go out at the same morning minute.
func (p Policy) Next(start, prevSend time.Time, i int, loc *time.Location) (due, sendAt time.Time) {
	if i == 0 {
		due = start.Add(p.FirstDelay)
	} else {
		due = prevSend.Add(p.Interval)
	}
	return due, p.NextAllowed(due, loc)
}

// InQuietHours reports whether t falls in the quiet window in loc.
func (p Policy) InQuietHours(t time.Time, loc *time.Location) bool {
	if p.QuietStart == p.QuietEnd {
		return false
	}
	h := t.In(loc).Hour()
	if p.QuietStart < p.QuietEnd {
		return h >= p.QuietStart && h < p.QuietEnd
	}
	return h >= p.QuietStart || h < p.QuietEnd // wraps midnight
}

// NextAllowed returns t if it is outside quiet hours, otherwise the moment
// quiet hours end in loc. Deferring, rather than dropping, keeps the reminder
// count predictable.
func (p Policy) NextAllowed(t time.Time, loc *time.Location) time.Time {
	if !p.InQuietHours(t, loc) {
		return t
	}
	local := t.In(loc)
	end := time.Date(local.Year(), local.Month(), local.Day(), p.QuietEnd, 0, 0, 0, loc)
	if !end.After(local) {
		end = end.AddDate(0, 0, 1)
	}
	return end
}
