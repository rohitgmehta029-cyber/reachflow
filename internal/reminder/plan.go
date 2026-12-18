package reminder

import "time"

// Step is one scheduled reminder.
type Step struct {
	Index    int       `json:"index"`
	Channel  Channel   `json:"channel"`
	Due      time.Time `json:"due"`
	SendAt   time.Time `json:"send_at"`
	Deferred bool      `json:"deferred_for_quiet_hours"`
}

// Plan lists the reminders a task entered at start would produce if the user
// never completes it. The workflow computes the same times one step at a
// time, so the plan is also what tests and the demo assert against.
func Plan(p Policy, start time.Time, loc *time.Location) []Step {
	steps := make([]Step, 0, p.MaxReminders)
	var prev time.Time
	for i := 0; i < p.MaxReminders; i++ {
		due, at := p.Next(start, prev, i, loc)
		prev = at
		steps = append(steps, Step{
			Index:    i,
			Channel:  p.ChannelFor(i),
			Due:      due,
			SendAt:   at,
			Deferred: !at.Equal(due),
		})
	}
	return steps
}
