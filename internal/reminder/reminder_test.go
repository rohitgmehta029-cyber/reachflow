package reminder

import (
	"testing"
	"time"
)

func mustLoc(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

func TestQuietHoursWrapMidnight(t *testing.T) {
	p := DefaultPolicy() // 21:00 to 09:00
	loc := mustLoc(t, "Asia/Kolkata")
	cases := []struct {
		hour  int
		quiet bool
	}{{8, true}, {9, false}, {20, false}, {21, true}, {23, true}, {0, true}}
	for _, c := range cases {
		at := time.Date(2026, 3, 2, c.hour, 30, 0, 0, loc)
		if got := p.InQuietHours(at, loc); got != c.quiet {
			t.Errorf("%02d:30 quiet=%v, want %v", c.hour, got, c.quiet)
		}
	}
}

func TestNextAllowedDefersToMorning(t *testing.T) {
	p := DefaultPolicy()
	loc := mustLoc(t, "America/New_York")
	late := time.Date(2026, 3, 2, 22, 15, 0, 0, loc)
	got := p.NextAllowed(late, loc)
	want := time.Date(2026, 3, 3, 9, 0, 0, 0, loc)
	if !got.Equal(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	early := time.Date(2026, 3, 3, 6, 0, 0, 0, loc)
	if got := p.NextAllowed(early, loc); !got.Equal(want) {
		t.Fatalf("early: got %v, want %v", got, want)
	}
	ok := time.Date(2026, 3, 3, 14, 0, 0, 0, loc)
	if got := p.NextAllowed(ok, loc); !got.Equal(ok) {
		t.Fatalf("daytime should not move: %v", got)
	}
}

func TestQuietHoursDisabledWhenEqual(t *testing.T) {
	p := DefaultPolicy()
	p.QuietStart, p.QuietEnd = 0, 0
	if p.InQuietHours(time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC), time.UTC) {
		t.Fatal("equal start and end should disable quiet hours")
	}
}

func TestPlanRotatesChannelsAndCaps(t *testing.T) {
	p := DefaultPolicy()
	loc := time.UTC
	start := time.Date(2026, 3, 2, 19, 30, 0, 0, loc) // first due 20:30, fine
	steps := Plan(p, start, loc)
	if len(steps) != p.MaxReminders {
		t.Fatalf("got %d steps, want %d", len(steps), p.MaxReminders)
	}
	wantCh := []Channel{WhatsApp, Email, SMS, WhatsApp}
	for i, s := range steps {
		if s.Channel != wantCh[i] {
			t.Errorf("step %d channel %s, want %s", i, s.Channel, wantCh[i])
		}
	}
	if steps[0].Deferred {
		t.Error("20:30 is outside quiet hours")
	}
	// Step 1 is due 20:30 next day, still fine; tighten the window to check deferral.
	p.QuietStart = 20
	steps = Plan(p, start, loc)
	if !steps[0].Deferred || steps[0].SendAt.Hour() != 9 {
		t.Fatalf("expected deferral to 09:00, got %+v", steps[0])
	}
}

func TestValidate(t *testing.T) {
	if err := DefaultPolicy().Validate(); err != nil {
		t.Fatalf("default policy invalid: %v", err)
	}
	bad := Policy{Interval: 0, MaxReminders: 0, Channels: []Channel{"pigeon"}, QuietStart: 30}
	if err := bad.Validate(); err == nil {
		t.Fatal("expected errors")
	}
}

func TestPriorityKeys(t *testing.T) {
	if !(High.Key() < Normal.Key() && Normal.Key() < Low.Key()) {
		t.Fatal("high must sort before normal before low")
	}
	if Priority("").Key() != Normal.Key() {
		t.Fatal("unknown priority should be normal")
	}
}

func TestNoBunchingAfterQuietHours(t *testing.T) {
	p := Policy{FirstDelay: 30 * time.Minute, Interval: 4 * time.Hour, MaxReminders: 4,
		MaxSendAttempts: 1, Channels: []Channel{SMS}, QuietStart: 21, QuietEnd: 9}
	loc := mustLoc(t, "Asia/Kolkata")
	steps := Plan(p, time.Date(2026, 3, 2, 20, 15, 0, 0, loc), loc)
	for i := 1; i < len(steps); i++ {
		if gap := steps[i].SendAt.Sub(steps[i-1].SendAt); gap < p.Interval {
			t.Fatalf("reminders %d and %d only %v apart", i-1, i, gap)
		}
	}
	if got := steps[1].SendAt.In(loc).Format("15:04"); got != "09:00" {
		t.Fatalf("second reminder at %s, want 09:00", got)
	}
	if got := steps[2].SendAt.In(loc).Format("15:04"); got != "13:00" {
		t.Fatalf("third reminder at %s, want 13:00", got)
	}
}
