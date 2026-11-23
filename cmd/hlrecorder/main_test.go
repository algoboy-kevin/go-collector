package main

import (
	"testing"
	"time"
)

func TestParseStartAtAcceptsEmptyAsNow(t *testing.T) {
	for _, s := range []string{"", "   ", "\t"} {
		got, err := parseStartAt(s)
		if err != nil {
			t.Errorf("parseStartAt(%q) error = %v, want nil", s, err)
		}
		if !got.IsZero() {
			t.Errorf("parseStartAt(%q) = %v, want the zero time", s, got)
		}
	}
}

func TestParseStartAtAcceptsAUTCMidnight(t *testing.T) {
	got, err := parseStartAt("2026-10-11T00:00:00Z")
	if err != nil {
		t.Fatalf("parseStartAt: %v", err)
	}
	want := time.Date(2026, 10, 11, 0, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if name, offset := got.Zone(); offset != 0 {
		t.Errorf("zone = %s%+d, want UTC", name, offset)
	}
}

func TestParseStartAtRejectsANonUTCInstant(t *testing.T) {
	// The case this guards: 07:00+07:00 IS 00:00Z, so it would look like a midnight start to
	// the operator who typed it while producing buckets and day boundaries they did not expect.
	if _, err := parseStartAt("2026-10-11T07:00:00+07:00"); err == nil {
		t.Error("an offset instant should be rejected, not silently converted")
	}
}

func TestParseStartAtRejectsGarbage(t *testing.T) {
	for _, s := range []string{
		"nonsense",
		"2026-10-11",          // a date is not an instant
		"2026-10-11 00:00:00", // space separator is not RFC3339
		"2026-10-11T00:00:00", // no zone
	} {
		if _, err := parseStartAt(s); err == nil {
			t.Errorf("parseStartAt(%q) should have failed", s)
		}
	}
}

func TestStartWaitDialsExactlyAtTheBoundary(t *testing.T) {
	midnight := time.Date(2026, 10, 11, 0, 0, 0, 0, time.UTC)

	// Deployed an hour early: wait exactly an hour, so the dial lands on the boundary.
	now := midnight.Add(-time.Hour)
	if got, want := startWait(midnight, now), time.Hour; got != want {
		t.Errorf("startWait = %v, want %v", got, want)
	}
	if connectAt := now.Add(startWait(midnight, now)); !connectAt.Equal(midnight) {
		t.Errorf("connectAt = %v, want the boundary %v", connectAt, midnight)
	}

	// Pinned deliberately. A non-zero lead dials early and writes frames into the PREVIOUS
	// hour's bucket, i.e. a stray partial file belonging to the previous day — the exact
	// artefact -start-at exists to remove. Changing it should mean changing this test.
	if startLead != 0 {
		t.Errorf("startLead = %v; a pre-roll breaks day-aligned buckets", startLead)
	}
}

func TestStartWaitStartsNowWhenTheInstantHasPassed(t *testing.T) {
	midnight := time.Date(2026, 10, 11, 0, 0, 0, 0, time.UTC)
	for _, now := range []time.Time{
		midnight.Add(time.Hour),   // deployed late: record, do not refuse
		midnight,                  // exactly on the boundary
		midnight.Add(time.Second), // any distance past it
	} {
		if got := startWait(midnight, now); got > 0 {
			t.Errorf("startWait(now=%v) = %v, want <= 0 (dial immediately)", now, got)
		}
	}

	// A hair before the boundary still waits. Precision is the timer's job: a rounding
	// shortcut here would dial early and put frames in the previous day's bucket.
	if got := startWait(midnight, midnight.Add(-time.Millisecond)); got != time.Millisecond {
		t.Errorf("startWait(1ms early) = %v, want 1ms", got)
	}
}

func TestStartWaitWithNoRequestedStartIsZero(t *testing.T) {
	// An empty -start-at parses to the zero time; startWait must not then wait ~2000 years.
	now := time.Now()
	if got := startWait(time.Time{}, now); got > 0 {
		t.Errorf("startWait(zero) = %v, want <= 0", got)
	}
}

func TestStartAtLabelReadsAsNowWhenUnset(t *testing.T) {
	if got := startAtLabel(""); got != "now" {
		t.Errorf("startAtLabel(\"\") = %q, want \"now\"", got)
	}
	if got := startAtLabel("  "); got != "now" {
		t.Errorf("startAtLabel(\"  \") = %q, want \"now\"", got)
	}
	if got := startAtLabel("2026-10-11T00:00:00Z"); got != "2026-10-11T00:00:00Z" {
		t.Errorf("startAtLabel passthrough = %q", got)
	}
}

func TestSevenDaysFromAUTCMidnightEndsOnAUTCMidnight(t *testing.T) {
	// The property the -start-at flag exists for: a whole-day capture needs no partial buckets
	// at either end, so every file is a complete hour and every day is 24 of them.
	start := time.Date(2026, 10, 11, 0, 0, 0, 0, time.UTC)
	end := start.Add(7 * 24 * time.Hour)
	if end.UTC().Format("15:04:05") != "00:00:00" {
		t.Errorf("7 days from a UTC midnight ended at %s", end.UTC().Format(time.RFC3339))
	}
	if end.Sub(start) != 168*time.Hour {
		t.Errorf("span = %v, want 168h", end.Sub(start))
	}
}
