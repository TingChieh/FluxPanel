package service

import (
	"errors"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/xray"
)

// The switch must be the first core start that actually ran under per-inbound names, kept to
// the nanosecond and across restarts; a failed start must leave no switch behind.
func TestStartCoreWithInboundNamesSince(t *testing.T) {
	setupSettingTestDB(t)
	t.Cleanup(func() { xray.SetInboundNamesSince(time.Time{}) })
	xray.SetInboundNamesSince(time.Time{})
	s := &SettingService{}
	issued := xray.InboundIdentity("team", "inbound-1")
	decoded := func(at time.Time) string {
		email, _ := xray.SplitLoggedInboundIdentity(issued, at)
		return email
	}
	failedAt := time.Date(2026, 11, 25, 11, 0, 0, 0, time.UTC)
	firstAt := time.Date(2026, 11, 25, 12, 0, 0, 800_000_000, time.UTC)

	errStart := errors.New("bind: address already in use")
	if err := s.StartCoreWithInboundNamesSince(failedAt, func() error { return errStart }); !errors.Is(err, errStart) {
		t.Fatalf("failed start returned %v, want the start error", err)
	}
	if !xray.InboundNamesSince().IsZero() {
		t.Fatalf("a failed start left the switch at %v", xray.InboundNamesSince())
	}
	if _, err := s.getSetting(inboundNamesSinceKey); err == nil {
		t.Fatal("a failed start persisted a switch")
	}

	started := false
	if err := s.StartCoreWithInboundNamesSince(firstAt, func() error {
		started = true
		if decoded(firstAt.Add(time.Millisecond)) != "team" {
			t.Error("the switch was not in effect while the core started")
		}
		return nil
	}); err != nil || !started {
		t.Fatalf("first start: err %v, started %v", err, started)
	}
	if err := s.StartCoreWithInboundNamesSince(firstAt.Add(48*time.Hour), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	// A fresh process must read the stored switch back, sub-second part included.
	xray.SetInboundNamesSince(time.Time{})
	if err := s.StartCoreWithInboundNamesSince(firstAt.Add(72*time.Hour), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := decoded(firstAt.Add(-500 * time.Millisecond)); got != issued {
		t.Fatalf("a line 500ms before the stored switch decoded to %q, want %q kept whole", got, issued)
	}
	if got := decoded(firstAt.Add(500 * time.Millisecond)); got != "team" {
		t.Fatalf("a line 500ms after the stored switch decoded to %q, want \"team\"", got)
	}
}
