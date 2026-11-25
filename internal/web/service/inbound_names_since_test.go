package service

import (
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/xray"
)

// The switch time must be the first core start under per-inbound names and survive every
// later restart: moving it forward would decode bare pre-upgrade log lines after a restart.
func TestEnsureInboundNamesSinceKeepsTheFirstStart(t *testing.T) {
	setupSettingTestDB(t)
	t.Cleanup(func() { xray.SetInboundNamesSince(time.Unix(0, 0)) })
	s := &SettingService{}
	first := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	switchedLine := first.Add(time.Minute)
	issued := xray.InboundIdentity("team", "inbound-1")

	for _, at := range []time.Time{first, first.Add(48 * time.Hour)} {
		if err := s.EnsureInboundNamesSince(at); err != nil {
			t.Fatalf("EnsureInboundNamesSince(%v): %v", at, err)
		}
		if email, _ := xray.SplitLoggedInboundIdentity(issued, switchedLine); email != "team" {
			t.Fatalf("after a start at %v, a line from %v decodes to %q; want \"team\" (switch kept at %v)", at, switchedLine, email, first)
		}
	}
	// A fresh process reads the stored time back rather than taking its own start.
	xray.SetInboundNamesSince(time.Unix(0, 0))
	if err := s.EnsureInboundNamesSince(first.Add(72 * time.Hour)); err != nil {
		t.Fatal(err)
	}
	if email, _ := xray.SplitLoggedInboundIdentity(issued, switchedLine); email != "team" {
		t.Fatalf("after a restart the stored switch was lost: %q", email)
	}
}
