package web

import (
	"testing"
	"time"

	"github.com/robfig/cron/v3"
)

// A forward jump leaves entries overdue too, but cron wakes for them by itself. A restart there
// recomputes Next and drops a @daily run the jump passed, such as the monthly traffic reset.
func TestCronClockGuardLeavesForwardJumpToCron(t *testing.T) {
	c := cron.New(cron.WithLocation(time.UTC), cron.WithSeconds())
	c.Schedule(&steppedSchedule{first: 2 * time.Hour, after: 24 * time.Hour}, cron.FuncJob(func() {}))
	c.Start()
	defer func() { <-c.Stop().Done() }()
	guard := &cronClockGuard{cron: c, threshold: cronClockBackwardThreshold}

	now := time.Now()
	before := clockSample{mono: now, wall: now.Round(0)}
	jumped := clockSample{mono: now.Add(5 * time.Second), wall: before.wall.Add(3*time.Hour + 5*time.Second)}
	if got := guard.stall(before, jumped); got > guard.threshold {
		t.Fatalf("stall across a 3h forward jump = %v, want cron left running", got)
	}

	settled := clockSample{mono: jumped.mono.Add(5 * time.Second), wall: jumped.wall.Add(5 * time.Second)}
	if got := guard.stall(jumped, settled); got < time.Hour {
		t.Fatalf("stall with an entry still overdue a check later = %v, want at least 1h", got)
	}
}
