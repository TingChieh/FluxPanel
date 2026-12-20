package replica

import (
	"context"
	"errors"
	"testing"
)

type recordedCore struct {
	stops, starts int
	stopErr       error
}

func (c *recordedCore) StopCore(context.Context) error {
	c.stops++
	return c.stopErr
}

func (c *recordedCore) StartCore(context.Context) error {
	c.starts++
	return nil
}

func TestTeardownRestartsImmediatelyWithFlagOn(t *testing.T) {
	core := &recordedCore{}
	teardown, err := NewTeardown(true, core)
	if err != nil {
		t.Fatal(err)
	}
	if deadline := teardown.Withdraw("i9/c7", 1000); deadline != 1000 {
		t.Fatalf("immediate restart deadline %d, want 1000", deadline)
	}
	restarted, err := teardown.Run(context.Background(), 1000)
	if err != nil || !restarted || core.stops != 1 || core.starts != 1 {
		t.Fatalf("immediate restart did not happen: %v %v %+v", restarted, err, core)
	}
	if restarted, err = teardown.Run(context.Background(), 2000); restarted || err != nil {
		t.Fatalf("a settled teardown restarted again: %v %v", restarted, err)
	}
}

func TestTeardownCoalescesToEarliestDeadlineAndNeverPostpones(t *testing.T) {
	core := &recordedCore{}
	teardown, err := NewTeardown(false, core)
	if err != nil {
		t.Fatal(err)
	}
	first := teardown.Withdraw("i9/c7", 1000)
	second := teardown.Withdraw("i9/c8", 5000)
	if first != 31000 || second != 35000 {
		t.Fatalf("coalesced deadlines %d and %d, want 31000 and 35000", first, second)
	}
	// A later edit on the same link never postpones the outstanding deadline.
	if again := teardown.Withdraw("i9/c7", 20000); again != first {
		t.Fatalf("deadline moved from %d to %d", first, again)
	}
	if restarted, err := teardown.Run(context.Background(), 30999); restarted || err != nil || core.stops != 0 {
		t.Fatalf("restarted before its deadline: %v %v %+v", restarted, err, core)
	}
	if restarted, err := teardown.Run(context.Background(), 31000); !restarted || err != nil || core.stops != 1 {
		t.Fatalf("restart missed its deadline: %v %v %+v", restarted, err, core)
	}
}

func TestTeardownReportsUnconfirmedDenial(t *testing.T) {
	core := &recordedCore{stopErr: errors.New("kill failed")}
	teardown, err := NewTeardown(true, core)
	if err != nil {
		t.Fatal(err)
	}
	teardown.Withdraw("i9/c7", 1000)
	if _, err = teardown.Run(context.Background(), 1000); !errors.Is(err, ErrUnconfirmedDenial) {
		t.Fatalf("failed kill reported %v", err)
	}
	if !teardown.Failed() {
		t.Fatal("unconfirmed denial was not latched")
	}
	if restarted, err := teardown.Run(context.Background(), 5000); restarted || err != nil {
		t.Fatalf("a failed denial retried silently: %v %v", restarted, err)
	}
	if core.starts != 0 {
		t.Fatalf("core restarted after a failed kill: %+v", core)
	}
}

type blockingCore struct {
	recordedCore
	stopped, release chan struct{}
}

func (c *blockingCore) StopCore(context.Context) error {
	c.stops++
	if c.stops == 1 {
		close(c.stopped)
		<-c.release
	}
	return nil
}

func TestTeardownRetainsWithdrawalDuringRestart(t *testing.T) {
	core := &blockingCore{stopped: make(chan struct{}), release: make(chan struct{})}
	d, err := NewTeardown(true, core)
	if err != nil {
		t.Fatal(err)
	}
	d.Withdraw("first", 1000)
	result := make(chan error, 1)
	go func() { _, err := d.Run(t.Context(), 1000); result <- err }()
	<-core.stopped
	d.Withdraw("next", 1001)
	close(core.release)
	if err = <-result; err != nil {
		t.Fatal(err)
	}
	if ok, err := d.Run(t.Context(), 1001); err != nil || !ok || core.stops != 2 || core.starts != 2 {
		t.Fatalf("lost second withdrawal: %+v %v", core, err)
	}
}
