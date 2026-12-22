package service

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
)

const (
	dispatchTickMS = 5000
	rpcTimeoutMS   = 10000
)

// slowNode charges every request its cost on the simulated clock. A request that
// would outlive the pass or its own timeout never reaches the node.
type slowNode struct {
	*storeRPC
	t       *testing.T
	d       *RenewalDispatcher
	store   *replica.Store
	applyMS func(inbound string) int64
	// leaseMS is the cost of one lease or snapshot request.
	leaseMS  int64
	deadline int64
	// turns lists the applies that ran to an answer or to their own timeout.
	turns []string
	cut   int
}

// passContext ends with the pass on the simulated clock.
type passContext struct {
	context.Context
	n *slowNode
}

func (c passContext) Err() error {
	if c.n.now >= c.n.deadline {
		return context.DeadlineExceeded
	}
	return nil
}

func (c passContext) Deadline() (time.Time, bool) { return time.UnixMilli(c.n.deadline), true }

func newSlowNode(t *testing.T, applyMS, leaseMS int64) *slowNode {
	t.Helper()
	d, r, store := dispatchFixture(t)
	return &slowNode{storeRPC: r, t: t, d: d, store: store, leaseMS: leaseMS, applyMS: func(string) int64 { return applyMS }}
}

func (n *slowNode) spend(cost int64) error {
	if n.now+min(cost, rpcTimeoutMS) > n.deadline {
		n.now = n.deadline
		return context.DeadlineExceeded
	}
	n.now += min(cost, rpcTimeoutMS)
	if cost > rpcTimeoutMS {
		return context.DeadlineExceeded
	}
	return nil
}

func (n *slowNode) LifecycleApply(ctx context.Context, a lc.LifecycleApply) (lc.LifecycleSnapshot, error) {
	if err := n.spend(n.applyMS(a.Lifecycle.InboundID)); err != nil {
		if n.now >= n.deadline {
			n.cut++
		} else {
			n.turns = append(n.turns, a.Lifecycle.InboundID)
		}
		return lc.LifecycleSnapshot{}, err
	}
	n.turns = append(n.turns, a.Lifecycle.InboundID)
	return n.storeRPC.LifecycleApply(ctx, a)
}

func (n *slowNode) LifecycleSnapshot(ctx context.Context, p lc.LifecyclePeer, next string) (lc.LifecycleSnapshot, error) {
	if err := n.spend(n.leaseMS); err != nil {
		return lc.LifecycleSnapshot{}, err
	}
	return n.storeRPC.LifecycleSnapshot(ctx, p, next)
}

// A lease that lapsed before its successor arrives is a cut-off client.
func (n *slowNode) LifecycleLease(_ context.Context, l lc.LifecycleLease) (lc.LifecycleLease, error) {
	if err := n.spend(n.leaseMS); err != nil {
		return lc.LifecycleLease{}, err
	}
	n.expectAllLeased()
	return n.storeRPC.LifecycleLease(context.Background(), l)
}

func (n *slowNode) expectAllLeased() {
	n.t.Helper()
	expired, err := n.store.Expire(n.now)
	if err != nil {
		n.t.Fatal(err)
	}
	for _, s := range expired {
		n.t.Errorf("%s lost its lease at %ds", s.InboundID, (n.now-1_800_000_001_000)/1000)
	}
}

// run repeats what cron does: a pass starts on a five-second tick, and a tick
// that meets a running pass is lost.
func (n *slowNode) run(passes int, before func(pass int)) {
	n.t.Helper()
	for pass := range passes {
		if before != nil {
			before(pass)
		}
		began := n.now
		n.deadline = began + DispatchPassLimit.Milliseconds()
		_ = n.d.Sync(passContext{n.t.Context(), n}, "B", n)
		n.now = began + ((n.now-began)/dispatchTickMS+1)*dispatchTickMS
	}
}

func (n *slowNode) publish(generation string, inbounds ...string) {
	n.t.Helper()
	for _, id := range inbounds {
		if err := n.d.PublishDesired(desiredInbound(n.t, id, generation, "c-"+id)); err != nil {
			n.t.Fatal(err)
		}
	}
}

func (n *slowNode) expectTurns(want ...string) {
	n.t.Helper()
	if !slices.Equal(n.turns, want) {
		n.t.Fatalf("turns %v, want %v", n.turns, want)
	}
}

// Every row stays pending, so none ever leaves the queue. Three fit in one pass.
func TestDispatchQueueServesEveryRowInTurn(t *testing.T) {
	n := newSlowNode(t, 4000, 100)
	ids := clientIDs("i", 7)
	n.publish("1", ids...)
	n.run(7, nil)
	n.expectTurns(slices.Concat(ids, ids, ids)...)
}

func TestDispatchQueueLetsNoNewcomerIn(t *testing.T) {
	n := newSlowNode(t, 4000, 100)
	n.publish("1", "z1", "z2", "z3", "z4", "z5")
	n.run(3, func(pass int) {
		// Both the name and the fresh retry count would sort before the waiting rows.
		for _, id := range []string{"a", "b", "c"} {
			if pass > 0 {
				n.publish("1", id+fmt.Sprint(pass))
			}
		}
		// A new generation neither loses nor gains a place.
		n.publish(fmt.Sprint(pass+2), "z5")
	})
	n.expectTurns("z1", "z2", "z3", "z4", "z5", "z1", "z2", "z3", "a1")
}

// A row that times out or gets lost pays with its own backoff only, and still
// gets its next turn between rows that stay pending for good.
func TestDispatchQueueKeepsFailingRowsMoving(t *testing.T) {
	n := newSlowNode(t, 3500, 100)
	n.publish("1", "i1", "i2", "i3", "i4", "i5")
	ordinary := n.applyMS
	n.applyMS = func(inbound string) int64 {
		if inbound == "i1" {
			return rpcTimeoutMS + 1
		}
		return ordinary(inbound)
	}
	n.sendApply = func() error {
		if n.turns[len(n.turns)-1] == "i2" {
			return errLost
		}
		return nil
	}
	n.run(12, nil)
	count := map[string]int{}
	for _, id := range n.turns {
		count[id]++
	}
	for _, id := range []string{"i1", "i2", "i3", "i4", "i5"} {
		if count[id] < 3 {
			t.Errorf("%s had %d turns in 12 passes: %v", id, count[id], n.turns)
		}
		failures := 0
		if id == "i1" || id == "i2" {
			failures = count[id]
		}
		if got := countRows(t, "SELECT retry_count FROM desired_inbound WHERE inbound_id=?", id); got != int64(failures) {
			t.Errorf("%s counts %d failures, want %d", id, got, failures)
		}
	}
}

// The node turns slow while a delivery runs, so the pass ends first. That is no
// failure of the row, which must come first in the next pass without backoff.
func TestDispatchQueueKeepsThePlaceOfACutDelivery(t *testing.T) {
	n := newSlowNode(t, 5000, 100)
	n.publish("1", "i1", "i2", "i3")
	n.applyMS = func(inbound string) int64 {
		if inbound == "i2" {
			return 9500
		}
		return 5000
	}
	n.run(1, nil)
	n.expectTurns("i1")
	if n.cut != 1 {
		t.Fatalf("%d deliveries were cut off, the scenario needs i2", n.cut)
	}
	if rows := countRows(t, "SELECT count(*) FROM desired_inbound WHERE retry_count>0 OR retry_at_ms>0"); rows != 0 {
		t.Fatal("the cut delivery backs off")
	}
	n.run(1, nil)
	n.expectTurns("i1", "i2")
}

// Apply and readback of i1 together outlast a whole pass. Once it led one, that
// was its turn: it backs off and lets the next row go.
func TestDispatchQueueCountsALeadThatFillsThePass(t *testing.T) {
	n := newSlowNode(t, 9000, 9000)
	n.publish("1", "i1", "i2")
	n.sendApply = func() error {
		n.conflict = n.turns[len(n.turns)-1] == "i1"
		return nil
	}
	n.run(3, nil)
	n.expectTurns("i1", "i1", "i2")
	if tries := countRows(t, "SELECT retry_count FROM desired_inbound WHERE inbound_id='i1'"); tries != 1 {
		t.Fatalf("i1 counts %d failures, want 1", tries)
	}
}

// Nothing learned about the old node may order or time the work of the new one.
func TestDispatchQueueStartsAfreshWithEveryPairing(t *testing.T) {
	n := newSlowNode(t, 9000, 100)
	n.publish("1", "i1", "i2")
	n.run(1, nil)
	n.expectTurns("i1")
	pairAgain(t, n.storeRPC)
	for _, id := range []string{"i1", "i2"} {
		if err := n.d.PublishDesired(inEpoch(t, desiredInbound(t, id, "1", "c-"+id), "5")); err != nil {
			t.Fatal(err)
		}
	}
	n.run(1, nil)
	n.expectTurns("i1", "i1")
}

// Renewing every lease takes most of a pass, so a delivery behind them never
// fits. Deliveries must get through without a single lease lapsing.
func TestDispatchSlowNodeDeliversWithoutLosingLeases(t *testing.T) {
	for _, tc := range []struct {
		name string
		// settled inbounds renew one lease each at leaseMS.
		settled          int
		leaseMS, applyMS int64
	}{
		{"leases fill the pass", 12, 1000, 4000},
		{"leases fill the pass before a very slow apply", 12, 1000, 8000},
		{"leases leave a second and applies time out", 11, 1000, rpcTimeoutMS + 1},
		{"leases leave seven seconds and applies time out", 6, 1000, rpcTimeoutMS + 1},
		{"a renewal cut off at the end of every other pass", 11, 1000, 6000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newSlowNode(t, tc.applyMS, 1)
			settled := map[string][]string{}
			for _, id := range clientIDs("s", tc.settled) {
				settled[id] = []string{"c-" + id}
			}
			settleClients(t, n.d, n.storeRPC, settled)
			// The first leases are quick; only renewals are on trial.
			n.run(1, nil)
			n.leaseMS = tc.leaseMS
			n.run(1, nil)
			n.publish("1", "i1", "i2", "i3")
			n.run(12, nil)
			n.expectAllLeased()
			if live := leasedLinks(t, n.now); live != int64(tc.settled) {
				t.Errorf("%d of %d settled inbounds leased", live, tc.settled)
			}
			if len(n.turns) < 5 {
				t.Errorf("only %d turns in 12 passes", len(n.turns))
			}
			for _, id := range []string{"i1", "i2", "i3"} {
				if !slices.Contains(n.turns, id) {
					t.Errorf("%s never had a turn: %v", id, n.turns)
				}
			}
		})
	}
}
