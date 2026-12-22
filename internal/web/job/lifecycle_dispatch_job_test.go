package job

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

// dispatchNode answers every apply with a transport error, after hanging until
// its context or the test ends when dead.
type dispatchNode struct {
	runtime.Runtime
	dead    bool
	release chan struct{}
	applies chan struct{}
	active  atomic.Int32
	overlap atomic.Bool
}

func (n *dispatchNode) LifecycleApply(ctx context.Context, _ lc.LifecycleApply) (lc.LifecycleSnapshot, error) {
	if n.active.Add(1) > 1 {
		n.overlap.Store(true)
	}
	defer n.active.Add(-1)
	n.applies <- struct{}{}
	if n.dead {
		select {
		case <-ctx.Done():
		case <-n.release:
		}
	}
	return lc.LifecycleSnapshot{}, context.DeadlineExceeded
}

func dispatchNodes(t *testing.T, dead int, timeout time.Duration) (*LifecycleDispatchJob, []*dispatchNode) {
	t.Helper()
	j := NewLifecycleDispatchJob()
	j.timeout = timeout
	var nodes []*dispatchNode
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	previous := runtime.GetManager()
	manager := runtime.NewManager(runtime.LocalDeps{})
	runtime.SetManager(manager)
	release := make(chan struct{})
	t.Cleanup(func() {
		close(release)
		awaitIdle(t, j, nodes)
		runtime.SetManager(previous)
	})
	for i := range dead + 1 {
		target := fmt.Sprintf("t%02d", i)
		if err := service.PairTarget(i+1, target, "M", 1, "once", 1); err != nil {
			t.Fatal(err)
		}
		if err := database.GetDB().Exec(`INSERT INTO desired_inbound(target_id,inbound_id,generation,content,digest,ack_generation,ack_digest,retry_at_ms,retry_count)
		 VALUES(?,'i',1,?,?,0,'',0,0)`, target, []byte("{}"), fmt.Sprintf("%064d", i)).Error; err != nil {
			t.Fatal(err)
		}
		n := &dispatchNode{dead: i < dead, release: release, applies: make(chan struct{}, 100)}
		manager.SetRuntimeOverride(i+1, n)
		nodes = append(nodes, n)
	}
	return j, nodes
}

func awaitApply(t *testing.T, n *dispatchNode, what string) {
	t.Helper()
	select {
	case <-n.applies:
	case <-time.After(5 * time.Second):
		t.Fatal(what)
	}
}

func makeDue(t *testing.T) {
	t.Helper()
	if err := database.GetDB().Exec("UPDATE desired_inbound SET retry_at_ms=0").Error; err != nil {
		t.Fatal(err)
	}
}

func awaitIdle(t *testing.T, j *LifecycleDispatchJob, nodes []*dispatchNode) {
	t.Helper()
	busy := func() bool {
		for _, n := range nodes {
			if n.active.Load() != 0 {
				return true
			}
		}
		return len(j.slots) != 0
	}
	for deadline := time.Now().Add(5 * time.Second); busy(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a dispatch outlived its deadline")
		}
	}
}

func TestLifecycleDispatchDeadNodesDoNotDelayAHealthyOne(t *testing.T) {
	j, nodes := dispatchNodes(t, 2*lifecycleDispatchConcurrency, time.Minute)
	healthy := nodes[len(nodes)-1]
	ticked := make(chan struct{})
	go func() { j.Run(); close(ticked) }()
	for _, n := range nodes {
		awaitApply(t, n, "a target waited for a dead node")
	}
	select {
	case <-ticked:
	case <-time.After(5 * time.Second):
		t.Fatal("the tick waited for a dead node, so cron would skip the next one")
	}
	awaitIdle(t, j, nodes[len(nodes)-1:])
	makeDue(t)
	j.Run()
	awaitApply(t, healthy, "the next tick did not reach the healthy node")
	time.Sleep(100 * time.Millisecond)
	for i, n := range nodes[:len(nodes)-1] {
		if n.overlap.Load() || len(n.applies) != 0 {
			t.Fatalf("target %d was dispatched twice at once", i)
		}
	}
}

func TestLifecycleDispatchBoundsAHangingTarget(t *testing.T) {
	j, nodes := dispatchNodes(t, 1, 50*time.Millisecond)
	j.Run()
	awaitApply(t, nodes[0], "the target was never dispatched")
	awaitIdle(t, j, nodes)
	makeDue(t)
	j.Run()
	awaitApply(t, nodes[0], "the target was not retried after its deadline")
}
