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
	// answer and measure, once set, decide one apply or snapshot on their own.
	answer  func(a lc.LifecycleApply) error
	measure func(p lc.LifecyclePeer) error
}

func (n *dispatchNode) LifecycleSnapshot(_ context.Context, p lc.LifecyclePeer, _ string) (lc.LifecycleSnapshot, error) {
	return lc.LifecycleSnapshot{}, n.measure(p)
}

func (n *dispatchNode) LifecycleApply(ctx context.Context, a lc.LifecycleApply) (lc.LifecycleSnapshot, error) {
	if n.answer != nil {
		return lc.LifecycleSnapshot{}, n.answer(a)
	}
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
		pairNode(t, i+1, target, 1, "i")
		n := &dispatchNode{dead: i < dead, release: release, applies: make(chan struct{}, 100)}
		manager.SetRuntimeOverride(i+1, n)
		nodes = append(nodes, n)
	}
	return j, nodes
}

// pairNode enrolls one node under an epoch that owes it one payload per inbound.
func pairNode(t *testing.T, nodeID int, target string, epoch int64, inbounds ...string) {
	t.Helper()
	if err := service.PairTarget(nodeID, target, "M", epoch, "once", 1); err != nil {
		t.Fatal(err)
	}
	if err := database.GetDB().Exec("UPDATE master_peer SET enrolled=1 WHERE target_id=?", target).Error; err != nil {
		t.Fatal(err)
	}
	for _, inbound := range inbounds {
		digest := fmt.Sprintf("%064d", epoch)
		content := fmt.Sprintf(`{"lifecycle":{"v":1,"authorityId":"M","epoch":"%d","targetId":%q,"bootId":"b","inboundId":%q,"generation":"1",
		 "enabled":true,"operation":"replace","members":[{"clientId":"c","allow":true,"endMs":"0","delayedMs":"0"}]},"digest":%q}`, epoch, target, inbound, digest)
		if err := database.GetDB().Exec(`INSERT INTO desired_inbound(target_id,inbound_id,generation,content,digest,ack_generation,ack_digest,retry_at_ms,retry_count)
		 VALUES(?,?,1,?,?,0,'',0,0)`, target, inbound, []byte(content), digest).Error; err != nil {
			t.Fatal(err)
		}
	}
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
	// So short a pass has no room behind the leases; the next one leads with the
	// delivery. The same holds after the first one timed out.
	run := func() {
		j.sync(runtime.GetManager(), "t00")
		j.Run()
	}
	run()
	awaitApply(t, nodes[0], "the target was never dispatched")
	awaitIdle(t, j, nodes)
	makeDue(t)
	run()
	awaitApply(t, nodes[0], "the target was not retried after its deadline")
}

// While node 1 is asked for its clock, the target moves to node 2. Node 1 does
// not know epoch 3 and would refuse it, which must not reach the new pairing.
func TestLifecycleDispatchNeverSendsANewPairingToTheOldNode(t *testing.T) {
	j, nodes := dispatchNodes(t, 1, time.Minute)
	const target = "t00"
	pairNode(t, 1, target, 2, "i")
	if err := database.GetDB().Exec("UPDATE desired_inbound SET ack_generation=1 WHERE target_id=?", target).Error; err != nil {
		t.Fatal(err)
	}
	var got [2][]string
	nodes[0].measure = func(p lc.LifecyclePeer) error {
		got[0] = append(got[0], "measure "+p.Epoch)
		pairNode(t, 2, target, 3, "i", "j")
		return lc.ErrRefused
	}
	nodes[0].answer = func(a lc.LifecycleApply) error {
		got[0] = append(got[0], a.Lifecycle.InboundID+" "+a.Lifecycle.Epoch)
		return lc.ErrRefused
	}
	nodes[1].answer = func(a lc.LifecycleApply) error {
		got[1] = append(got[1], a.Lifecycle.InboundID+" "+a.Lifecycle.Epoch)
		return context.DeadlineExceeded
	}
	j.sync(runtime.GetManager(), target)
	if fmt.Sprint(got) != "[[measure 2] []]" {
		t.Fatalf("calls per node %v, want only the clock of epoch 2 on node 1", got)
	}
	var untouched int64
	if err := database.GetDB().Raw("SELECT count(*) FROM desired_inbound WHERE target_id=? AND retry_at_ms=0 AND retry_count=0", target).Scan(&untouched).Error; err != nil {
		t.Fatal(err)
	}
	if untouched != 2 {
		t.Fatalf("%d of 2 new rows untouched", untouched)
	}
	j.sync(runtime.GetManager(), target)
	if fmt.Sprint(got) != "[[measure 2] [i 3 j 3]]" {
		t.Fatalf("calls per node %v, want epoch 3 on node 2", got)
	}
}

// The target moves after its connection was picked but before the pass starts, so
// the pass itself already runs under the new pairing.
func TestLifecycleDispatchRefusesAConnectionOfAnOlderPairing(t *testing.T) {
	j, nodes := dispatchNodes(t, 1, time.Minute)
	const target = "t00"
	_, old, err := service.TargetPeer(target)
	if err != nil {
		t.Fatal(err)
	}
	pairNode(t, 2, target, 2, "i", "j")
	nodes[0].answer = func(a lc.LifecycleApply) error {
		t.Errorf("node 1 received %s of epoch %s", a.Lifecycle.InboundID, a.Lifecycle.Epoch)
		return lc.ErrRefused
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	j.slots <- struct{}{}
	err = j.dispatcher.Sync(ctx, target, pairedRPC{nodes[0], j.slots, old, cancel})
	<-j.slots
	if err != nil {
		t.Fatal(err)
	}
	if ctx.Err() == nil {
		t.Fatal("the pass went on over the wrong connection")
	}
	var untouched int64
	if err := database.GetDB().Raw("SELECT count(*) FROM desired_inbound WHERE target_id=? AND retry_at_ms=0 AND retry_count=0", target).Scan(&untouched).Error; err != nil {
		t.Fatal(err)
	}
	if untouched != 2 {
		t.Fatalf("%d of 2 new rows untouched", untouched)
	}
}
