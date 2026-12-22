package job

import (
	"context"
	"time"

	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/util/common"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

const (
	lifecycleDispatchConcurrency = 8
	// With the five-second tick this stays well inside a 28-second lease.
	lifecycleDispatchTimeout = 15 * time.Second
)

// LifecycleDispatchJob delivers committed desired state to every provisioned
// target and refreshes its authority leases.
type LifecycleDispatchJob struct {
	dispatcher *service.RenewalDispatcher
	slots      chan struct{}
	timeout    time.Duration
}

func NewLifecycleDispatchJob() *LifecycleDispatchJob {
	return &LifecycleDispatchJob{
		dispatcher: service.NewRenewalDispatcher(),
		slots:      make(chan struct{}, lifecycleDispatchConcurrency),
		timeout:    lifecycleDispatchTimeout,
	}
}

// Run never waits for its targets: cron skips a tick that overlaps the last
// one, so waiting for a dead node would withhold every other node's leases.
func (j *LifecycleDispatchJob) Run() {
	targets, err := service.ProvisionedTargets()
	if err != nil {
		logger.Warning("lifecycle dispatch targets failed:", err)
		return
	}
	manager := runtime.GetManager()
	if manager == nil {
		return
	}
	for _, target := range targets {
		common.GoRecover("lifecycle-dispatch:"+target, func() { j.sync(manager, target) })
	}
}

func (j *LifecycleDispatchJob) sync(manager *runtime.Manager, target string) {
	j.slots <- struct{}{}
	defer func() { <-j.slots }()
	nodeID, err := service.TargetNode(target)
	if err != nil {
		logger.Warningf("lifecycle target %s is not provisioned: %v", target, err)
		return
	}
	rt, err := manager.RuntimeFor(&nodeID)
	if err != nil {
		logger.Warningf("lifecycle target %s has no runtime: %v", target, err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), j.timeout)
	defer cancel()
	if err := j.dispatcher.Sync(ctx, target, yieldingRPC{rt, j.slots}); err != nil {
		logger.Warningf("lifecycle dispatch to %s failed: %v", target, err)
	}
}

// yieldingRPC gives its slot back while it waits for the network, so any
// number of dead nodes leaves the slots to the others.
type yieldingRPC struct {
	runtime.LifecycleRPC
	slots chan struct{}
}

func (r yieldingRPC) yield() func() {
	<-r.slots
	return func() { r.slots <- struct{}{} }
}

func (r yieldingRPC) LifecycleApply(ctx context.Context, a lc.LifecycleApply) (lc.LifecycleSnapshot, error) {
	defer r.yield()()
	return r.LifecycleRPC.LifecycleApply(ctx, a)
}

func (r yieldingRPC) LifecycleLease(ctx context.Context, l lc.LifecycleLease) (lc.LifecycleLease, error) {
	defer r.yield()()
	return r.LifecycleRPC.LifecycleLease(ctx, l)
}

func (r yieldingRPC) LifecycleSnapshot(ctx context.Context, p lc.LifecyclePeer, next string) (lc.LifecycleSnapshot, error) {
	defer r.yield()()
	return r.LifecycleRPC.LifecycleSnapshot(ctx, p, next)
}
