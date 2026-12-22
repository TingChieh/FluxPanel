package job

import (
	"context"
	"errors"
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
	nodeID, peer, err := service.TargetPeer(target)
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
	if err := j.dispatcher.Sync(ctx, target, pairedRPC{rt, j.slots, peer, cancel}); err != nil {
		logger.Warningf("lifecycle dispatch to %s failed: %v", target, err)
	}
}

var errPairingReplaced = errors.New("lifecycle target was paired again during the pass")

// pairedRPC is one node's connection for one pass. It gives its slot back while it
// waits for the network, so dead nodes leave the slots to the others.
type pairedRPC struct {
	runtime.LifecycleRPC
	slots chan struct{}
	peer  lc.LifecyclePeer
	end   context.CancelFunc
}

// send refuses a call for any pairing but the one this connection was opened for.
// The node behind it may be a different one, whose refusal would mean nothing.
func (r pairedRPC) send(p lc.LifecyclePeer, call func() error) error {
	if p.AuthorityID != r.peer.AuthorityID || p.Epoch != r.peer.Epoch || p.TargetID != r.peer.TargetID {
		r.end()
		return errPairingReplaced
	}
	<-r.slots
	defer func() { r.slots <- struct{}{} }()
	return call()
}

func (r pairedRPC) LifecycleApply(ctx context.Context, a lc.LifecycleApply) (out lc.LifecycleSnapshot, err error) {
	err = r.send(a.Lifecycle.LifecyclePeer, func() error {
		out, err = r.LifecycleRPC.LifecycleApply(ctx, a)
		return err
	})
	return out, err
}

func (r pairedRPC) LifecycleLease(ctx context.Context, l lc.LifecycleLease) (out lc.LifecycleLease, err error) {
	err = r.send(l.LifecyclePeer, func() error {
		out, err = r.LifecycleRPC.LifecycleLease(ctx, l)
		return err
	})
	return out, err
}

func (r pairedRPC) LifecycleSnapshot(ctx context.Context, p lc.LifecyclePeer, next string) (out lc.LifecycleSnapshot, err error) {
	err = r.send(p, func() error {
		out, err = r.LifecycleRPC.LifecycleSnapshot(ctx, p, next)
		return err
	})
	return out, err
}
