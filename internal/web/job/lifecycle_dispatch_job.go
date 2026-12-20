package job

import (
	"context"
	"time"

	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

// LifecycleDispatchJob delivers committed desired state to every provisioned
// target and refreshes its authority leases.
type LifecycleDispatchJob struct {
	dispatcher *service.RenewalDispatcher
}

func NewLifecycleDispatchJob() *LifecycleDispatchJob {
	return &LifecycleDispatchJob{dispatcher: service.NewRenewalDispatcher()}
}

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
	now := time.Now().UnixMilli()
	for _, target := range targets {
		nodeID, err := service.TargetNode(target)
		if err != nil {
			logger.Warningf("lifecycle target %s is not provisioned: %v", target, err)
			continue
		}
		rt, err := manager.RuntimeFor(&nodeID)
		if err != nil {
			logger.Warningf("lifecycle target %s has no runtime: %v", target, err)
			continue
		}
		rpc, ok := rt.(runtime.LifecycleRPC)
		if !ok {
			continue
		}
		if err := j.dispatcher.Sync(context.Background(), target, rpc, now); err != nil {
			logger.Warningf("lifecycle dispatch to %s failed: %v", target, err)
		}
	}
}
