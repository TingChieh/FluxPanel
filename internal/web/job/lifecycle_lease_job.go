package job

import (
	"context"
	"time"

	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

// LifecycleLeaseJob fails closed on D3: an expired lease or a passed deadline
// latches a local denial even when no authority message arrives. Enforcement
// of the withdrawal is reported in the next snapshot.
type LifecycleLeaseJob struct{}

func NewLifecycleLeaseJob() *LifecycleLeaseJob { return new(LifecycleLeaseJob) }

func (j *LifecycleLeaseJob) Run() {
	store, err := service.ReplicaStore()
	if err != nil {
		return
	}
	now := time.Now().UnixMilli()
	statuses, err := store.Expire(now)
	if err != nil {
		logger.Warning("lifecycle lease expiry failed:", err)
		return
	}
	for _, s := range statuses {
		logger.Warningf("lifecycle denial latched: inbound=%s client=%s reason=%s", s.InboundID, s.ClientID, s.Reason)
	}
	if err := service.EnforceReplicated(context.Background(), now); err != nil {
		logger.Warning("lifecycle enforcement failed:", err)
	}
}
