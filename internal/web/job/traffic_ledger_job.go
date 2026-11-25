package job

import (
	"context"
	"time"

	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

// TrafficFlushJob periodically flushes buffered hourly traffic deltas to SQLite.
type TrafficFlushJob struct{}

func NewTrafficFlushJob() *TrafficFlushJob {
	return &TrafficFlushJob{}
}

// Run flushes first so the node rows the landing split redistributes are current.
func (j *TrafficFlushJob) Run() {
	if err := service.FlushTrafficLedger(); err != nil {
		logger.Warning("flush traffic ledger failed:", err)
		return
	}
	(&service.TrafficAnalyticsService{}).PullNodeLandingSplits(context.Background())
}

// TrafficRollupJob archives hourly rows older than 90 days into daily rows and prunes >365d dailies.
type TrafficRollupJob struct {
	loc *time.Location
}

func NewTrafficRollupJob(loc *time.Location) *TrafficRollupJob {
	return &TrafficRollupJob{loc: loc}
}

func (j *TrafficRollupJob) Run() {
	if err := service.RollupAndPruneTrafficHistory(time.Now(), j.loc); err != nil {
		logger.Warning("rollup traffic history failed:", err)
	}
}
