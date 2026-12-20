package service

import (
	"sync"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
)

var (
	replicaClockOnce sync.Once
	replicaClock     *replica.Clock
	replicaClockErr  error
)

// ReplicaStore returns this process's V1 node state machine. Its boot ID is
// stable for the process, so a restart withdraws every grant until the
// authority resynchronizes it.
func ReplicaStore() (*replica.Store, error) {
	replicaClockOnce.Do(func() {
		replicaClock, replicaClockErr = replica.NewClock(uuid.NewString())
	})
	if replicaClockErr != nil {
		return nil, replicaClockErr
	}
	var db *gorm.DB
	if db = database.GetDB(); db == nil {
		return nil, lc.ErrDisabled
	}
	return replica.New(db, replicaClock)
}
