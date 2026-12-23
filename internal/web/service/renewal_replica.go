package service

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/config"
	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
)

var (
	replicaClockMu  sync.Mutex
	replicaClock    *replica.Clock
	replicaClockErr error
)

// ReplicaStore returns this process's V1 node state machine. Its boot ID is
// stable for the process, so a restart withdraws every grant until the
// authority resynchronizes it.
func ReplicaStore() (*replica.Store, error) {
	replicaClockMu.Lock()
	if replicaClock == nil && replicaClockErr == nil {
		replicaClock, replicaClockErr = replica.NewClock(uuid.NewString())
	}
	clock, err := replicaClock, replicaClockErr
	replicaClockMu.Unlock()
	if err != nil {
		return nil, err
	}
	var db *gorm.DB
	if db = database.GetDB(); db == nil {
		return nil, lc.ErrDisabled
	}
	return replica.New(db, clock)
}

// RotateReplicaBootID mints a fresh process boot ID so a hot DB restore cannot
// reuse leases or adopted credentials bound to the pre-restore boot.
func RotateReplicaBootID() error {
	clock, err := replica.NewClock(uuid.NewString())
	if err != nil {
		return err
	}
	replicaClockMu.Lock()
	replicaClock = clock
	replicaClockErr = nil
	replicaClockMu.Unlock()
	return nil
}

func resetReplicaAfterRestore() error {
	if err := RotateReplicaBootID(); err != nil {
		return err
	}
	store, err := ReplicaStore()
	if err != nil {
		if errors.Is(err, lc.ErrDisabled) {
			return nil
		}
		return err
	}
	return store.BootReset()
}

var registeredEnforcer atomic.Pointer[ReplicaEnforcer]

// SetReplicaEnforcer registers the process enforcer. Until one is wired,
// adoption persists decisions without touching the runtime.
func SetReplicaEnforcer(e *ReplicaEnforcer) { registeredEnforcer.Store(e) }

// EnforceReplicated drives the runtime for every outstanding generation.
func EnforceReplicated(ctx context.Context, nowMS int64) error {
	e := registeredEnforcer.Load()
	if e == nil {
		return nil
	}
	return e.Enforce(ctx, nowMS)
}

// xrayCoreControl stops the shared core and starts a fresh one from the
// current filtered grants.
type xrayCoreControl struct{ svc *XrayService }

func NewXrayCoreControl(svc *XrayService) replica.CoreControl { return &xrayCoreControl{svc: svc} }

func (c *xrayCoreControl) StopCore(context.Context) error {
	if err := c.svc.StopXray(); err != nil && !errors.Is(err, ErrXrayNotRunning) {
		return err
	}
	return nil
}

func (c *xrayCoreControl) StartCore(context.Context) error { return c.svc.RestartXray(true) }

var (
	transferOnce  sync.Once
	transferStore *replica.TransferStore
	transferErr   error
)

// ReplicaTransfers stages chunked applies on private disk.
func ReplicaTransfers() (*replica.TransferStore, error) {
	transferOnce.Do(func() {
		transferStore, transferErr = replica.NewTransferStore(filepath.Join(config.GetDBFolderPath(), "lifecycle-transfers"))
	})
	return transferStore, transferErr
}
