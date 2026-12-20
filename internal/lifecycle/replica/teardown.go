package replica

import (
	"context"
	"errors"
	"sync"
)

// CoreControl is the process control this panel has over its own core.
type CoreControl interface {
	// StopCore stops the running core, force kills it after five seconds and
	// verifies the exit.
	StopCore(ctx context.Context) error
	// StartCore starts a fresh core from the current filtered grants.
	StartCore(ctx context.Context) error
}

// ErrUnconfirmedDenial reports a withdrawal whose session drain could not be
// enforced. The caller must isolate the target out of band.
var ErrUnconfirmedDenial = errors.New("lifecycle denial could not be confirmed")

// Teardown implements D7: a serving withdrawal restarts the shared core
// immediately when RestartXrayOnClientDisable is on, and otherwise coalesces
// to the earliest outstanding deadline, at most thirty seconds after local
// denial. A deadline is never postponed by a later edit or re-grant.
type Teardown struct {
	restartOnDisable bool
	core             CoreControl

	runMu    sync.Mutex
	mu       sync.Mutex
	due      map[string]int64
	earliest int64
	failed   bool
}

func NewTeardown(restartOnDisable bool, core CoreControl) (*Teardown, error) {
	if core == nil {
		return nil, ErrNotEnrolled
	}
	return &Teardown{restartOnDisable: restartOnDisable, core: core, due: map[string]int64{}}, nil
}

// Withdraw registers one confirmed credential withdrawal and returns the
// restart deadline it created. Only a withdrawal from serving schedules a
// restart; a sibling-only edit must never call this.
func (t *Teardown) Withdraw(key string, nowMS int64) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	deadline := nowMS
	if !t.restartOnDisable {
		deadline = nowMS + 30000
	}
	return t.schedule(key, deadline)
}

func (t *Teardown) schedule(key string, deadline int64) int64 {
	if existing, ok := t.due[key]; ok && existing <= deadline {
		return existing
	}
	t.due[key] = deadline
	if t.earliest == 0 || deadline < t.earliest {
		t.earliest = deadline
	}
	return deadline
}

// Run restarts the core when its deadline has arrived. It reports whether a
// restart happened.
func (t *Teardown) Run(ctx context.Context, nowMS int64) (bool, error) {
	t.runMu.Lock()
	defer t.runMu.Unlock()
	t.mu.Lock()
	if t.failed || len(t.due) == 0 || nowMS < t.earliest {
		t.mu.Unlock()
		return false, nil
	}
	t.due = map[string]int64{}
	t.earliest = 0
	t.mu.Unlock()
	if err := t.core.StopCore(ctx); err != nil {
		t.mu.Lock()
		t.failed = true
		t.mu.Unlock()
		return false, errors.Join(ErrUnconfirmedDenial, err)
	}
	if err := t.core.StartCore(ctx); err != nil {
		t.mu.Lock()
		t.failed = true
		t.mu.Unlock()
		return false, errors.Join(ErrUnconfirmedDenial, err)
	}

	return true, nil
}

// Failed reports a denial that could not be confirmed and must not be retried
// silently.
func (t *Teardown) Failed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.failed
}

func (t *Teardown) Schedule(key string, due int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.schedule(key, due)
}

func (t *Teardown) SetImmediate(on bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.restartOnDisable = on
}
