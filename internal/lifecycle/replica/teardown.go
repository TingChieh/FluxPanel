package replica

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/TingChieh/FluxPanel/internal/logger"
)

// CoreControl is the process control this panel has over its own core.
type CoreControl interface {
	// StopCore stops the running core, force kills it after five seconds and
	// verifies the exit.
	StopCore(ctx context.Context) error
	// StartCore starts a fresh core from the current filtered grants.
	StartCore(ctx context.Context) error
}

// A re-armed kill must still land inside D7's thirty second window.
const (
	teardownRetryMinMS = 1000
	teardownRetryMaxMS = 30000
)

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
	// failed latches an unconfirmed kill until a later registration re-arms it.
	failed, rearmed bool
	attempts        int
	retryAtMS       int64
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
	t.rearmed = true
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
// restart happened; a failed one keeps every drain due and backs off.
func (t *Teardown) Run(ctx context.Context, nowMS int64) (bool, error) {
	t.runMu.Lock()
	defer t.runMu.Unlock()
	t.mu.Lock()
	if len(t.due) == 0 || nowMS < t.earliest || nowMS < t.retryAtMS || (t.failed && !t.rearmed) {
		t.mu.Unlock()
		return false, nil
	}
	draining := t.due
	t.due, t.earliest, t.rearmed = map[string]int64{}, 0, false
	t.mu.Unlock()
	began := time.Now()
	stopErr := t.core.StopCore(ctx)
	var startErr error
	if stopErr == nil {
		startErr = t.core.StartCore(ctx)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.failed = stopErr != nil
	if stopErr == nil && startErr == nil {
		t.attempts, t.retryAtMS = 0, 0
		return true, nil
	}
	t.retain(draining)
	backoff := min(int64(teardownRetryMinMS)<<min(t.attempts, 5), teardownRetryMaxMS)
	t.attempts++
	t.retryAtMS = nowMS + time.Since(began).Milliseconds() + backoff
	if stopErr != nil {
		logger.Errorf("lifecycle denial unconfirmed: the core did not stop, %d drains stay pending and need external isolation: %v", len(t.due), stopErr)
		return false, errors.Join(ErrUnconfirmedDenial, stopErr)
	}
	logger.Errorf("lifecycle restart failed: the core is stopped, retrying in %d ms: %v", backoff, startErr)
	return false, fmt.Errorf("restart core after withdrawal: %w", startErr)
}

// retain puts an unfinished run's drains back beside those registered while it
// ran. An outstanding deadline is never postponed.
func (t *Teardown) retain(draining map[string]int64) {
	for key, deadline := range draining {
		if newer, ok := t.due[key]; !ok || deadline < newer {
			t.due[key] = deadline
		}
	}
	t.earliest = slices.Min(slices.Collect(maps.Values(t.due)))
}

// Failed reports a denial that could not be confirmed. Time alone never
// retries it; only a later registration does.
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
