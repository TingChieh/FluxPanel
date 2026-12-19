package runtime

import (
	"encoding/json"
	"net/url"
	"sync/atomic"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/logger"
)

// RenewalHoldsField names, on an inbound update, the clients whose expired lifecycle is a
// renewal placeholder. Its presence tells a node the other stops are deliberate.
const RenewalHoldsField = "renewalHeld"

// RenewalAutoStopsField names, next to it, the clients the master stopped automatically,
// which a node's renewal of the same period may lift.
const RenewalAutoStopsField = "renewalAutoStopped"

// RenewalBlockedField names stops for which even advancing the period is forbidden.
const RenewalBlockedField = "renewalBlocked"

// RenewalHoldsProvider lists renewal decisions for a pushed inbound. The service installs it, so this
// package need not import service.
type RenewalHoldsProvider func(ib *model.Inbound) (held, autoStopped, blocked []string, err error)

var renewalHolds atomic.Pointer[RenewalHoldsProvider]

func SetRenewalHoldsProvider(p RenewalHoldsProvider) {
	renewalHolds.Store(&p)
}

// addRenewalHolds leaves the fields out when the lists are unknown, so the node falls back to
// guarding a stale period on its own instead of trusting a partial list.
func addRenewalHolds(payload url.Values, ib *model.Inbound) {
	p := renewalHolds.Load()
	if p == nil || *p == nil {
		return
	}
	held, autoStopped, blocked, err := (*p)(ib)
	if err != nil {
		logger.Warning("renewal holds for", ib.Tag, "unavailable:", err)
		return
	}
	rawHeld, err := json.Marshal(held)
	if err != nil {
		return
	}
	rawAuto, err := json.Marshal(autoStopped)
	if err != nil {
		return
	}
	rawBlocked, err := json.Marshal(blocked)
	if err != nil {
		return
	}
	payload.Set(RenewalHoldsField, string(rawHeld))
	payload.Set(RenewalAutoStopsField, string(rawAuto))
	payload.Set(RenewalBlockedField, string(rawBlocked))
}
