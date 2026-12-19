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

// RenewalHoldsProvider lists those clients for a pushed inbound. The service installs it,
// so this package need not import service.
type RenewalHoldsProvider func(ib *model.Inbound) ([]string, error)

var renewalHolds atomic.Pointer[RenewalHoldsProvider]

func SetRenewalHoldsProvider(p RenewalHoldsProvider) {
	renewalHolds.Store(&p)
}

// addRenewalHolds leaves the field out when the list is unknown, so the node falls back to
// guarding a stale period on its own instead of trusting a partial list.
func addRenewalHolds(payload url.Values, ib *model.Inbound) {
	p := renewalHolds.Load()
	if p == nil || *p == nil {
		return
	}
	held, err := (*p)(ib)
	if err != nil {
		logger.Warning("renewal holds for", ib.Tag, "unavailable:", err)
		return
	}
	raw, err := json.Marshal(held)
	if err != nil {
		return
	}
	payload.Set(RenewalHoldsField, string(raw))
}
