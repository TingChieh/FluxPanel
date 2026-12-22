package service

import (
	"errors"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
)

func TestPairingRestartsLeaseSequenceInTheNewEpoch(t *testing.T) {
	store, enforcer, core, _ := enforceFixture(t)
	const now = int64(1_800_000_001_000)
	id := currentMeasurement(t, store)
	old := enforceGrant(id, "1", "7", now, now+30000)
	a := enforceApply(t, "1", "1", true, []lc.LifecycleGrant{old}, id)
	if _, err := store.Apply(a, now); err != nil {
		t.Fatal(err)
	}
	if err := enforcer.Enforce(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	if !core.clients["cycle"] {
		t.Fatal("fixture is not serving")
	}
	db := database.GetDB()
	if err := db.Exec("UPDATE replica_fence SET pairing_state='fenced'").Error; err != nil {
		t.Fatal(err)
	}
	token := int64(1)
	if err := PairAuthority("M", "B", 5, "bearer", &token, nil, "next", now); err != nil {
		t.Fatal(err)
	}
	// The closed epoch's grant would otherwise still run for half a minute.
	if err := enforcer.Enforce(t.Context(), now+1000); err != nil {
		t.Fatal(err)
	}
	if core.clients["cycle"] {
		t.Fatal("a grant of the closed epoch survived the re-pair")
	}
	if err := db.Exec("UPDATE replica_fence SET mode='active'").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := store.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "5", TargetID: "B", RequestID: "r2", Nonce: "next", Capability: lc.Capability}, now+1000, now+1005); err != nil {
		t.Fatal(err)
	}
	previous := a.Lifecycle.LifecyclePeer
	a.Lifecycle.Epoch, a.Lifecycle.Generation, a.Lifecycle.InitialLeases = "5", "2", []lc.LifecycleGrant{}
	var err error
	if a.Digest, err = a.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Apply(a, now+1010); err != nil {
		t.Fatal(err)
	}
	lease := func(p lc.LifecyclePeer, g lc.LifecycleGrant) error {
		_, err := store.Lease(lc.LifecycleLease{LifecyclePeer: p, InboundID: "i9", Grants: []lc.LifecycleGrant{g}}, now+1020)
		return err
	}
	if err = lease(previous, old); !errors.Is(err, replica.ErrNotEnrolled) {
		t.Fatalf("old-epoch envelope replay: %v", err)
	}
	if err = lease(a.Lifecycle.LifecyclePeer, old); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("old-epoch grant replayed in the new envelope: %v", err)
	}
	// The master dropped its lease rows at re-pair, so it starts at one again.
	fresh := store.Measure(a.Lifecycle.LifecyclePeer, now+1010, now+1015)
	if err = lease(a.Lifecycle.LifecyclePeer, enforceGrant(fresh.ID, "1", "1", now+1020, now+31020)); err != nil {
		t.Fatalf("first lease of the new epoch: %v", err)
	}
}
