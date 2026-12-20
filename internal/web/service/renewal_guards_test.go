package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

func TestShadowFencesPeerAndStaleDelivery(t *testing.T) {
	s := shadowFixture(t, replaySeed(t0, "A"), t0-10)
	old := confirmAll(t, s, 1)[0]
	applyShadow(t, s, t0, tick("due"))
	ack := lc.LifecycleApplied{InboundID: old.Lifecycle.InboundID, Generation: old.Lifecycle.Generation, Digest: old.Digest, Runtime: "ready"}
	if err := s.Confirm(old.Lifecycle.LifecyclePeer, ack); !errors.Is(err, database.ErrLifecycleConflict) {
		t.Fatalf("stale ack %v", err)
	}
	d := confirmAll(t, s, 1)[0]
	if d.Lifecycle.Generation != "2" {
		t.Fatal("stale ack cleared current generation")
	}
	for _, field := range []string{"authority", "epoch", "member", "contract"} {
		cmd := action(t, s, "reset", field)
		switch field {
		case "authority":
			cmd.Authority = "other"
		case "epoch":
			cmd.Epoch--
		case "member":
			cmd.MemberRevision--
		case "contract":
			cmd.Revision--
		}
		if _, err := s.Apply(t0, cmd); !errors.Is(err, database.ErrLifecycleConflict) {
			t.Fatalf("%s %v", field, err)
		}
	}
	confirmAll(t, s, 0)
	if shadowStateAt(t, s).Members[0].Window != 1 {
		t.Fatal("unauthorized reset")
	}
}

func TestShadowMalformedMemberWithdrawnWithoutLosingSibling(t *testing.T) {
	seed := replaySeed(t0, "A")
	second := replaySeed(t0, "A")
	bad, c := second.Members[0], second.Contracts[0]
	bad.ClientID, bad.ContractID, bad.Child.Standalone, bad.Child.Email = "bad", "bad-contract", "bad-contract", "bad"
	c.ContractID, c.BindingID = "bad-contract", "bad"
	bad.Sources[0].Links[0].Settings = json.RawMessage("null")
	seed.Members = append(seed.Members, bad)
	seed.Contracts = append(seed.Contracts, c)
	s := shadowFixture(t, seed, t0-10)
	applyShadow(t, s, t0, tick("due"))
	d := confirmAll(t, s, 1)[0]
	if len(d.Lifecycle.Members) != 1 || len(d.Lifecycle.Removed) != 1 || d.Lifecycle.Removed[0].ClientID != "bad" || d.Lifecycle.Members[0].Period != "2" {
		t.Fatalf("unsafe rebuild %+v", d)
	}
}

func TestShadowReviewedRepairRetainsManualAndLastGoodCursor(t *testing.T) {
	s := shadowFixture(t, replaySeed(t0, "A"), t0-10)
	u := observed("A", 0, 0, 1, 7, 1, 7, 1, false)
	receive(t, s, t0-1, u)
	u.Final = true
	if err := settleShadow(t, s, t0-1, u); !errors.Is(err, errSourceConflict) {
		t.Fatalf("double content %v", err)
	}
	cmd := action(t, s, "repair", "repair")
	if _, err := s.Apply(t0-1, cmd); !errors.Is(err, errRenewalInvalid) {
		t.Fatalf("missing evidence %v", err)
	}
	cmd.Reason, cmd.Evidence = "reconciled", "ticket-7"
	applyShadow(t, s, t0-1, cmd)
	receive(t, s, t0-1, observed("A", 0, 1, 2, 8, 4, 1, 3, false))
	st := shadowStateAt(t, s)
	if st.Members[0].Child.Live != (RenewalBytes{8, 4}) || st.Members[0].quarantined() || !hasStop(st.Contracts["p"].Stops, lc.Manual) || st.allow(st.Members[0]) {
		t.Fatalf("repair %+v", st.Members[0])
	}
}

func TestShadowCorrectionShiftsBothBaselines(t *testing.T) {
	s := shadowFixture(t, replaySeed(t0, "A"), t0-10)
	receive(t, s, t0-1, observed("A", 0, 0, 1, 60, 40, 60, 40, true))
	cmd := action(t, s, "correct", "correction")
	cmd.Replacement = RenewalBytes{5, 19}
	cmd.Reason, cmd.Evidence = "verified", "ticket"
	applyShadow(t, s, t0-1, cmd)
	applyShadow(t, s, t0-1, cmd)
	m := shadowStateAt(t, s).Members[0]
	if m.Child.Live != cmd.Replacement || m.Window != 1 || m.Child.Lifetime != (RenewalBytes{60, 40}) || shadowGroup(t, s) != (RenewalBytes{60, 40}) {
		t.Fatalf("double correction %+v", m)
	}
}

func TestShadowDisarmedOneTimeKeepsEnrollment(t *testing.T) {
	seed := replaySeed(t0, "A")
	seed.Contracts[0].Armed = false
	s := shadowFixture(t, seed, t0-10)
	applyShadow(t, s, t0-1, action(t, s, "stop", "stop"))
	applyShadow(t, s, t0-1, action(t, s, "resume", "resume"))
	applyShadow(t, s, t0, tick("disarmed"))
	cmd := action(t, s, "catch-up", "once")
	cmd.OneTime = true
	cmd.Confirm = &RenewalPreview{cmd.Revision, 1, t0, 1}
	applyShadow(t, s, t0, cmd)
	applyShadow(t, s, t0+30*dayMS, tick("next"))
	c := shadowStateAt(t, s).Contracts["p"]
	if c.Armed || c.Spent != 1 || !hasStop(c.Stops, lc.Expiry) {
		t.Fatalf("enrollment changed %+v", c)
	}
}

func TestShadowAmbiguousActivationCannotBeReleasedByRepair(t *testing.T) {
	seed := parentSeed()
	for i := range seed.Contracts {
		seed.Contracts[i].RenewalDeadline = RenewalDeadline{
			DelayedMS: 30000, ActivationPeriod: new(int64(1)), ActivationVersion: 1,
		}
	}
	s := shadowFixture(t, seed, t0-10)
	if !shadowStateAt(t, s).Members[0].quarantined() {
		t.Fatal("one evidence tuple cannot disambiguate two activations")
	}
	cmd := action(t, s, "repair", "ambiguous")
	cmd.Reason, cmd.Evidence = "review", "ticket"
	if _, err := s.Apply(t0, cmd); !errors.Is(err, database.ErrLifecycleConflict) {
		t.Fatalf("ambiguous release %v", err)
	}
}

func TestShadowMoveRejectsDualDelayedActivation(t *testing.T) {
	for _, duringDrain := range []bool{false, true} {
		seed := parentSeed()
		seed.Members[0].ContractID = "p"
		seed.Contracts[0].RenewalDeadline = RenewalDeadline{DelayedMS: 60000, ActivationVersion: 1, ActivationPeriod: new(int64(1))}
		if !duringDrain {
			seed.Contracts[1].RenewalDeadline = seed.Contracts[0].RenewalDeadline
		}
		s := shadowFixture(t, seed, t0-10)
		u := observed("A", 0, 0, 1, 0, 0, 0, 0, true)
		u.ActivationPeriod, u.ActivationVersion = new("1"), "1"
		receive(t, s, t0-1, u)
		cmd := action(t, s, "move", "begin")
		cmd.Destination = "parent"
		cmd.DestinationRevision = 1
		if duringDrain {
			applyShadow(t, s, t0-1, cmd)
			confirmAll(t, s, 1)
			change := parentCommand(t, s, "deadline", "delay")
			change.End = -60000
			out := applyShadow(t, s, t0-1, change)
			cmd.ID, cmd.MemberRevision, cmd.DestinationRevision = "finish", cmd.MemberRevision+1, out.Revision
			cmd.Reason, cmd.Evidence = "move", "settled"
			cmd.Sources = seed.Members[0].Sources
			cmd.Sources[0].Stream = "second"
		}
		if _, err := s.Apply(t0-1, cmd); !errors.Is(err, database.ErrLifecycleConflict) {
			t.Fatalf("duringDrain=%v: dual activation accepted: %v", duringDrain, err)
		}
		m := shadowStateAt(t, s).Members[0]
		if m.ContractID != "p" || m.Membership != 1 || m.Child.Barrier != duringDrain {
			t.Fatalf("changed binding %+v", m)
		}
	}
}

func TestShadowRemovalHintsPrunedAfterAck(t *testing.T) {
	seed := parentSeed()
	addShadowSibling(&seed, "second")
	seed.Members[1].Stops = []RenewalStop{{Reason: lc.MigrationLegacy, Scope: "member", Since: 1, Actor: "seed"}}
	s := shadowFixture(t, seed, t0-10)
	applyShadow(t, s, t0-1, action(t, s, "stop", "changed"))
	initial := confirmAll(t, s, 1)[0].Lifecycle
	if len(initial.Removed) != 1 || initial.Removed[0].ClientID != "second" || initial.Removed[0].RemovedAtGeneration != "1" {
		t.Fatalf("lost unacknowledged hint %+v", initial.Removed)
	}
	applyShadow(t, s, t0-1, action(t, s, "resume", "changed-again"))
	next := confirmAll(t, s, 1)[0].Lifecycle
	if len(next.Removed) != 0 || len(next.Members) != 1 || next.Members[0].ClientID != "m" {
		t.Fatalf("resurrected acknowledged hint or member %+v", next)
	}
}

func TestShadowRemovalHintsKeepNewest1024(t *testing.T) {
	s := shadowFixture(t, replaySeed(t0, "A"), t0-10)
	rows, err := s.Pending()
	if err != nil || len(rows) != 1 {
		t.Fatalf("pending %+v %v", rows, err)
	}
	// Restore a full, valid unacknowledged history without 1024 SQLite moves.
	var full lc.LifecycleApply
	if err = lc.Decode(rows[0].Content, &full); err != nil {
		t.Fatal(err)
	}
	full.Lifecycle.Generation = "10"
	for i := range 1024 {
		generation := "10"
		if i < 2 {
			generation = "9"
		}
		full.Lifecycle.Removed = append(full.Lifecycle.Removed, lc.LifecycleRemoval{ClientID: fmt.Sprintf("old-%04d", i), RemovedAtGeneration: generation})
	}
	full.Digest, err = full.ConfigDigest()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(full)
	if err != nil {
		t.Fatal(err)
	}
	if err = lc.Decode(raw, &lc.LifecycleApply{}); err != nil {
		t.Fatal(err)
	}
	if err = s.db.Exec("UPDATE desired_inbound SET generation=10,digest=?,content=?", full.Digest, raw).Error; err != nil {
		t.Fatal(err)
	}
	applyShadow(t, s, t0-1, action(t, s, "delete", "withdraw"))
	got := confirmAll(t, s, 1)[0].Lifecycle
	if len(got.Removed) != 1024 || len(got.Members) != 0 || got.Removed[0] != (lc.LifecycleRemoval{ClientID: "m", RemovedAtGeneration: "11"}) {
		t.Fatalf("bad truncation %d hints, %d members", len(got.Removed), len(got.Members))
	}
	for i, r := range got.Removed[1:] {
		if i >= 1 {
			i++
		}
		if r != full.Lifecycle.Removed[i] {
			t.Fatalf("wrong removal retained: %+v want %+v", r, full.Lifecycle.Removed[i])
		}
	}
}
