package service

import (
	"errors"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

func parentSeed() RenewalSeed {
	seed := replaySeed(t0+dayMS, "A")
	parent := seed.Contracts[0]
	parent.Kind, parent.ContractID, parent.BindingID = "account", "parent", "account1"
	parent.EndMS = t0
	seed.Contracts = append(seed.Contracts, parent)
	seed.Members[0].ContractID = parent.ContractID
	return seed
}

func parentCommand(t *testing.T, s *RenewalShadow, name, id string) RenewalCommand {
	t.Helper()
	cmd := action(t, s, name, id)
	cmd.Client, cmd.MemberRevision, cmd.Contract = "", 0, "parent"
	cmd.Revision = shadowStateAt(t, s).Contracts["parent"].Revision
	return cmd
}

func parentTotal(t *testing.T, s *RenewalShadow, want RenewalBytes) {
	t.Helper()
	st := shadowStateAt(t, s)
	got, err := st.parentUsage(s.db, st.Contracts["parent"])
	if err != nil || got != want {
		t.Fatalf("parent %v want %v: %v", got, want, err)
	}
}

func TestShadowD8ChargesOnlyBoundSegments(t *testing.T) {
	for _, reset := range []bool{true, false} {
		seed := parentSeed()
		seed.Members[0].Child.Live = RenewalBytes{100, 0}
		seed.Members[0].Child.Lifetime = RenewalBytes{100, 0}
		s := shadowFixture(t, seed, t0-10)
		move := func(dest, stream string) {
			cmd := action(t, s, "move", "drain"+dest)
			cmd.Destination = dest
			cmd.DestinationRevision = shadowStateAt(t, s).Contracts[dest].Revision
			if out := applyShadow(t, s, t0-1, cmd); !out.Pending {
				t.Fatal("no drain")
			}
			confirmAll(t, s, 1)
			cmd.ID = "finish" + dest
			cmd.MemberRevision++
			cmd.Reason, cmd.Evidence = "move", "drained"
			cmd.Sources = seed.Members[0].Sources
			cmd.Sources[0].Stream = stream
			applyShadow(t, s, t0-1, cmd)
		}
		parentTotal(t, s, RenewalBytes{})
		receive(t, s, t0-1, observed("A", 0, 0, 1, 30, 0, 30, 0, true))
		move("p", "second")
		st := shadowStateAt(t, s)
		if st.allow(st.Members[0]) || !hasStop(st.Contracts["p"].Stops, lc.Manual) {
			t.Fatal("unbind granted standalone")
		}
		parentTotal(t, s, RenewalBytes{30, 0})
		if reset {
			applyShadow(t, s, t0-1, parentCommand(t, s, "reset", "new-gen"))
		}
		applyShadow(t, s, t0-1, action(t, s, "resume", "review"))
		u := observed("A", 0, 0, 1, 50, 0, 50, 0, true)
		u.StreamID, u.Membership = "second", "2"
		receive(t, s, t0-1, u)
		move("parent", "third")
		u = observed("A", 0, 0, 1, 10, 0, 10, 0, false)
		u.StreamID, u.Membership = "third", "3"
		receive(t, s, t0-1, u)
		if reset {
			parentTotal(t, s, RenewalBytes{10, 0})
		} else {
			parentTotal(t, s, RenewalBytes{40, 0})
		}
		if shadowGroup(t, s) != (RenewalBytes{190, 0}) {
			t.Fatal("child history lost")
		}
	}
}

func TestShadowParentBuysOnceAndPreservesChildStops(t *testing.T) {
	seed := parentSeed()
	seed.Contracts[1].QuotaBytes = 20
	child := seed.Members[0]
	child.ClientID = "second"
	child.Child.Email = "bob"
	child.Child.Standalone = "other"
	child.Stops = []RenewalStop{{Reason: lc.Manual, Scope: "member", Actor: "operator", Since: 1}}
	own := seed.Contracts[0]
	own.ContractID = "other"
	own.BindingID = "second"
	own.Spent = 1
	seed.Members = append(seed.Members, child)
	seed.Contracts = append(seed.Contracts, own)
	s := shadowFixture(t, seed, t0-10)
	receive(t, s, t0-1, observed("A", 0, 0, 1, 15, 5, 15, 5, false))
	for _, m := range shadowStateAt(t, s).Members {
		if !hasStop(m.Stops, lc.Account) {
			t.Fatal("missing account gate")
		}
	}
	if _, err := s.Apply(t0, tick("dormant")); !errors.Is(err, database.ErrLifecycleConflict) {
		t.Fatalf("child writer %v", err)
	}
	job := tick("parent-due")
	job.Contract = "parent"
	applyShadow(t, s, t0, job)
	st := shadowStateAt(t, s)
	if st.Contracts["parent"].Spent != 1 || st.Contracts["other"].Spent != 1 || !st.allow(st.Members[0]) || st.allow(st.Members[1]) {
		t.Fatalf("wrong access %+v", st.Members)
	}
	for _, m := range st.Members {
		if m.Window != 1 || hasStop(m.Stops, lc.Account) {
			t.Fatalf("child %+v", m)
		}
	}
	receive(t, s, t0, observed("A", 0, 1, 2, 21, 5, 6, 0, true))
	parentTotal(t, s, RenewalBytes{})
}

func TestShadowChildResetRetainsLateParentCharge(t *testing.T) {
	s := shadowFixture(t, parentSeed(), t0-10)
	receive(t, s, t0-1, observed("A", 0, 0, 1, 5, 1, 5, 1, false))
	applyShadow(t, s, t0-1, action(t, s, "reset", "child"))
	receive(t, s, t0-1, observed("A", 0, 1, 2, 9, 4, 4, 3, true))
	parentTotal(t, s, RenewalBytes{9, 4})
	applyShadow(t, s, t0-1, parentCommand(t, s, "stop", "parent-pause"))
	job := tick("parent-due")
	job.Contract = "parent"
	if out := applyShadow(t, s, t0, job); out.Spent != 0 {
		t.Fatalf("disabled parent spent %+v", out)
	}
	st := shadowStateAt(t, s)
	if !hasStop(st.Members[0].Stops, lc.Account) || st.Members[0].Window != 1 {
		t.Fatal("parent lifted restriction")
	}
}
