package service

import (
	"errors"
	"fmt"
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

func completeShadowMove(t *testing.T, s *RenewalShadow, now int64, dest, stream string) {
	t.Helper()
	cmd := action(t, s, "move", "drain-"+stream)
	cmd.Destination = dest
	cmd.DestinationRevision = shadowStateAt(t, s).Contracts[dest].Revision
	if r := applyShadow(t, s, now, cmd); !r.Pending {
		t.Fatal("missing withdrawal barrier")
	}
	confirmAll(t, s, 1)
	cmd = action(t, s, "move", "finish-"+stream)
	st := shadowStateAt(t, s)
	cmd.Destination, cmd.DestinationRevision = dest, st.Contracts[dest].Revision
	cmd.Sources = st.Members[0].Sources
	cmd.Sources[0].Stream = stream
	cmd.Reason, cmd.Evidence = "reviewed move", "final drain"
	if r := applyShadow(t, s, now, cmd); r.Pending {
		t.Fatal("move still pending")
	}
}

func scheduledShadow(t *testing.T, s *RenewalShadow, now, boundary int64, id string, parent bool) {
	t.Helper()
	var cmd RenewalCommand
	if parent {
		cmd = parentCommand(t, s, "scheduled", id)
	} else {
		cmd = action(t, s, "scheduled", id)
		cmd.Target = "in-A"
	}
	cmd.Boundary = boundary
	applyShadow(t, s, now, cmd)
}

func TestShadowRenewalReusesStandaloneWindowWithoutPrebindCharge(t *testing.T) {
	seed := parentSeed()
	seed.Members[0].ContractID = "p"
	seed.Contracts[1].QuotaBytes = 50
	s := shadowFixture(t, seed, t0-10)
	receive(t, s, t0-1, observed("A", 0, 0, 1, 0, 0, 0, 0, true))
	scheduledShadow(t, s, t0, t0, "standalone", false)
	receive(t, s, t0, observed("A", 1, 0, 1, 80, 20, 80, 20, true))
	completeShadowMove(t, s, t0, "parent", "bound")
	u := observed("A", 1, 0, 1, 7, 3, 7, 3, false)
	u.Membership, u.StreamID = "2", "bound"
	receive(t, s, t0, u)
	parentTotal(t, s, RenewalBytes{7, 3})
	cmd := parentCommand(t, s, "catch-up", "buy")
	cmd.Confirm = &RenewalPreview{Revision: cmd.Revision, Period: 1, End: t0, Steps: 1}
	out := applyShadow(t, s, t0, cmd)
	if out.Purchased != 1 || out.Period != 2 {
		t.Fatalf("renewal %+v", out)
	}
	parentTotal(t, s, RenewalBytes{7, 3})
	st := shadowStateAt(t, s)
	if m := st.Members[0]; m.Window != 1 || m.Child.Live != (RenewalBytes{87, 23}) || !st.allow(m) {
		t.Fatalf("wrong window or false quota denial %+v", m)
	}
	var old, active renewalCursor
	if err := s.db.Table("usage_cursor").Where("membership=1 AND window=1").Take(&old).Error; err != nil {
		t.Fatal(err)
	}
	if err := s.db.Table("usage_cursor").Where("membership=2 AND window=1").Take(&active).Error; err != nil {
		t.Fatal(err)
	}
	if !old.Closed || old.Receipt.Period != 0 || active.Closed || active.Receipt.Period != 2 {
		t.Fatalf("membership leaked old=%+v current=%+v", old, active)
	}
}

func addShadowSibling(seed *RenewalSeed, id string) {
	child := seed.Members[0]
	child.ClientID, child.Child.Email, child.Child.Standalone = id, id, "own-"+id
	own := seed.Contracts[0]
	own.ContractID, own.BindingID = child.Child.Standalone, id
	seed.Contracts = append(seed.Contracts, own)
	seed.Members = append(seed.Members, child)
}

func TestShadowParentResetIndependentOfChildOrder(t *testing.T) {
	for _, two := range []bool{false, true} {
		for _, childFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("two=%t/childFirst=%t", two, childFirst), func(t *testing.T) {
				seed := parentSeed()
				seed.Contracts[1].EndMS = t0 + dayMS
				seed.Contracts[1].QuotaBytes = 50
				if two {
					addShadowSibling(&seed, "second")
				}
				s := shadowFixture(t, seed, t0-10)
				// Leave 10 detached bytes in generation zero, then bind again.
				receive(t, s, t0-1, observed("A", 0, 0, 1, 8, 2, 8, 2, true))
				completeShadowMove(t, s, t0-1, "p", "outside")
				applyShadow(t, s, t0-1, action(t, s, "resume", "release"))
				u := observed("A", 0, 0, 1, 1, 4, 1, 4, true)
				u.Membership, u.StreamID = "2", "outside"
				receive(t, s, t0-1, u)
				completeShadowMove(t, s, t0-1, "parent", "back")
				u = observed("A", 0, 0, 1, 30, 10, 30, 10, false)
				u.Membership, u.StreamID = "3", "back"
				receive(t, s, t0-1, u)
				parentTotal(t, s, RenewalBytes{38, 12})
				if !hasStop(shadowStateAt(t, s).Contracts["parent"].Stops, lc.Quota) {
					t.Fatal("expected parent quota stop")
				}
				scheduledShadow(t, s, t0, t0, "first", !childFirst)
				u = observed("A", 1, 0, 1, 3, 4, 3, 4, false)
				u.Membership, u.StreamID = "3", "back"
				receive(t, s, t0, u)
				scheduledShadow(t, s, t0, t0, "second", childFirst)
				scheduledShadow(t, s, t0, t0, "duplicate", true)
				scheduledShadow(t, s, t0, t0-1, "older", true)
				st := shadowStateAt(t, s)
				if c := st.Contracts["parent"]; c.ParentResetGeneration != 1 || len(c.Stops) != 0 {
					t.Fatalf("parent failed to reset once %+v", c)
				}
				for _, m := range st.Members {
					if m.Window != 1 || !st.allow(m) {
						t.Fatalf("wrong window/denial %+v", m)
					}
				}
				parentTotal(t, s, RenewalBytes{3, 4})
				// Late usage after another child opening must still reach generation one.
				applyShadow(t, s, t0, action(t, s, "reset", "child-only"))
				late := observed("A", 1, 1, 2, 5, 5, 2, 1, true)
				late.Membership, late.StreamID = "3", "back"
				receive(t, s, t0, late)
				receive(t, s, t0, late)
				parentTotal(t, s, RenewalBytes{5, 5})
			})
		}
	}
}

func TestShadowParentScheduledResetSealsDetachedUsage(t *testing.T) {
	seed := parentSeed()
	seed.Contracts[1].EndMS = t0 + dayMS
	s := shadowFixture(t, seed, t0-10)
	receive(t, s, t0-1, observed("A", 0, 0, 1, 9, 2, 9, 2, true))
	completeShadowMove(t, s, t0-1, "p", "detached")
	parentTotal(t, s, RenewalBytes{9, 2})
	scheduledShadow(t, s, t0, t0, "account", true)
	parentTotal(t, s, RenewalBytes{})
	if m := shadowStateAt(t, s).Members[0]; m.Window != 0 || m.Child.Live != (RenewalBytes{9, 2}) {
		t.Fatalf("detached window %+v", m)
	}
}

func TestShadowPausedChildrenAllowOnlyConfirmedParentCatchUp(t *testing.T) {
	seed := parentSeed()
	seed.Members[0].Stops = []RenewalStop{{Reason: lc.Manual, Scope: "member", Actor: "operator", Since: 1}}
	addShadowSibling(&seed, "second")
	s := shadowFixture(t, seed, t0-10)
	job := tick("paused")
	job.Contract = "parent"
	if got := applyShadow(t, s, t0, job); got.Spent != 0 {
		t.Fatalf("automatic debit %+v", got)
	}
	cmd := parentCommand(t, s, "catch-up", "buy")
	cmd.Confirm = &RenewalPreview{Revision: cmd.Revision, Period: 1, End: t0, Steps: 1}
	if got := applyShadow(t, s, t0, cmd); got.Spent != 1 || got.End != t0+30*dayMS {
		t.Fatalf("catch-up %+v", got)
	}
	st := shadowStateAt(t, s)
	for _, m := range st.Members {
		if st.allow(m) || !hasStop(m.Stops, lc.Manual) || m.Window != 1 {
			t.Fatalf("unauthorized release %+v", m)
		}
	}
	applyShadow(t, s, t0, action(t, s, "resume", "release-one"))
	st = shadowStateAt(t, s)
	if !st.allow(st.Members[0]) || st.allow(st.Members[1]) {
		t.Fatal("resume did not isolate siblings")
	}
}
