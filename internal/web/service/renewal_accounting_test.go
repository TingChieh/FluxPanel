package service

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

func confirmAll(t *testing.T, s *RenewalShadow, want int) []lc.LifecycleApply {
	t.Helper()
	rows, err := s.Pending()
	if err != nil || len(rows) != want {
		t.Fatalf("pending=%d want=%d %v", len(rows), want, err)
	}
	var all []lc.LifecycleApply
	for _, r := range rows {
		var a lc.LifecycleApply
		if err = lc.Decode(r.Content, &a); err != nil {
			t.Fatal(err)
		}
		cfg := a.Lifecycle
		if len(cfg.InitialLeases) != 0 {
			t.Fatal("shadow grant")
		}
		if err = s.Confirm(cfg.LifecyclePeer, lc.LifecycleApplied{InboundID: r.InboundID, Generation: cfg.Generation, Digest: a.Digest, Runtime: "ready"}); err != nil {
			t.Fatal(err)
		}
		all = append(all, a)
	}
	return all
}

func TestShadowO2ConservesEachDirection(t *testing.T) {
	for _, mode := range []string{"mixed", "remote", "local"} {
		t.Run(mode, func(t *testing.T) {
			seed := replaySeed(t0, "A", "B")
			if mode != "remote" {
				seed.Inbounds[0].Node = 0
			}
			if mode == "local" {
				seed.Inbounds = seed.Inbounds[:1]
				seed.Members[0].Sources = seed.Members[0].Sources[:1]
				seed.Contracts[0].Role = "local"
			}
			twin := seed.Inbounds[0]
			twin.ID = "other"
			twin.Config.Tag = "other"
			seed.Inbounds = append(seed.Inbounds, twin)
			src := &seed.Members[0].Sources[0]
			link := src.Links[0]
			link.InboundID = twin.ID
			src.Links = append(src.Links, link)
			s := shadowFixture(t, seed, t0-10)
			n := len(seed.Inbounds)
			confirmAll(t, s, n)
			check := func(live, all RenewalBytes) {
				t.Helper()
				m := shadowStateAt(t, s).Members[0]
				if m.Child.Live != live || m.Child.Lifetime != all || shadowGroup(t, s) != all {
					t.Fatalf("live/lifetime/group %v/%v/%v want %v/%v", m.Child.Live, m.Child.Lifetime, shadowGroup(t, s), live, all)
				}
				var ledger RenewalBytes
				if err := s.db.Raw("SELECT sum(up) up,sum(down) down FROM (SELECT up,down FROM usage_pending UNION ALL SELECT up,down FROM traffic_hourlies)").Scan(&ledger).Error; err != nil || ledger != all {
					t.Fatalf("ledger %v %v", ledger, err)
				}
			}
			a := observed("A", 0, 0, 1, 60, 10, 60, 10, false)
			b := observed("B", 0, 0, 1, 20, 10, 20, 10, false)
			if mode == "local" {
				a = observed("A", 0, 0, 1, 80, 20, 80, 20, false)
			} else {
				receive(t, s, t0-1, b)
			}
			receive(t, s, t0-1, a)
			receive(t, s, t0-1, a)
			check(RenewalBytes{80, 20}, RenewalBytes{80, 20})
			confirmAll(t, s, 0)
			applyShadow(t, s, t0, tick("due"))
			for _, d := range confirmAll(t, s, n) {
				if len(d.Lifecycle.Members) != 1 || d.Lifecycle.Members[0].Window != "1" || !d.Lifecycle.Members[0].Allow || !strings.Contains(d.Inbound.Settings, "xtls-rprx-vision") || !strings.Contains(d.Inbound.Settings, decimal(t0+30*dayMS)) {
					t.Fatalf("stale sibling %+v", d)
				}
			}
			if mode != "local" {
				receive(t, s, t0, b)
			}
			check(RenewalBytes{}, RenewalBytes{80, 20})
			next := observed("A", 1, 0, 2, 5, 2, 5, 2, false)
			receive(t, s, t0, next)
			receive(t, s, t0, next)
			check(RenewalBytes{5, 2}, RenewalBytes{85, 22})
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			late := observed("B", 0, 1, 2, 23, 10, 3, 0, true)
			if mode == "local" {
				late = observed("A", 0, 1, 3, 83, 20, 3, 0, true)
			}
			receive(t, s, t0, late)
			receive(t, s, t0, late)
			check(RenewalBytes{5, 2}, RenewalBytes{88, 22})
			seq := int64(3)
			if mode == "local" {
				seq = 4
			}
			receive(t, s, t0, observed("A", 1, 2, seq, 9, 2, 4, 0, false))
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			check(RenewalBytes{9, 2}, RenewalBytes{92, 22})
			confirmAll(t, s, 0)
		})
	}
}

func TestShadowQuotaAndManualSurviveIndependentReset(t *testing.T) {
	seed := replaySeed(t0, "A", "B")
	seed.Contracts[0].QuotaBytes = 100
	s := shadowFixture(t, seed, t0-10)
	receive(t, s, t0-1, observed("A", 0, 0, 1, 60, 10, 60, 10, false))
	receive(t, s, t0-1, observed("B", 0, 0, 1, 20, 10, 20, 10, false))
	st := shadowStateAt(t, s)
	if st.allow(st.Members[0]) || !hasStop(st.Contracts["p"].Stops, lc.Quota) {
		t.Fatalf("aggregate did not stop: %+v", st.Contracts["p"])
	}
	cmd := action(t, s, "stop", "pause")
	out := applyShadow(t, s, t0-1, cmd)
	applyShadow(t, s, t0-1, action(t, s, "reset", "independent"))
	if retry := applyShadow(t, s, t0, cmd); out != retry {
		t.Fatalf("retry changed %+v -> %+v", out, retry)
	}
	applyShadow(t, s, t0, tick("due"))
	c := shadowStateAt(t, s).Contracts["p"]
	if c.Spent != 0 || len(c.Stops) != 2 || !hasStop(c.Stops, lc.Manual) || !hasStop(c.Stops, lc.Expiry) {
		t.Fatalf("pause lost %+v", c)
	}
	cmd.Action = "resume"
	if _, err := s.Apply(t0, cmd); !errors.Is(err, database.ErrLifecycleConflict) {
		t.Fatalf("reused id %v", err)
	}
	resume := action(t, s, "resume", "review")
	resume.Confirm = &RenewalPreview{c.Revision, 1, t0, 1}
	if got, err := s.Apply(t0+30*dayMS, resume); !errors.Is(err, database.ErrLifecycleConflict) || got.Preview.Steps != 2 {
		t.Fatalf("stale preview %+v %v", got, err)
	}
	if !reflect.DeepEqual(c, shadowStateAt(t, s).Contracts["p"]) {
		t.Fatal("partial release")
	}
}

func TestShadowAtomicRollbackAndGroupSeal(t *testing.T) {
	s := shadowFixture(t, replaySeed(t0, "A", "B"), t0-10)
	receive(t, s, t0-1, observed("A", 0, 0, 1, 7, 1, 7, 1, false))
	before := shadowStateAt(t, s)
	if err := s.db.Exec("CREATE TRIGGER fail_delivery BEFORE UPDATE ON desired_inbound WHEN NEW.target_id='B' BEGIN SELECT RAISE(ABORT,'outbox fault'); END").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(t0, tick("retry")); err == nil || !strings.Contains(err.Error(), "outbox fault") {
		t.Fatalf("fault: %v", err)
	}
	if !reflect.DeepEqual(before, shadowStateAt(t, s)) || shadowGroup(t, s) != (RenewalBytes{7, 1}) {
		t.Fatal("state leaked")
	}
	if err := s.db.Exec("DROP TRIGGER fail_delivery").Error; err != nil {
		t.Fatal(err)
	}
	applyShadow(t, s, t0, tick("retry"))
	applyShadow(t, s, t0, action(t, s, "group-reset", "seal"))
	receive(t, s, t0, observed("A", 0, 1, 2, 12, 2, 5, 1, true))
	if shadowGroup(t, s) != (RenewalBytes{}) || shadowStateAt(t, s).Members[0].Child.Lifetime != (RenewalBytes{12, 2}) {
		t.Fatal("rebooked sealed bytes")
	}
}

func TestShadowConflictingReceiptFencesOnce(t *testing.T) {
	for _, kind := range []string{"dip", "gap", "collision", "future", "binding"} {
		t.Run(kind, func(t *testing.T) {
			s := shadowFixture(t, replaySeed(t0, "A"), t0-10)
			u := observed("A", 0, 0, 1, 9, 3, 9, 3, false)
			receive(t, s, t0-1, u)
			switch kind {
			case "dip":
				u = observed("A", 0, 1, 2, 8, 3, 0, 0, false)
			case "gap":
				u = observed("A", 0, 2, 3, 10, 3, 1, 0, false)
			case "collision":
				u.Final = true
			case "future":
				u.Window = "2"
			case "binding":
				u = observed("A", 0, 1, 2, 10, 3, 1, 0, false)
				u.Hours[0].LandingTag = "forged"
			}
			for range 2 {
				if err := settleShadow(t, s, t0-1, u); !errors.Is(err, errSourceConflict) {
					t.Fatalf("%s: %v", kind, err)
				}
			}
			applyShadow(t, s, t0, tick("due"))
			st := shadowStateAt(t, s)
			if !st.Members[0].quarantined() || st.Contracts["p"].Spent != 0 || st.Members[0].Child.Live != (RenewalBytes{9, 3}) {
				t.Fatalf("unsafe state %+v", st)
			}
			pending, err := s.Pending()
			if err != nil || len(pending) != 1 {
				t.Fatalf("pending %d %v", len(pending), err)
			}
			var a lc.LifecycleApply
			if err = json.Unmarshal(pending[0].Content, &a); err != nil || len(a.Lifecycle.Members) != 0 || len(a.Lifecycle.Removed) != 1 || strings.Contains(a.Inbound.Settings, "alice") {
				t.Fatalf("unsafe projection %v %+v", err, a)
			}
		})
	}
}
