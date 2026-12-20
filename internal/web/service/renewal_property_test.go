package service

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

// The oracle counts individual midnight crossings and unique reports.
// It never calls the calendar, reducer or accounting helpers.
func FuzzRenewalConservation(f *testing.F) {
	f.Add([]byte{0})
	f.Add([]byte{0, 1, 5, 4, 2, 3, 9, 1, 6, 7, 3, 0, 1, 3, 4})
	f.Add([]byte{3, 0, 1, 3, 6, 9, 7, 8, 3, 4, 1, 4, 2, 6})
	f.Add(append(bytes.Repeat([]byte{5}, 32), 4, 8, 0))
	template := conservationFixture(f)
	f.Fuzz(func(t *testing.T, trace []byte) { checkRenewalTrace(t, fuzzShadow(t, template), trace) })
}

func TestShadowGeneratedTraces(t *testing.T) {
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, 77))
		trace := make([]byte, 24)
		for i := range trace {
			trace[i] = byte(rng.Uint32())
		}
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			checkRenewalTrace(t, conservationFixture(t), trace)
		})
	}
}

// Each native fuzz worker reuses a migrated fixture. Roll back the whole
// input, including journal entries, after exercising the real transactions.
func fuzzShadow(t *testing.T, template *RenewalShadow) *RenewalShadow {
	t.Helper()
	replay := *template
	replay.db = template.db.Begin()
	if replay.db.Error != nil {
		t.Fatal(replay.db.Error)
	}
	t.Cleanup(func() {
		if err := replay.db.Rollback().Error; err != nil {
			t.Error(err)
		}
	})
	return &replay
}

func conservationFixture(t testing.TB) *RenewalShadow {
	t.Helper()
	seed := replaySeed(t0, "A", "B")
	seed.Contracts[0].Value = 1
	seed.Contracts[0].Cap = 5
	seed.Contracts[0].QuotaBytes = 17
	return shadowFixture(t, seed, t0-10)
}

func checkRenewalTrace(t *testing.T, s *RenewalShadow, trace []byte) {
	if len(trace) > 40 {
		trace = trace[:40]
	}
	now, end := t0-1, t0
	var spent, window int64
	var live, all, group RenewalBytes
	var stopped, quarantined bool
	type stream struct {
		source string
		w      int64
	}
	totals := map[stream]RenewalBytes{}
	sequences := map[stream]int64{}
	var priorRev, priorMember int64
	for i, b := range trace {
		id := fmt.Sprintf("step-%d", i)
		// No report in this trace is final. The initial window also
		// counts toward the 32 unsettled windows per source in §5.1.
		full := window+1 == 32
		switch b % 10 {
		case 0, 1, 9:
			source := "A"
			if b%10 == 1 {
				source = "B"
			}
			w := window
			if b%10 == 9 && w > 0 {
				w--
			}
			key := stream{source, w}
			v := totals[key]
			du, dd := int64(b%11)+1, int64(b%7)
			v.Up += du
			v.Down += dd
			seq := sequences[key]
			u := observed(source, w, seq, seq+1, v.Up, v.Down, du, dd, false)
			receive(t, s, now, u)
			receive(t, s, now, u)
			sequences[key]++
			totals[key] = v
			all.Up += du
			all.Down += dd
			group.Up += du
			group.Down += dd
			if w == window {
				live.Up += du
				live.Down += dd
			}
		case 2:
			cmd := action(t, s, "stop", id)
			r := applyShadow(t, s, now, cmd)
			if applyShadow(t, s, now, cmd) != r {
				t.Fatal("lost stop result")
			}
			stopped = true
		case 3, 4:
			now += int64(b%4+1) * dayMS
			candidate, k := end, int64(0)
			for candidate <= now {
				candidate += dayMS
				k++
			}
			if !stopped && !quarantined && k > 0 && k+spent <= 5 {
				if full {
					quarantined = true
				} else {
					spent += k
					end = candidate
					window++
					live = RenewalBytes{}
				}
			}
			cmd := tick(id)
			r := applyShadow(t, s, now, cmd)
			if applyShadow(t, s, now, cmd) != r {
				t.Fatal("lost purchase result")
			}
		case 5:
			cmd := action(t, s, "reset", id)
			if full {
				for range 2 {
					if _, err := s.Apply(now, cmd); !errors.Is(err, database.ErrLifecycleConflict) {
						t.Fatalf("unsettled window overflow %v", err)
					}
				}
				break
			}
			applyShadow(t, s, now, cmd)
			applyShadow(t, s, now, cmd)
			live = RenewalBytes{}
			window++
		case 6:
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
		case 7:
			if now < end {
				applyShadow(t, s, now, action(t, s, "resume", id))
				stopped = false
			}
		case 8:
			cmd := action(t, s, "deadline", id)
			cmd.End = now + dayMS
			if quarantined {
				if _, err := s.Apply(now, cmd); !errors.Is(err, database.ErrLifecycleConflict) {
					t.Fatalf("quarantine bypass %v", err)
				}
				break
			}
			applyShadow(t, s, now, cmd)
			end = cmd.End
		}
		st := shadowStateAt(t, s)
		c, m := st.Contracts["p"], st.Members[0]
		if c.quarantined() != quarantined || hasStop(c.Stops, lc.Manual) != stopped {
			t.Fatalf("prefix %v: manual=%t quarantine=%t, got %+v", trace[:i+1], stopped, quarantined, c.Stops)
		}
		if c.Revision < priorRev || m.MemberRevision < priorMember || c.Spent != spent || c.Period != 1+spent || c.EndMS != end || window != m.Window || m.Child.Live != live || m.Child.Lifetime != all || shadowGroup(t, s) != group || st.allow(m) != (!stopped && now < end && live.Up+live.Down < 17) {
			t.Fatalf("prefix %v: paid=%d end=%d w=%d live=%v all=%v group=%v manual=%v; got %+v %+v group=%v", trace[:i+1], spent, end, window, live, all, group, stopped, c, m, shadowGroup(t, s))
		}
		var hist RenewalBytes
		if err := s.db.Raw("SELECT coalesce(sum(up),0) up,coalesce(sum(down),0) down FROM (SELECT up,down FROM traffic_hourlies UNION ALL SELECT up,down FROM usage_pending)").Scan(&hist).Error; err != nil || hist != all {
			t.Fatalf("history %v want %v: %v", hist, all, err)
		}
		priorRev, priorMember = c.Revision, m.MemberRevision
	}
	confirmAll(t, s, 2)
	confirmAll(t, s, 0)
}

func TestShadowSerializedStopAndPurchase(t *testing.T) {
	for _, stopFirst := range []bool{true, false} {
		s := shadowFixture(t, replaySeed(t0, "A"), t0-10)
		stop := action(t, s, "stop", "pause")
		if stopFirst {
			applyShadow(t, s, t0, stop)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				<-start
				if _, err := s.Apply(t0, tick(decimal(int64(i)))); err != nil {
					t.Errorf("race %v", err)
				}
			})
		}
		close(start)
		wg.Wait()
		if !stopFirst {
			if _, err := s.Apply(t0, stop); !errors.Is(err, database.ErrLifecycleConflict) {
				t.Fatalf("stale stop %v", err)
			}
			applyShadow(t, s, t0, action(t, s, "stop", "retry"))
		}
		st := shadowStateAt(t, s)
		c := st.Contracts["p"]
		if !hasStop(c.Stops, lc.Manual) || st.allow(st.Members[0]) || stopFirst && c.Spent != 0 || !stopFirst && c.Spent != 1 {
			t.Fatalf("stopFirst=%t: %+v", stopFirst, c)
		}
	}
}

// Generate both sides of the membership and reset boundaries. Only the
// second report is bound, regardless of who opened the winning window.
func FuzzRenewalAccountConservation(f *testing.F) {
	for flags := range uint8(8) {
		f.Add(flags, uint8(80), uint8(20), uint8(7), uint8(3))
	}
	seed := parentSeed()
	seed.Members[0].ContractID = "p"
	seed.Contracts[0].RenewalDeadline = RenewalDeadline{DelayedMS: dayMS, ActivationPeriod: new(int64(1)), ActivationVersion: 1}
	template := shadowFixture(f, seed, t0-10)
	f.Fuzz(func(t *testing.T, flags, priorUp, priorDown, up, down uint8) {
		s := fuzzShadow(t, template)
		standaloneFirst, parentFirst, renewFirst := flags&1 != 0, flags&2 != 0, flags&4 != 0
		window := int64(0)
		if standaloneFirst {
			idle := observed("A", 0, 0, 1, 0, 0, 0, 0, true)
			idle.ActivationPeriod, idle.ActivationVersion = new("1"), "1"
			receive(t, s, t0-1, idle)
			scheduledShadow(t, s, t0, t0, "own", false)
			window++
		}
		first := t0 - 2 - int64(flags)
		report := func(stream, membership string, w, upload, download int64, final bool) {
			u := observed("A", w, 0, 1, upload, download, upload, download, final)
			u.Membership, u.StreamID = membership, stream
			u.ActivationPeriod, u.ActivationVersion, u.FirstUseMS = new("1"), "1", decimal(first)
			receive(t, s, t0, u)
			receive(t, s, t0, u)
		}
		report("sA", "1", window, int64(priorUp), int64(priorDown), true)
		completeShadowMove(t, s, t0, "parent", "bound")
		parentTotal(t, s, RenewalBytes{})
		reset := func() { scheduledShadow(t, s, t0, t0, "parent-reset", true) }
		if parentFirst {
			reset()
		} else {
			scheduledShadow(t, s, t0, t0, "child-reset", false)
		}
		report("bound", "2", 1, int64(up), int64(down), false)
		earned := RenewalBytes{int64(up), int64(down)}
		parentTotal(t, s, earned)
		gate := action(t, s, "disable-node", "disabled")
		gate.Target, gate.EnableEpoch = "A", 1
		applyShadow(t, s, t0, gate)
		renew := func() {
			cmd := parentCommand(t, s, "catch-up", "pay")
			cmd.Confirm = &RenewalPreview{Revision: cmd.Revision, Period: 1, End: t0, Steps: 1}
			r := applyShadow(t, s, t0, cmd)
			if r.Purchased != 1 || applyShadow(t, s, t0, cmd) != r {
				t.Fatalf("unstable purchase %+v", r)
			}
		}
		if renewFirst {
			renew()
		}
		if parentFirst {
			scheduledShadow(t, s, t0, t0, "child-reset", false)
		} else {
			reset()
		}
		if !renewFirst {
			renew()
		}
		scheduledShadow(t, s, t0, t0, "parent-retry", true)
		r, err := s.Review(t0, "m", "in-A")
		if err != nil {
			t.Fatal(err)
		}
		total := RenewalBytes{int64(priorUp) + int64(up), int64(priorDown) + int64(down)}
		live := earned
		if standaloneFirst {
			live = total
		}
		if r.LinkEnabled || r.CutoffMS != 0 || !r.PolicyAllows || r.Contract.ParentResetGeneration != 1 || r.Contract.Spent != 1 || r.ParentUsage != earned || r.Member.Window != 1 || r.Member.Membership != 2 || r.Member.Child.Live != live || r.Member.Child.Lifetime != total || shadowGroup(t, s) != total {
			t.Fatalf("flags=%d bound=%v live=%v total=%v got %+v", flags, earned, live, total, r)
		}
		if own := shadowStateAt(t, s).Contracts["p"]; own.FirstUseMS != first || own.EndMS != first+dayMS || own.Spent != 0 {
			t.Fatalf("lost first use %+v", own)
		}
	})
}
