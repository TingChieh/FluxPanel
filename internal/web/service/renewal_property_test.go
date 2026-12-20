package service

import (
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
	f.Add([]byte{0, 1, 5, 4, 2, 3, 9, 1, 6, 7, 3, 0, 1, 3, 4})
	f.Add([]byte{3, 0, 1, 3, 6, 9, 7, 8, 3, 4, 1, 4, 2, 6})
	f.Fuzz(checkRenewalTrace)
}

func TestShadowGeneratedTraces(t *testing.T) {
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, 77))
		trace := make([]byte, 24)
		for i := range trace {
			trace[i] = byte(rng.Uint32())
		}
		t.Run(fmt.Sprint(seed), func(t *testing.T) { checkRenewalTrace(t, trace) })
	}
}

func checkRenewalTrace(t *testing.T, trace []byte) {
	if len(trace) > 40 {
		trace = trace[:40]
	}
	seed := replaySeed(t0, "A", "B")
	seed.Contracts[0].Value = 1
	seed.Contracts[0].Cap = 5
	seed.Contracts[0].QuotaBytes = 17
	s := shadowFixture(t, seed, t0-10)
	now, end := t0-1, t0
	var spent, window int64
	var live, all, group RenewalBytes
	var stopped bool
	type stream struct {
		source string
		w      int64
	}
	totals := map[stream]RenewalBytes{}
	sequences := map[stream]int64{}
	var priorRev, priorMember int64
	for i, b := range trace {
		id := fmt.Sprintf("step-%d", i)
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
			if !stopped && k > 0 && k+spent <= 5 {
				spent += k
				end = candidate
				window++
				live = RenewalBytes{}
			}
			cmd := tick(id)
			r := applyShadow(t, s, now, cmd)
			if applyShadow(t, s, now, cmd) != r {
				t.Fatal("lost purchase result")
			}
		case 5:
			cmd := action(t, s, "reset", id)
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
			applyShadow(t, s, now, cmd)
			end = cmd.End
		}
		st := shadowStateAt(t, s)
		c, m := st.Contracts["p"], st.Members[0]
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
