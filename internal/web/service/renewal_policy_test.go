package service

import (
	"errors"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

func TestShadowTopUpAndDelayedResetShareOneOpen(t *testing.T) {
	for _, resetFirst := range []bool{true, false} {
		seed := replaySeed(t0, "A")
		seed.Contracts[0].Spent = 1
		s := shadowFixture(t, seed, t0-10)
		now := t0 + 31*dayMS
		receive(t, s, t0-1, observed("A", 0, 0, 1, 80, 20, 80, 20, false))
		out := applyShadow(t, s, now, tick("short"))
		st := shadowStateAt(t, s)
		if out.Spent != 1 || out.Preview.Steps != 2 || st.Members[0].Window != 0 || !hasStop(st.Contracts["p"].Stops, lc.TruncatedCatchUp) || st.Members[0].Child.Live != (RenewalBytes{80, 20}) {
			t.Fatalf("partial payment %+v", out)
		}
		reset := func() {
			cmd := action(t, s, "scheduled", "reset")
			cmd.Boundary = t0 + 30*dayMS
			applyShadow(t, s, now, cmd)
		}
		if resetFirst {
			reset()
			receive(t, s, now, observed("A", 1, 0, 1, 5, 2, 5, 2, false))
		}
		cmd := action(t, s, "plan", "fund")
		p := seed.Contracts[0].RenewalPolicy
		p.Cap = 3
		cmd.Policy = &p
		preview, err := s.Apply(now, cmd)
		if !errors.Is(err, database.ErrLifecycleConflict) || preview.Preview.Steps != 2 {
			t.Fatalf("unconfirmed spend %v %+v", err, preview)
		}
		cmd.Confirm = &preview.Preview
		paid := applyShadow(t, s, now, cmd)
		if !resetFirst {
			receive(t, s, now, observed("A", 1, 0, 1, 5, 2, 5, 2, false))
			reset()
		}
		if retry := applyShadow(t, s, now+dayMS, cmd); retry != paid {
			t.Fatalf("retry %+v", retry)
		}
		st = shadowStateAt(t, s)
		if paid.Period != 3 || paid.Spent != 3 || paid.End != t0+60*dayMS || st.Members[0].Window != 1 || st.Members[0].Child.Live != (RenewalBytes{5, 2}) || !st.allow(st.Members[0]) || shadowGroup(t, s) != (RenewalBytes{85, 22}) {
			t.Fatalf("reopened or wrong debit %+v %+v", paid, st.Members[0])
		}
	}
}

func TestShadowDeadlineClockAndDisabledNode(t *testing.T) {
	seed := replaySeed(t0, "A")
	s := shadowFixture(t, seed, t0-10)
	disable := action(t, s, "disable-node", "disable")
	disable.Target = "A"
	disable.EnableEpoch = 1
	applyShadow(t, s, t0-1, disable)
	applyShadow(t, s, t0, tick("charged"))
	r, err := s.Review(t0, "m", "in-A")
	if err != nil || r.Contract.Spent != 1 || r.LinkEnabled || r.CutoffMS != 0 {
		t.Fatalf("D11 %+v %v", r, err)
	}
	enable := action(t, s, "enable-node", "enable")
	enable.Target = "A"
	enable.EnableEpoch = 2
	applyShadow(t, s, t0, enable)
	r, err = s.Review(t0, "m", "in-A")
	if err != nil || r.CutoffMS != t0+30000 || r.UsableUntilMS != t0+28000 {
		t.Fatalf("lease prediction %+v %v", r, err)
	}
	back := action(t, s, "deadline", "back")
	back.End = t0 - 500
	applyShadow(t, s, t0, back)
	applyShadow(t, s, t0, tick("paused"))
	c := shadowStateAt(t, s).Contracts["p"]
	if c.Spent != 1 || c.EndMS != t0-500 || !hasStop(c.Stops, lc.Manual) || !hasStop(c.Stops, lc.Expiry) {
		t.Fatalf("revoke rounded %+v", c)
	}
	applyShadow(t, s, t0-1, tick("backwards"))
	if !shadowStateAt(t, s).Contracts["p"].quarantined() {
		t.Fatal("clock regression released")
	}
}

func TestShadowFirstUseIncludesOfflineChildSource(t *testing.T) {
	seed := replaySeed(t0, "A", "B")
	c := &seed.Contracts[0]
	c.RenewalDeadline = RenewalDeadline{DelayedMS: 20000, ActivationPeriod: new(int64(1)), ActivationVersion: 2}
	for i := range seed.Members[0].Sources {
		seed.Members[0].Sources[i].EnrolledMS = t0 - 10000
	}
	s := shadowFixture(t, seed, t0-10)
	r, err := s.Review(t0, "m", "in-A")
	if err != nil || r.CutoffMS != t0+10000 {
		t.Fatalf("offline watermark %+v %v", r, err)
	}
	applyShadow(t, s, t0, action(t, s, "stop", "stop"))
	for _, target := range []string{"A", "B"} {
		u := observed(target, 0, 0, 1, 1, 0, 1, 0, false)
		u.ActivationPeriod = new("1")
		u.ActivationVersion = "2"
		u.FirstUseMS = decimal(t0 - 3000)
		if target == "B" {
			u.FirstUseMS = decimal(t0 - 7000)
		}
		receive(t, s, t0, u)
	}
	applyShadow(t, s, t0+20000, tick("late"))
	st := shadowStateAt(t, s)
	if st.Contracts["p"].EndMS != t0+13000 || st.Contracts["p"].Spent != 0 || st.allow(st.Members[0]) {
		t.Fatalf("late evidence %+v", st.Contracts["p"])
	}
}

func TestShadowPurgeRequiresSettlementAndDenial(t *testing.T) {
	seed := replaySeed(t0, "A")
	seed.Contracts[0].Spent = 2
	s := shadowFixture(t, seed, t0-10)
	applyShadow(t, s, t0, tick("spent"))
	cmd := action(t, s, "purge", "delete")
	cmd.Reason = "terminal"
	cmd.Evidence = "cutoff"
	if _, err := s.Apply(t0, cmd); !errors.Is(err, database.ErrLifecycleConflict) {
		t.Fatalf("unsettled delete %v", err)
	}
	receive(t, s, t0, observed("A", 0, 0, 1, 10, 2, 10, 2, true))
	if _, err := s.Apply(t0, cmd); !errors.Is(err, database.ErrLifecycleConflict) {
		t.Fatalf("missing ack %v", err)
	}
	confirmAll(t, s, 1)
	out := applyShadow(t, s, t0, cmd)
	if retry := applyShadow(t, s, t0, cmd); retry != out {
		t.Fatalf("delete retry %+v", retry)
	}
	st := shadowStateAt(t, s)
	if !st.Members[0].Deleted || !st.Contracts["p"].Deleted || shadowGroup(t, s) != (RenewalBytes{10, 2}) {
		t.Fatal("not retired or group lost")
	}
}

func TestShadowCalendarReplayAgainstLegacy(t *testing.T) {
	end := time.Date(2024, 1, 31, 0, 0, 0, 0, time.UTC).UnixMilli()
	for _, tc := range []struct {
		mode        string
		value, days int
	}{{"month", 31, 29}, {"week", 7, 4}, {"interval", 30, 30}} {
		seed := replaySeed(end, "A")
		seed.Contracts[0].Mode, seed.Contracts[0].Value = tc.mode, tc.value
		s := shadowFixture(t, seed, end-1)
		out := applyShadow(t, s, end, tick("due"))
		interval, month, week := seed.Contracts[0].schedule()
		legacy := nextClientRenewal(end, interval, month, week, time.UTC)
		if out.End != legacy || out.End != end+int64(tc.days)*dayMS || out.Spent != 1 {
			t.Fatalf("%s legacy=%d shadow=%+v", tc.mode, legacy, out)
		}
	}
}
