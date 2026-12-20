package service

import (
	"encoding/json"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

const (
	t0    = int64(1728000000000)
	dayMS = int64(86400000)
)

func replaySeed(end int64, targets ...string) RenewalSeed {
	c := RenewalContract{ContractID: "p", Role: "master", Kind: "standalone", BindingID: "m", Period: 1, Revision: 1, RenewalDeadline: RenewalDeadline{EndMS: end}, RenewalPolicy: RenewalPolicy{Mode: "interval", Value: 30, Zone: "UTC", Cap: 2, Armed: true}}
	m := RenewalMember{ClientID: "m", ContractID: "p", Membership: 1, MemberRevision: 1, Child: RenewalChild{Email: "alice", Group: "g", Standalone: "p"}}
	seed := RenewalSeed{Contracts: []RenewalContract{c}}
	for i, target := range targets {
		id := "in-" + target
		src := RenewalSource{ID: target, Stream: "s" + target, Enrollment: "origin-" + target, EnrolledMS: 1, Links: []RenewalLink{{InboundID: id, Settings: json.RawMessage(`{"id":"33333333-3333-3333-3333-333333333333","flow":"xtls-rprx-vision"}`)}}}
		m.Sources = append(m.Sources, src)
		seed.Inbounds = append(seed.Inbounds, RenewalInbound{ID: id, Node: int64(i + 1), Target: target, Boot: "boot", EnableEpoch: 1, Config: lc.LifecycleInbound{Enable: true, Settings: `{"clients":[],"decryption":"none"}`, Tag: id, Port: 443, Protocol: "vless", TrafficReset: "never", ShareAddrStrategy: "node", ExpiryTime: "0", Total: "0", StreamSettings: "{}", Sniffing: "{}"}})
	}
	seed.Members = []RenewalMember{m}
	return seed
}

func shadowFixture(t testing.TB, seed RenewalSeed, at int64) *RenewalShadow {
	t.Helper()
	s, err := NewRenewalShadow("master", 4, at, seed)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func shadowStateAt(t *testing.T, s *RenewalShadow) *shadowState {
	t.Helper()
	st, err := s.load(s.db)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func tick(id string) RenewalCommand {
	return RenewalCommand{Authority: "master", Epoch: 4, Contract: "p", Actor: "scheduler", Action: "tick", ID: id}
}

func action(t *testing.T, s *RenewalShadow, name, id string) RenewalCommand {
	t.Helper()
	st := shadowStateAt(t, s)
	m := st.Members[0]
	return RenewalCommand{Authority: "master", Epoch: 4, Contract: m.ContractID, Actor: "admin", Action: name, ID: id, Revision: st.Contracts[m.ContractID].Revision, Client: m.ClientID, MemberRevision: m.MemberRevision}
}

func applyShadow(t *testing.T, s *RenewalShadow, now int64, cmd RenewalCommand) RenewalResult {
	t.Helper()
	out, err := s.Apply(now, cmd)
	if err != nil {
		t.Fatalf("%+v at %d: %v", cmd, now, err)
	}
	return out
}

func shadowGroup(t *testing.T, s *RenewalShadow) RenewalBytes {
	t.Helper()
	var g model.ClientGroup
	if err := s.db.Where("name='g'").Find(&g).Error; err != nil {
		t.Fatal(err)
	}
	var live RenewalBytes
	if err := s.db.Raw("SELECT coalesce(sum(up),0) AS up,coalesce(sum(down),0) AS down FROM client_traffics").Scan(&live).Error; err != nil {
		t.Fatal(err)
	}
	return RenewalBytes{live.Up - g.ResetUp, live.Down - g.ResetDown}
}

func observed(source string, window, base, seq, up, down, du, dd int64, final bool) lc.LifecycleUsage {
	return lc.LifecycleUsage{ClientID: "m", SourceID: source, StreamID: "s" + source, Membership: "1", Window: decimal(window), BaseSeq: decimal(base), Seq: decimal(seq), Up: decimal(up), Down: decimal(down), CollectedMS: decimal(t0 - 2), FirstUseMS: "0", ActivationVersion: "0", NoUseThroughMS: "0", Final: final, Hours: []lc.LifecycleHour{{StartMS: decimal(t0 - 3600000), InboundID: new("in-" + source), Up: decimal(du), Down: decimal(dd)}}}
}

func settleShadow(t *testing.T, s *RenewalShadow, now int64, u lc.LifecycleUsage) error {
	t.Helper()
	peer := lc.LifecyclePeer{V: 1, AuthorityID: "master", Epoch: "4", BootID: "boot", TargetID: u.SourceID}
	snap := lc.LifecycleSnapshot{LifecyclePeer: peer, MeasurementID: "clock", ReceiveMS: u.CollectedMS, ReplyMS: u.CollectedMS, Applied: []lc.LifecycleApplied{}, FinalAcks: []lc.LifecycleFinalAck{}, Usage: []lc.LifecycleUsage{u}}
	raw, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Settle(now, SourceProof{Peer: peer, Enrollment: "origin-" + u.SourceID, CollectorEpoch: 1, Sample: unsigned(u.Seq)}, raw)
	return err
}

func receive(t *testing.T, s *RenewalShadow, now int64, u lc.LifecycleUsage) {
	t.Helper()
	if err := settleShadow(t, s, now, u); err != nil {
		t.Fatalf("%+v: %v", u, err)
	}
}

func TestShadowO1OnlyAuthorityBuys(t *testing.T) {
	for _, capCount := range []int64{1, 2} {
		for _, before := range []bool{true, false} {
			seed := replaySeed(t0, "A")
			seed.Contracts[0].Cap = capCount
			s := shadowFixture(t, seed, t0-10)
			u := observed("A", 0, 0, 1, 5, 2, 5, 2, false)
			if before {
				receive(t, s, t0-1, u)
			}
			applyShadow(t, s, t0, tick("first"))
			receive(t, s, t0, u)
			applyShadow(t, s, t0+1, tick("next"))
			st := shadowStateAt(t, s)
			c, m := st.Contracts["p"], st.Members[0]
			if c.Spent != 1 || c.Period != 2 || c.EndMS != t0+30*dayMS || m.Window != 1 || !st.allow(m) || m.Child.Live != (RenewalBytes{}) || m.Child.Lifetime != (RenewalBytes{5, 2}) {
				t.Fatalf("cap=%d early=%v: %+v %+v", capCount, before, c, m)
			}
			rows, err := s.Pending()
			if err != nil || len(rows) != 1 || rows[0].Generation != 2 {
				t.Fatalf("outbox %+v %v", rows, err)
			}
		}
	}
}
