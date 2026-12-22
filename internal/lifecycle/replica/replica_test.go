package replica

import (
	"encoding/json"
	"errors"
	"testing"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

const testBoot = "b7"

func newStore(t *testing.T, mode string) (*Store, *gorm.DB) {
	t.Helper()
	db, err := database.NewLifecycleShadow()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool, err := db.DB()
		if err == nil {
			_ = pool.Close()
		}
	})
	if err := db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',1,NULL,'prepaired',?,?,4,?,'client-lifecycle-v1','','{}',NULL)`,
		wirecodec.Sha256Hex([]byte("once")), 1_800_000_000_000+600000, mode).Error; err != nil {
		t.Fatal(err)
	}
	clock, err := NewClock(testBoot)
	if err != nil {
		t.Fatal(err)
	}
	store, err := New(db, clock)
	if err != nil {
		t.Fatal(err)
	}
	return store, db
}

func enroll(t *testing.T, s *Store, requestID string) lc.LifecycleEnrollment {
	t.Helper()
	reply, err := s.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: requestID, Nonce: "once", Capability: lc.Capability},
		1_800_000_000_000, 1_800_000_000_005)
	if err != nil {
		t.Fatalf("enroll: %v", err)
	}
	return reply
}

type memberOption func(*lc.LifecycleMember)

func withStop(reason lc.StopReason, scope string, since string) memberOption {
	return func(m *lc.LifecycleMember) {
		m.Stops = append(m.Stops, lc.LifecycleStop{Reason: reason, Scope: scope, Since: since})
		m.Allow = false
	}
}

func applyFor(t *testing.T, generation, enableEpoch string, m lc.LifecycleMember, grants []lc.LifecycleGrant) lc.LifecycleApply {
	t.Helper()
	members := []lc.LifecycleMember{}
	clients := []map[string]any{}
	if m.ClientID != "" {
		members = append(members, m)
		clients = append(clients, map[string]any{"email": m.Email, "enable": m.Allow, "id": "0b6d5c2e-7c1a-4f4e-9d3b-000000000000", "totalGB": 1000})
	}
	settings, err := json.Marshal(map[string]any{"clients": clients})
	if err != nil {
		t.Fatal(err)
	}
	if grants == nil {
		grants = []lc.LifecycleGrant{}
	}
	a := lc.LifecycleApply{
		Inbound: lc.LifecycleInbound{
			Total: "0", ExpiryTime: "0", Port: 443, Protocol: "vless", Enable: true, Tag: "t",
			ShareAddrStrategy: "node", Settings: string(settings), StreamSettings: "{}", Sniffing: "{}", TrafficReset: "never",
		},
		Lifecycle: lc.LifecycleConfig{
			LifecyclePeer: lc.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", BootID: testBoot},
			InboundID:     "i9", Generation: generation, Operation: "replace", Enabled: true, EnableEpoch: enableEpoch,
			Members: members, Removed: []lc.LifecycleRemoval{}, InitialLeases: grants,
		},
	}
	if a.Digest, err = a.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	if err = lc.Decode(raw, &a); err != nil {
		t.Fatalf("fixture rejected by the wire contract: %v", err)
	}
	return a
}

func member(revision string, options ...memberOption) lc.LifecycleMember {
	m := lc.LifecycleMember{
		ClientID: "c7", Email: "cycle", Membership: "1", ContractID: "p1", Kind: "standalone", Owner: "master",
		Revision: "1", MemberRevision: revision, Period: "1", Window: "0", EndMS: "0", DelayedMS: "0", ActivationVersion: "0",
		Policy: lc.LifecyclePolicy{Mode: "none", Value: 0, Zone: "UTC", Cap: "0", Spent: "0", QuotaBytes: "1000"},
		Allow:  true, Stops: []lc.LifecycleStop{},
	}
	for _, o := range options {
		o(&m)
	}
	return m
}

func grant(measurement, revision, seq string, issued, until int64) lc.LifecycleGrant {
	return lc.LifecycleGrant{
		ClientID: "c7", Membership: "1", MemberRevision: revision, EnableEpoch: "1", Window: "0",
		LeaseSeq: seq, MeasurementID: measurement, OffsetMinMS: "-20", OffsetMaxMS: "20",
		IssuedMS: decimal(issued), UntilMS: decimal(until),
	}
}

func linkRowOf(t *testing.T, db *gorm.DB, client string) linkRow {
	t.Helper()
	var l linkRow
	if err := db.Table("replica_link").Where("client_id=?", client).Take(&l).Error; err != nil {
		t.Fatal(err)
	}
	return l
}

func TestEnrollConsumesNonceOnceAndCachesResult(t *testing.T) {
	s, _ := newStore(t, "active")
	first := enroll(t, s, "r1")
	if first.BootID != testBoot || first.MeasurementID == "" || first.Capability != lc.Capability {
		t.Fatalf("unexpected enrollment reply: %+v", first)
	}
	again := enroll(t, s, "r1")
	if again != first {
		t.Fatalf("retry changed the enrollment result: %+v vs %+v", again, first)
	}
	if _, err := s.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r2", Nonce: "once", Capability: lc.Capability},
		1_800_000_000_010, 1_800_000_000_015); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("a second request id reused the consumed nonce: %v", err)
	}
}

func TestEnrollRefusesLegacyModeAndFencedPeer(t *testing.T) {
	s, db := newStore(t, "legacy")
	if _, err := s.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r1", Nonce: "once", Capability: lc.Capability},
		1_800_000_000_000, 1_800_000_000_005); !errors.Is(err, ErrNotEnrolled) {
		t.Fatalf("legacy mode enrolled a peer: %v", err)
	}
	if err := db.Exec("UPDATE replica_fence SET mode='active',pairing_state='fenced'").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := s.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r1", Nonce: "once", Capability: lc.Capability},
		1_800_000_000_000, 1_800_000_000_005); !errors.Is(err, ErrFenced) {
		t.Fatalf("fenced peer enrolled: %v", err)
	}
}

func TestApplyCarriesLeaseAcrossSiblingGeneration(t *testing.T) {
	s, db := newStore(t, "active")
	enrolled := enroll(t, s, "r1")
	const now = int64(1_800_000_001_000)
	first := applyFor(t, "1", "1", member("1"), []lc.LifecycleGrant{grant(enrolled.MeasurementID, "1", "1", now, now+30000)})
	if _, err := s.Apply(first, now); err != nil {
		t.Fatal(err)
	}
	before := linkRowOf(t, db, "c7")
	if before.LeaseSeq != 1 || before.CutoffMS != now+30000-UncertaintyMS {
		t.Fatalf("inline lease not installed: %+v", before)
	}
	// A sibling-only configuration change must not disturb the grant.
	second := applyFor(t, "2", "1", member("1"), nil)
	second.Inbound.Remark = "sibling edit"
	second.Digest, _ = second.ConfigDigest()
	raw, _ := json.Marshal(second)
	if err := lc.Decode(raw, &second); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(second, now+1000); err != nil {
		t.Fatal(err)
	}
	after := linkRowOf(t, db, "c7")
	if after.LeaseSeq != before.LeaseSeq || after.CutoffMS != before.CutoffMS || after.GrantKey != before.GrantKey {
		t.Fatalf("sibling edit disturbed the grant: %+v vs %+v", after, before)
	}
	if after.Generation != 2 {
		t.Fatalf("link generation not advanced: %+v", after)
	}
}

func TestApplyIgnoresStaleGenerationAndIsolatesEqualVersionConflict(t *testing.T) {
	s, db := newStore(t, "active")
	enroll(t, s, "r1")
	const now = int64(1_800_000_001_000)
	if _, err := s.Apply(applyFor(t, "5", "1", member("1"), nil), now); err != nil {
		t.Fatal(err)
	}
	stale, err := s.Apply(applyFor(t, "4", "1", member("1"), nil), now+1)
	if err != nil || !stale.Stale || stale.Applied.Generation != "5" {
		t.Fatalf("stale generation not ignored: %+v %v", stale, err)
	}
	conflicting := applyFor(t, "5", "1", member("1"), nil)
	conflicting.Inbound.Remark = "different bytes"
	conflicting.Digest, _ = conflicting.ConfigDigest()
	if _, err = s.Apply(conflicting, now+2); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("equal generation with new bytes accepted: %v", err)
	}
	var state string
	if err = db.Raw("SELECT pairing_state FROM replica_fence").Scan(&state).Error; err != nil {
		t.Fatal(err)
	}
	if state != "fenced" {
		t.Fatalf("authenticated conflict did not isolate the target: %s", state)
	}
}

func TestApplyErasesAbsentLinksAndRefusesStaleReattach(t *testing.T) {
	s, db := newStore(t, "active")
	enroll(t, s, "r1")
	const now = int64(1_800_000_001_000)
	if _, err := s.Apply(applyFor(t, "1", "1", member("1"), nil), now); err != nil {
		t.Fatal(err)
	}
	// The payload is authoritative: an absent member is erased without a hint.
	empty := applyFor(t, "2", "1", lc.LifecycleMember{}, nil)
	if _, err := s.Apply(empty, now+1); err != nil {
		t.Fatal(err)
	}
	if l := linkRowOf(t, db, "c7"); !l.Removed || l.CutoffMS != 0 {
		t.Fatalf("absent link survived: %+v", l)
	}
	if err := s.Confirm("M", "B", "i9", 2, "denied", []lc.LifecycleStatus{{ClientID: "c7", CredentialRemoved: true, DrainState: "complete"}}); err != nil {
		t.Fatal(err)
	}
	if res, err := s.Apply(empty, now+2); err != nil || res.Applied.Runtime != "denied" {
		t.Fatalf("tombstone replay %+v %v", res, err)
	}
	if _, err := s.Apply(applyFor(t, "3", "1", member("1"), nil), now+2); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("stale reattach defeated the tombstone: %v", err)
	}
	if _, err := s.Apply(applyFor(t, "4", "1", member("2"), nil), now+3); err != nil {
		t.Fatalf("fresh member revision could not reattach: %v", err)
	}
	if l := linkRowOf(t, db, "c7"); l.Removed {
		t.Fatalf("reattach left the link removed: %+v", l)
	}
}

func TestApplyKeepsAuthorityStateAndNeverWritesContracts(t *testing.T) {
	s, db := newStore(t, "active")
	enroll(t, s, "r1")
	const now = int64(1_800_000_001_000)
	// E1: a manually stopped capped plan arrives with its real spent count.
	stopped := member("4", withStop(lc.Manual, "member", "4"))
	stopped.Policy = lc.LifecyclePolicy{Mode: "interval", Value: 30, Zone: "UTC", Cap: "2", Spent: "2", QuotaBytes: "1000"}
	stopped.Armed = true
	if _, err := s.Apply(applyFor(t, "1", "1", stopped, nil), now); err != nil {
		t.Fatal(err)
	}
	var stored lc.LifecycleMember
	var policy string
	if err := db.Raw("SELECT policy FROM replica_member WHERE client_id='c7'").Scan(&policy).Error; err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(policy), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Policy.Spent != "2" || stored.Policy.Cap != "2" || stored.MemberRevision != "4" || stored.Allow {
		t.Fatalf("authority state was rewritten by the node: %+v", stored)
	}
	var contracts int64
	if err := db.Raw("SELECT count(*) FROM lifecycle_contract").Scan(&contracts).Error; err != nil {
		t.Fatal(err)
	}
	if contracts != 0 {
		t.Fatalf("node wrote %d authority contracts", contracts)
	}
	if l := linkRowOf(t, db, "c7"); l.LeaseSeq != 0 || l.CutoffMS != 0 {
		t.Fatalf("stopped member received a lease: %+v", l)
	}
}

func TestLeaseSequenceReplayAndForeignKeys(t *testing.T) {
	s, db := newStore(t, "active")
	enrolled := enroll(t, s, "r1")
	const now = int64(1_800_000_001_000)
	first := applyFor(t, "1", "1", member("1"), nil)
	if _, err := s.Apply(first, now); err != nil {
		t.Fatal(err)
	}
	peer := first.Lifecycle.LifecyclePeer
	send := func(g lc.LifecycleGrant, at int64) error {
		_, err := s.Lease(lc.LifecycleLease{LifecyclePeer: peer, InboundID: "i9", Grants: []lc.LifecycleGrant{g}}, at)
		return err
	}
	g := grant(enrolled.MeasurementID, "1", "1", now, now+30000)
	if err := send(g, now+10); err != nil {
		t.Fatal(err)
	}
	installed := linkRowOf(t, db, "c7")
	altered := g
	altered.OffsetMaxMS = "21"
	if err := send(altered, now+20); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("changed offset accepted: %v", err)
	}
	// An identical replay settles without extending the cutoff.
	if err := send(g, now+5000); err != nil {
		t.Fatal(err)
	}
	if after := linkRowOf(t, db, "c7"); after.CutoffMS != installed.CutoffMS || after.LeaseSeq != installed.LeaseSeq {
		t.Fatalf("replay extended the lease: %+v vs %+v", after, installed)
	}
	for name, bad := range map[string]lc.LifecycleGrant{
		"reused sequence":  grant(enrolled.MeasurementID, "1", "1", now, now+29000),
		"foreign revision": grant(enrolled.MeasurementID, "9", "2", now+6000, now+36000),
		"foreign window":   grant(enrolled.MeasurementID, "1", "2", now+6000, now+36000),
		"foreign measure":  grant("other", "1", "2", now+6000, now+36000),
		"expired":          grant(enrolled.MeasurementID, "1", "2", now, now+30000),
	} {
		t.Run(name, func(t *testing.T) {
			if name == "foreign window" {
				bad.Window = "5"
			}
			if name == "expired" {
				if err := send(bad, now+40000); err == nil {
					t.Fatal("accepted an expired grant")
				}
				return
			}
			if err := send(bad, now+6000); err == nil {
				t.Fatalf("accepted %s", name)
			}
		})
	}
	next := grant(enrolled.MeasurementID, "1", "2", now+7000, now+37000)
	if err := send(next, now+7010); err != nil {
		t.Fatal(err)
	}
	if after := linkRowOf(t, db, "c7"); after.LeaseSeq != 2 || after.CutoffMS != now+37000-UncertaintyMS {
		t.Fatalf("refresh not installed: %+v", after)
	}
	// A lower sequence than the installed one never rolls the lease back.
	if err := send(grant(enrolled.MeasurementID, "1", "1", now+8000, now+38000), now+8010); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("stale sequence accepted: %v", err)
	}
}

func TestExpireFailsClosedAndOnlyTransportDenialLifts(t *testing.T) {
	s, db := newStore(t, "active")
	enrolled := enroll(t, s, "r1")
	const now = int64(1_800_000_001_000)
	apply := applyFor(t, "1", "1", member("1"), []lc.LifecycleGrant{grant(enrolled.MeasurementID, "1", "1", now, now+30000)})
	if _, err := s.Apply(apply, now); err != nil {
		t.Fatal(err)
	}
	statuses, err := s.Expire(now + 30000)
	if err != nil {
		t.Fatal(err)
	}
	if len(statuses) != 1 || statuses[0].Reason != "lease_expired" || statuses[0].DrainState != "pending" {
		t.Fatalf("expiry did not report a withdrawal: %+v", statuses)
	}
	if l := linkRowOf(t, db, "c7"); l.CutoffMS != 0 {
		t.Fatalf("expired lease kept its cutoff: %+v", l)
	}
	// A fresh matching lease lifts transport-only denial.
	stale := grant(enrolled.MeasurementID, "1", "2", now+40000, now+70000)
	if _, err := s.Lease(lc.LifecycleLease{LifecyclePeer: apply.Lifecycle.LifecyclePeer, InboundID: "i9", Grants: []lc.LifecycleGrant{stale}}, now+40010); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("stale measurement: %v", err)
	}
	peer := apply.Lifecycle.LifecyclePeer
	renewed := grant(s.Measure(peer, now+40000, now+40005).ID, "1", "2", now+40000, now+70000)
	if _, err := s.Lease(lc.LifecycleLease{LifecyclePeer: peer, InboundID: "i9", Grants: []lc.LifecycleGrant{renewed}}, now+40010); err != nil {
		t.Fatalf("transport-only denial was not lifted: %v", err)
	}
	// A local emergency stop is not a transport denial.
	if err := s.SetLocalDeny("M", "B", "c7", true, "operator_stop"); err != nil {
		t.Fatal(err)
	}
	later := grant(s.Measure(peer, now+80000, now+80005).ID, "1", "3", now+80000, now+110000)
	if _, err := s.Lease(lc.LifecycleLease{LifecyclePeer: peer, InboundID: "i9", Grants: []lc.LifecycleGrant{later}}, now+80010); !errors.Is(err, ErrLocalDeny) {
		t.Fatalf("local stop was lifted by a lease: %v", err)
	}
	if err := s.SetLocalDeny("M", "B", "c7", false, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Lease(lc.LifecycleLease{LifecyclePeer: peer, InboundID: "i9", Grants: []lc.LifecycleGrant{later}}, now+80020); err != nil {
		t.Fatalf("explicit local clearance did not restore eligibility: %v", err)
	}
}

func TestSnapshotReportsDurableStateAndReceiptWatermarks(t *testing.T) {
	s, db := newStore(t, "active")
	enroll(t, s, "r1")
	const now = int64(1_800_000_001_000)
	apply := applyFor(t, "1", "1", member("1", withStop(lc.Manual, "member", "1")), nil)
	if _, err := s.Apply(apply, now); err != nil {
		t.Fatal(err)
	}
	peer := apply.Lifecycle.LifecyclePeer
	snapshot, err := s.Snapshot(peer, now+10, now+15, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Applied) != 1 || snapshot.Applied[0].Generation != "1" || snapshot.Applied[0].Runtime != "pending" {
		t.Fatalf("snapshot did not report the durable inbound: %+v", snapshot.Applied)
	}
	if len(snapshot.Statuses) != 1 || snapshot.Statuses[0].Reason != string(lc.Manual) {
		t.Fatalf("snapshot did not report the withdrawal: %+v", snapshot.Statuses)
	}
	receipts := lc.LifecycleReceipts{LifecyclePeer: peer, Receipts: []lc.LifecycleReceipt{{ClientID: "c7", SourceID: "B", StreamID: "s1", Window: "0", Seq: "7"}}}
	if _, err := s.Receipts(receipts); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Receipts(lc.LifecycleReceipts{LifecyclePeer: peer, Receipts: []lc.LifecycleReceipt{{ClientID: "c7", SourceID: "B", StreamID: "s1", Window: "0", Seq: "6"}}}); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("an older receipt lowered the watermark: %v", err)
	}
	var seq int64
	if err := db.Raw("SELECT seq FROM replica_receipt WHERE client_id='c7'").Scan(&seq).Error; err != nil {
		t.Fatal(err)
	}
	if seq != 7 {
		t.Fatalf("receipt watermark %d, want 7", seq)
	}
	if err := s.Confirm("M", "B", "i9", 2, "denied", nil); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("confirmed a generation this panel never installed: %v", err)
	}
	if err := s.Confirm("M", "B", "i9", 1, "denied", []lc.LifecycleStatus{{InboundID: "i9", ClientID: "c7", MemberRevision: "1", Reason: string(lc.Manual), CredentialRemoved: true, DrainDueMS: "0", DrainState: "complete"}}); err != nil {
		t.Fatal(err)
	}
	work, err := s.Pending()
	if err != nil {
		t.Fatal(err)
	}
	if len(work) != 0 {
		t.Fatalf("confirmed inbound still pending: %+v", work)
	}
	settled, err := s.Snapshot(peer, now+20, now+25, "")
	if err != nil {
		t.Fatal(err)
	}
	if settled.Applied[0].Runtime != "denied" {
		t.Fatalf("settled inbound reported %s", settled.Applied[0].Runtime)
	}
}

func TestPendingSurvivesAsDurableWork(t *testing.T) {
	s, _ := newStore(t, "active")
	enroll(t, s, "r1")
	const now = int64(1_800_000_001_000)
	apply := applyFor(t, "1", "1", member("1"), nil)
	if _, err := s.Apply(apply, now); err != nil {
		t.Fatal(err)
	}
	work, err := s.Pending()
	if err != nil {
		t.Fatal(err)
	}
	if len(work) != 1 || work[0].Generation != 1 || work[0].Apply.Digest != apply.Digest {
		t.Fatalf("durable pending work lost its payload: %+v", work)
	}
}

func TestBootRebindWithdrawsEveryGrant(t *testing.T) {
	s, db := newStore(t, "active")
	enrolled := enroll(t, s, "r1")
	const now = int64(1_800_000_001_000)
	apply := applyFor(t, "1", "1", member("1"), []lc.LifecycleGrant{grant(enrolled.MeasurementID, "1", "1", now, now+30000)})
	if _, err := s.Apply(apply, now); err != nil {
		t.Fatal(err)
	}
	clock, err := NewClock("b8")
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := New(db, clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = restarted.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r2", Nonce: "once", Capability: lc.Capability},
		now+1000, now+1005); err != nil {
		t.Fatal(err)
	}
	if l := linkRowOf(t, db, "c7"); l.CutoffMS != 0 {
		t.Fatalf("a lease survived the restart: %+v", l)
	}
	var applied int64
	if err := db.Raw("SELECT applied_generation FROM replica_inbound").Scan(&applied).Error; err != nil {
		t.Fatal(err)
	}
	if applied != 0 {
		t.Fatalf("restart did not force a full resync: applied=%d", applied)
	}
	apply.Lifecycle.BootID = "b8"
	apply.Lifecycle.InitialLeases = []lc.LifecycleGrant{}
	apply.Digest, _ = apply.ConfigDigest()
	if _, err = restarted.Apply(apply, now+2000); err != nil {
		t.Fatal(err)
	}
	m := restarted.Measure(apply.Lifecycle.LifecyclePeer, now+2000, now+2005)
	if _, err = restarted.Lease(lc.LifecycleLease{LifecyclePeer: apply.Lifecycle.LifecyclePeer, InboundID: "i9", Grants: []lc.LifecycleGrant{grant(m.ID, "1", "2", now+2010, now+32010)}}, now+2010); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotPaginatesWithinInboundAndAuthenticatesFirst(t *testing.T) {
	s, db := newStore(t, "active")
	enrolled := enroll(t, s, "r1")
	peer := enrolled.LifecyclePeer
	const now = int64(1800000001000)
	if _, err := s.Apply(applyFor(t, "1", "1", member("1"), nil), now); err != nil {
		t.Fatal(err)
	}
	foreign := peer
	foreign.BootID = "other"
	if _, err := s.Snapshot(foreign, now, now+1, ""); err == nil {
		t.Fatal("foreign boot was accepted")
	}
	if m, _ := s.clock.currentMeasurement(peer); m.ID != enrolled.MeasurementID {
		t.Error("unauthenticated snapshot displaced the measurement")
	}
	if err := db.Exec(`WITH RECURSIVE ids(n) AS (VALUES(10) UNION ALL SELECT n+1 FROM ids WHERE n<521)
 INSERT INTO replica_member SELECT authority_id,target_id,'c'||n,contract_id,membership,member_revision,window,period,spent,policy,local_deny,deny_reason FROM replica_member,ids`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO replica_link SELECT l.authority_id,l.target_id,l.inbound_id,m.client_id,l.generation,l.removed,l.grant_key,l.lease_seq,l.cutoff_ms,l.issued_ms,l.status FROM replica_link l,replica_member m WHERE m.client_id<>'c7'`).Error; err != nil {
		t.Fatal(err)
	}
	first, err := s.Snapshot(peer, now, now+1, "")
	if err != nil || first.Next == "" {
		t.Fatalf("missing page: %v", err)
	}
	second, err := s.Snapshot(peer, now+2, now+3, first.Next)
	if err != nil || second.Next != "" {
		t.Fatalf("unexpected cursor %q %v", second.Next, err)
	}
	seen := map[string]bool{}
	for _, st := range append(first.Statuses, second.Statuses...) {
		if seen[st.ClientID] {
			t.Fatalf("duplicate %s", st.ClientID)
		}
		seen[st.ClientID] = true
	}
	if len(seen) != 513 {
		t.Fatalf("only %d of 513 statuses", len(seen))
	}
}

func TestExpireWithdrawsSiblingWithLaterCutoff(t *testing.T) {
	s, db := newStore(t, "active")
	m := enroll(t, s, "r1")
	const now = int64(1800000001000)
	for _, id := range []string{"i1", "i2"} {
		until := now + 30000
		if id == "i2" {
			until = now + 15000
		}
		a := applyFor(t, "1", "1", member("1"), []lc.LifecycleGrant{grant(m.MeasurementID, "1", "1", now, until)})
		a.Lifecycle.InboundID = id
		a.Digest, _ = a.ConfigDigest()
		if _, err := s.Apply(a, now); err != nil {
			t.Fatal(err)
		}
		if err := s.Confirm("M", "B", id, 1, "serving", nil); err != nil {
			t.Fatal(err)
		}
	}
	expired, err := s.Expire(now + 15000)
	if err != nil || len(expired) != 2 {
		t.Fatalf("sibling expiry %+v %v", expired, err)
	}
	var active int
	if err = db.Raw("SELECT count(*) FROM replica_link WHERE cutoff_ms>0").Scan(&active).Error; err != nil || active != 0 {
		t.Fatalf("live cutoffs %d %v", active, err)
	}
}

func TestLeaseRejectsBackwardClockAfterRefresh(t *testing.T) {
	s, _ := newStore(t, "active")
	enrolled := enroll(t, s, "r1")
	const now = int64(1800000001000)
	a := applyFor(t, "1", "1", member("1"), []lc.LifecycleGrant{grant(enrolled.MeasurementID, "1", "1", now, now+30000)})
	if _, err := s.Apply(a, now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Expire(now + 8000); err != nil {
		t.Fatal(err)
	}
	m := s.Measure(a.Lifecycle.LifecyclePeer, now+1000, now+1010)
	_, err := s.Lease(lc.LifecycleLease{LifecyclePeer: a.Lifecycle.LifecyclePeer, InboundID: "i9", Grants: []lc.LifecycleGrant{grant(m.ID, "1", "2", now+1020, now+31020)}}, now+1020)
	if !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("backward clock extended access: %v", err)
	}
}

func TestEnrollFailedProbeLeavesNonceUnused(t *testing.T) {
	s, _ := newStore(t, "active")
	probe := parentDeathProbe
	defer func() { parentDeathProbe = probe }()
	parentDeathProbe = func() error { return errors.New("unsupported") }
	if _, err := s.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", TargetID: "B", Epoch: "4", Nonce: "once", RequestID: "r1", Capability: lc.Capability}, 1800000000000, 1800000000005); !errors.Is(err, lc.ErrRefused) {
		t.Fatalf("failed probe enrolled: %v", err)
	}
	parentDeathProbe = probe
	enroll(t, s, "r2")
}

func TestApplyLocalDenialDoesNotRollbackConfig(t *testing.T) {
	s, _ := newStore(t, "active")
	enrolled := enroll(t, s, "r1")
	const now = int64(1800000001000)
	if _, err := s.Apply(applyFor(t, "1", "1", member("1"), nil), now); err != nil {
		t.Fatal(err)
	}
	if err := s.SetLocalDeny("M", "B", "c7", true, "manual"); err != nil {
		t.Fatal(err)
	}
	a := applyFor(t, "2", "1", member("1"), []lc.LifecycleGrant{grant(enrolled.MeasurementID, "1", "1", now, now+30000)})
	if _, err := s.Apply(a, now+5); err != nil {
		t.Fatal(err)
	}
	plan, err := s.Plan("M", "B", "i9", now+10)
	if err != nil || plan.Generation != 2 || len(plan.Links) != 1 || plan.Links[0].Granted {
		t.Fatalf("inline grant overrode local stop or lost config: %+v %v", plan, err)
	}
}

func TestLeaseCannotLoseActivationToStaleConfirmation(t *testing.T) {
	s, _ := newStore(t, "active")
	enrolled := enroll(t, s, "r1")
	const now = int64(1800000001000)
	a := applyFor(t, "1", "1", member("1"), nil)
	if _, err := s.Apply(a, now); err != nil {
		t.Fatal(err)
	}
	plan, err := s.Plan("M", "B", "i9", now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Lease(lc.LifecycleLease{LifecyclePeer: a.Lifecycle.LifecyclePeer, InboundID: "i9", Grants: []lc.LifecycleGrant{grant(enrolled.MeasurementID, "1", "1", now, now+30000)}}, now+5); err != nil {
		t.Fatal(err)
	}
	if err = s.ConfirmPlan(plan, "ready", []lc.LifecycleStatus{{ClientID: "c7", CredentialRemoved: true, DrainState: "complete"}}, nil); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("stale confirmation accepted: %v", err)
	}
}

func TestDeadlineLiveParentExpiresBeforeChild(t *testing.T) {
	m := member("1")
	m.Kind = "account"
	m.EndMS = "10000"
	m.Child = &lc.LifecycleChild{EndMS: "20000", DelayedMS: "0"}
	if !deadlineLive(m, 9999) {
		t.Fatal("live parent and child denied before expiry")
	}
	if deadlineLive(m, 10000) || deadlineLive(m, 15000) {
		t.Fatal("live child extended an expired parent")
	}
}

func applyTo(t *testing.T, inbound, generation string, m lc.LifecycleMember) lc.LifecycleApply {
	t.Helper()
	a := applyFor(t, generation, "1", m, nil)
	a.Lifecycle.InboundID = inbound
	var err error
	if a.Digest, err = a.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	return a
}

func (s *Store) leaseFresh(p lc.LifecyclePeer, inbound, revision, seq string, now int64) error {
	g := grant(s.Measure(p, now-5, now).ID, revision, seq, now, now+30000)
	_, err := s.Lease(lc.LifecycleLease{LifecyclePeer: p, InboundID: inbound, Grants: []lc.LifecycleGrant{g}}, now)
	return err
}

func endsAt(ms int64) memberOption { return func(m *lc.LifecycleMember) { m.EndMS = decimal(ms) } }

func TestRenewalLiftsDeadlineDenialOnEveryInbound(t *testing.T) {
	s, _ := newStore(t, "active")
	peer := enroll(t, s, "r1").LifecyclePeer
	const now = int64(1_800_000_001_000)
	apply := func(inbound, generation string, m lc.LifecycleMember, at int64) {
		t.Helper()
		if _, err := s.Apply(applyTo(t, inbound, generation, m), at); err != nil {
			t.Fatal(err)
		}
	}
	// The client is stopped when its period ends, so only the deadline latches.
	stopped := member("1", withStop(lc.Manual, "member", "1"), endsAt(now+5000))
	apply("i1", "1", stopped, now)
	apply("i2", "1", stopped, now)
	if _, err := s.Expire(now + 6000); err != nil {
		t.Fatal(err)
	}
	for _, inbound := range []string{"i1", "i2"} {
		plan, err := s.Plan("M", "B", inbound, now+6000)
		if err != nil || plan.Links[0].Reason != denyDeadline {
			t.Fatalf("%s did not latch its deadline: %+v %v", inbound, plan.Links, err)
		}
		if err = s.ConfirmPlan(plan, "denied", []lc.LifecycleStatus{{ClientID: "c7", Reason: plan.Links[0].Reason, CredentialRemoved: true, DrainState: "complete"}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	renewed := member("2", endsAt(now+900000))
	apply("i1", "2", renewed, now+7000)
	for _, inbound := range []string{"i1", "i2"} {
		statuses, err := s.Statuses("M", "B", inbound)
		if err != nil || len(statuses) != 1 || statuses[0].Reason != "granted" {
			t.Fatalf("%s still reports the lifted denial: %+v %v", inbound, statuses, err)
		}
	}
	if work, err := s.Pending(); err != nil || len(work) != 2 {
		t.Fatalf("lifted denial left an inbound settled as denied: %+v %v", work, err)
	}
	if err := s.leaseFresh(peer, "i1", "2", "1", now+7000); err != nil {
		t.Fatalf("renewed client cannot be leased: %v", err)
	}
	// The sibling still carries revision 1, which the renewal superseded.
	if err := s.leaseFresh(peer, "i2", "1", "1", now+7000); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("superseded revision was granted: %v", err)
	}
	apply("i2", "2", renewed, now+7100)
	if err := s.leaseFresh(peer, "i2", "2", "1", now+7100); err != nil {
		t.Fatalf("renewed sibling cannot be leased: %v", err)
	}
}

func TestDeadlineDenialNeedsNewerLiveRevision(t *testing.T) {
	const now = int64(1_800_000_001_000)
	account := func(parent, child int64) memberOption {
		return func(m *lc.LifecycleMember) {
			m.Kind, m.EndMS = "account", decimal(parent)
			m.Child = &lc.LifecycleChild{EndMS: decimal(child), DelayedMS: "0", ActivationVersion: "0", QuotaBytes: "1000", Spent: "0"}
		}
	}
	expired := account(now+5000, now+5000)
	for name, tc := range map[string]struct {
		next     lc.LifecycleMember
		at       int64
		operator bool
		want     string
	}{
		"equal revision":     {member("3", expired), now + 7000, false, denyDeadline},
		"parent still over":  {member("4", account(now+5000, now+900000)), now + 7000, false, denyDeadline},
		"child still over":   {member("4", account(now+900000, now+5000)), now + 7000, false, denyDeadline},
		"wall clock rewound": {member("4", account(now+5500, now+5500)), now + 5200, false, denyDeadline},
		"operator denial":    {member("4", account(now+900000, now+900000)), now + 7000, true, "operator_stop"},
		"live renewal":       {member("4", account(now+900000, now+900000)), now + 7000, false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			s, db := newStore(t, "active")
			enroll(t, s, "r1")
			if _, err := s.Apply(applyTo(t, "i1", "1", member("3", expired)), now); err != nil {
				t.Fatal(err)
			}
			if tc.operator {
				if err := s.SetLocalDeny("M", "B", "c7", true, "operator_stop"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Expire(now + 6000); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Apply(applyTo(t, "i1", "2", tc.next), tc.at); err != nil {
				t.Fatal(err)
			}
			var row memberRow
			if err := db.Table("replica_member").Take(&row).Error; err != nil {
				t.Fatal(err)
			}
			if row.DenyReason != tc.want || row.LocalDeny != (tc.want != "") {
				t.Fatalf("denial after apply is %v %q, want %q", row.LocalDeny, row.DenyReason, tc.want)
			}
		})
	}
}

func TestMeasurementsAreScopedToTheirPeer(t *testing.T) {
	s, db := newStore(t, "active")
	peer := enroll(t, s, "r1").LifecyclePeer
	const now = int64(1_800_000_001_000)
	if _, err := s.Apply(applyFor(t, "1", "1", member("1"), nil), now); err != nil {
		t.Fatal(err)
	}
	other := peer
	other.AuthorityID = "N"
	mine := s.Measure(peer, now, now+5)
	foreign := s.Measure(other, now, now+5)
	if mine.ID == foreign.ID {
		t.Fatalf("two authorities share measurement %s", mine.ID)
	}
	lease := func(id string) error {
		_, err := s.Lease(lc.LifecycleLease{LifecyclePeer: peer, InboundID: "i9", Grants: []lc.LifecycleGrant{grant(id, "1", "1", now, now+30000)}}, now+10)
		return err
	}
	if err := lease(foreign.ID); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("granted from another authority's measurement: %v", err)
	}
	if err := lease(mine.ID); err != nil {
		t.Fatalf("another authority's snapshot invalidated this peer's measurement: %v", err)
	}
	if l := linkRowOf(t, db, "c7"); l.LeaseSeq != 1 {
		t.Fatalf("grant not installed: %+v", l)
	}
	s.Measure(other, now+MeasurementTTL+100, now+MeasurementTTL+101)
	if len(s.clock.measurements) != 1 {
		t.Fatalf("a silent peer still holds a measurement: %+v", s.clock.measurements)
	}
}

// A sender treats a conflict or refusal as final, so a failed read must never
// become one, nor be taken for an absent row that admits older state.
func TestStorageFailureIsNeverAVerdict(t *testing.T) {
	const now = int64(1_800_000_001_000)
	errDisk := errors.New("disk I/O error")
	lease := func(s *Store, p lc.LifecyclePeer) error { return s.leaseFresh(p, "i9", "5", "1", now) }
	for name, tc := range map[string]struct {
		table string
		call  func(*Store, lc.LifecyclePeer) error
	}{
		"fence":        {"replica_fence", lease},
		"lease link":   {"replica_link", lease},
		"lease gate":   {"replica_inbound", lease},
		"lease member": {"replica_member", lease},
		"older generation": {"replica_inbound", func(s *Store, _ lc.LifecyclePeer) error {
			_, err := s.Apply(applyFor(t, "4", "1", member("5"), nil), now)
			return err
		}},
		"older revision": {"replica_member", func(s *Store, _ lc.LifecyclePeer) error {
			_, err := s.Apply(applyFor(t, "6", "1", member("4"), nil), now)
			return err
		}},
		"applied": {"replica_inbound", func(s *Store, _ lc.LifecyclePeer) error {
			_, err := s.Applied("M", "B", "i9")
			return err
		}},
		"plan": {"replica_inbound", func(s *Store, _ lc.LifecyclePeer) error {
			_, err := s.Plan("M", "B", "i9", now)
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			s, db := newStore(t, "active")
			peer := enroll(t, s, "r1").LifecyclePeer
			if _, err := s.Apply(applyFor(t, "5", "1", member("5"), nil), now); err != nil {
				t.Fatal(err)
			}
			failed := false
			if err := db.Callback().Query().Before("gorm:query").Register("test:disk", func(tx *gorm.DB) {
				if !failed && tx.Statement.Table == tc.table {
					failed = true
					_ = tx.AddError(errDisk)
				}
			}); err != nil {
				t.Fatal(err)
			}
			if err := tc.call(s, peer); !errors.Is(err, errDisk) {
				t.Fatalf("failed read of %s answered %v", tc.table, err)
			}
			var generation, revision int64
			if err := db.Raw("SELECT generation FROM replica_inbound").Scan(&generation).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Raw("SELECT member_revision FROM replica_member").Scan(&revision).Error; err != nil {
				t.Fatal(err)
			}
			if generation != 5 || revision != 5 {
				t.Fatalf("failed read rolled state back to generation %d revision %d", generation, revision)
			}
		})
	}
}
