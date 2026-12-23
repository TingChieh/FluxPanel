package replica

import (
	"encoding/json"
	"sync"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/testpg"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

func newPostgresStore(t *testing.T, mode string) *Store {
	t.Helper()
	testpg.IsolateTest(t)
	if err := database.InitDB(""); err != nil {
		t.Fatalf("InitDB(postgres): %v", err)
	}
	t.Cleanup(func() { _ = database.CloseDB() })
	db := database.GetDB()
	if err := db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',1,NULL,'prepaired',?,?,4,?,'client-lifecycle-v1','','{}',NULL)`,
		wirecodec.Sha256Hex([]byte("once")), 1_800_000_000_000+600000, mode).Error; err != nil {
		t.Fatalf("seed replica_fence: %v", err)
	}
	clock, err := NewClock(testBoot)
	if err != nil {
		t.Fatal(err)
	}
	store, err := New(db, clock)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestReplicaStoreFullFlowPostgres(t *testing.T) {
	s := newPostgresStore(t, "active")
	now := int64(1_800_000_001_000)

	enr := enroll(t, s, "r1")
	if enr.BootID != testBoot || enr.MeasurementID == "" {
		t.Fatalf("unexpected enroll reply: %+v", enr)
	}

	m := member("1")
	m.EndMS = decimal(now + 20_000)
	g := grant(enr.MeasurementID, "1", "1", now, now+15_000)
	a := applyFor(t, "1", "1", m, []lc.LifecycleGrant{g})
	res, err := s.Apply(a, now)
	if err != nil {
		t.Fatalf("Apply gen 1: %v", err)
	}
	if res.Applied.Generation != "1" {
		t.Fatalf("Applied = %+v", res.Applied)
	}

	// Unchanged replay with same boot/epoch keeps key cleanly.
	if _, err := s.Apply(a, now+100); err != nil {
		t.Fatalf("Apply replay: %v", err)
	}

	// Snapshot reads across replica_inbound, replica_link, and replica_receipt via pos.
	snap, err := s.Snapshot(enr.LifecyclePeer, now+200, now+205, "")
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(snap.Applied) != 1 || len(snap.Statuses) != 1 {
		t.Fatalf("Snapshot = %+v", snap)
	}

	// Lease refresh and Receipts watermark.
	g2 := grant(snap.MeasurementID, "1", "2", now+250, now+26_000)
	if _, err := s.Lease(lc.LifecycleLease{LifecyclePeer: enr.LifecyclePeer, InboundID: "i9", Grants: []lc.LifecycleGrant{g2}}, now+250); err != nil {
		t.Fatalf("Lease: %v", err)
	}
	if _, err := s.Receipts(lc.LifecycleReceipts{
		LifecyclePeer: enr.LifecyclePeer,
		Receipts:      []lc.LifecycleReceipt{{ClientID: "c7", SourceID: "B", StreamID: "s1", Window: "0", Seq: "3"}},
	}); err != nil {
		t.Fatalf("Receipts: %v", err)
	}

	// Deadline expiry latches local denial while lease is live; newer revision truly lifts it.
	expired, err := s.Expire(now + 21_000)
	if err != nil || len(expired) != 1 || expired[0].Reason != denyDeadline {
		t.Fatalf("Expire = %+v, err = %v", expired, err)
	}
	m2 := member("2")
	m2.EndMS = decimal(now + 60_000)
	a2 := applyFor(t, "2", "1", m2, nil)
	if _, err := s.Apply(a2, now+21_100); err != nil {
		t.Fatalf("Apply lifting deadline denial: %v", err)
	}
	linkAfterLift := linkRowOf(t, database.GetDB(), "c7")
	if linkAfterLift.Removed {
		t.Fatal("link unexpectedly removed")
	}
	var liftedStatus LinkStatus
	if err := json.Unmarshal([]byte(linkAfterLift.Status), &liftedStatus); err != nil {
		t.Fatalf("unmarshal lifted status: %v", err)
	}
	if liftedStatus.Reason != "granted" || !liftedStatus.Allow {
		t.Fatalf("deadline denial was not lifted: status=%+v", liftedStatus)
	}

	// Concurrent Apply of gen 3 and gen 4 under READ COMMITTED must settle on gen 4.
	m3 := member("3")
	m3.EndMS = decimal(now + 80_000)
	a3 := applyFor(t, "3", "1", m3, nil)
	m4 := member("4")
	m4.EndMS = decimal(now + 90_000)
	a4 := applyFor(t, "4", "1", m4, nil)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, _ = s.Apply(a3, now+21_150)
	}()
	go func() {
		defer wg.Done()
		<-start
		_, _ = s.Apply(a4, now+21_150)
	}()
	close(start)
	wg.Wait()
	var finalGen int64
	if err := database.GetDB().Raw("SELECT generation FROM replica_inbound WHERE inbound_id='i9'").Scan(&finalGen).Error; err != nil || finalGen != 4 {
		t.Fatalf("concurrent Apply settled on generation=%d (err=%v), want 4", finalGen, err)
	}

	// ConfirmPlan + strict boolean drain check + CompleteDrains + EarliestDrain.
	plan, err := s.Plan("M", "B", "i9", now+21_200)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	err = s.ConfirmPlan(plan, "denied", []lc.LifecycleStatus{{
		InboundID: "i9", ClientID: "c7", MemberRevision: "4", Reason: "removed",
		CredentialRemoved: true, DrainDueMS: decimal(now + 55_000), DrainState: "pending",
	}}, nil)
	if err != nil {
		t.Fatalf("ConfirmPlan: %v", err)
	}
	due, err := s.EarliestDrain()
	if err != nil || due != now+55_000 {
		t.Fatalf("EarliestDrain = %d, %v, want %d", due, err, now+55_000)
	}
	// String "true" must not satisfy the boolean credentialRemoved predicate.
	if err := database.GetDB().Exec(`UPDATE replica_link SET status='{"credentialRemoved":"true","drainState":"pending","drainDueMs":123}' WHERE client_id='c7'`).Error; err != nil {
		t.Fatalf("seed string bool status: %v", err)
	}
	if err := s.CompleteDrains(); err != nil {
		t.Fatalf("CompleteDrains(string bool): %v", err)
	}
	var stillPending string
	if err := database.GetDB().Raw(`SELECT status::jsonb->>'drainState' FROM replica_link WHERE client_id='c7'`).Scan(&stillPending).Error; err != nil || stillPending != "pending" {
		t.Fatalf("string 'true' completed drain unexpectedly: drainState=%q err=%v", stillPending, err)
	}
	if err := database.GetDB().Exec(`UPDATE replica_link SET status='{"credentialRemoved":true,"drainState":"pending","drainDueMs":123}' WHERE client_id='c7'`).Error; err != nil {
		t.Fatalf("seed real bool status: %v", err)
	}
	if err := s.CompleteDrains(); err != nil {
		t.Fatalf("CompleteDrains(real bool): %v", err)
	}
	due, err = s.EarliestDrain()
	if err != nil || due != 0 {
		t.Fatalf("EarliestDrain after complete = %d, %v, want 0", due, err)
	}
	if err := s.SetLocalDeny("M", "B", "c7", true, "manual_stop"); err != nil {
		t.Fatalf("SetLocalDeny: %v", err)
	}

	// Boot change re-enrolls cleanly and rebinds grant_key on unchanged gen-4 replay.
	clock2, err := NewClock("b8")
	if err != nil {
		t.Fatal(err)
	}
	s2, err := New(database.GetDB(), clock2)
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.BootReset(); err != nil {
		t.Fatalf("BootReset(new boot): %v", err)
	}
	enr2, err := s2.Enroll(lc.LifecycleEnroll{
		V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r2", Nonce: "", Capability: lc.Capability,
	}, now+30_000, now+30_005)
	if err != nil || enr2.BootID != "b8" {
		t.Fatalf("re-enroll after boot change = %+v, err = %v", enr2, err)
	}
	a4Rebind := a4
	a4Rebind.Lifecycle.BootID = "b8"
	if a4Rebind.Digest, err = a4Rebind.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	a4Rebind.Digest = a4.Digest
	if _, err := s2.Apply(a4Rebind, now+30_100); err != nil {
		t.Fatalf("Apply unchanged gen after boot change: %v", err)
	}
	var key GrantKey
	if err := json.Unmarshal([]byte(linkRowOf(t, database.GetDB(), "c7").GrantKey), &key); err != nil || key.BootID != "b8" {
		t.Fatalf("rebound grant_key = %+v, err = %v, want BootID=b8", key, err)
	}
}

// TestExpireVsApplyConcurrentPostgres verifies Expire and Apply serialize via
// replica_fence FOR UPDATE without 40P01 deadlocks or stale deadline denials.
func TestExpireVsApplyConcurrentPostgres(t *testing.T) {
	s := newPostgresStore(t, "active")
	now := int64(1_800_000_001_000)
	_ = enroll(t, s, "r1")

	m1 := member("1")
	m1.EndMS = decimal(now + 20_000)
	a1 := applyFor(t, "1", "1", m1, nil)
	if _, err := s.Apply(a1, now); err != nil {
		t.Fatalf("Apply gen 1: %v", err)
	}

	for iter := 2; iter <= 10; iter++ {
		gen := decimal(int64(iter))
		// Expire runs past the prior revision's deadline while Apply extends it.
		expireAt := now + int64(iter-1)*20_000 + 1_000
		mNext := member(gen)
		mNext.EndMS = decimal(now + int64(iter)*20_000)
		aNext := applyFor(t, gen, "1", mNext, nil)

		start := make(chan struct{})
		var wg sync.WaitGroup
		var applyErr, expireErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, expireErr = s.Expire(expireAt)
		}()
		go func() {
			defer wg.Done()
			<-start
			_, applyErr = s.Apply(aNext, expireAt)
		}()
		close(start)
		wg.Wait()
		if applyErr != nil || expireErr != nil {
			t.Fatalf("iter %d concurrent Expire/Apply failed: applyErr=%v expireErr=%v", iter, applyErr, expireErr)
		}
		var memberRev int64
		var localDeny bool
		if err := database.GetDB().Raw("SELECT member_revision, local_deny FROM replica_member WHERE client_id='c7'").Row().Scan(&memberRev, &localDeny); err != nil {
			t.Fatalf("read replica_member: %v", err)
		}
		if memberRev != int64(iter) || localDeny {
			t.Fatalf("iter %d settled with stale denial: member_revision=%d local_deny=%v", iter, memberRev, localDeny)
		}
	}
}
