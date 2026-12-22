package service

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
)

// storeRPC is the node side of the protocol, driven in process. It performs
// the same decode, state machine and reply construction as the HTTP routes.
type storeRPC struct {
	store *replica.Store
	now   int64
	// stale forces a conflict for the next apply.
	conflict bool
}

func (r *storeRPC) LifecycleEnroll(_ context.Context, e lc.LifecycleEnroll) (lc.LifecycleEnrollment, error) {
	return r.store.Enroll(e, r.now, r.now+5)
}

func (r *storeRPC) LifecycleApply(_ context.Context, a lc.LifecycleApply) (lc.LifecycleSnapshot, error) {
	if r.conflict {
		r.conflict = false
		return lc.LifecycleSnapshot{}, lc.ErrConflict
	}
	result, err := r.store.Apply(a, r.now)
	if err != nil {
		return lc.LifecycleSnapshot{}, err
	}
	m := r.store.Measure(a.Lifecycle.LifecyclePeer, r.now-10, r.now)
	return lc.LifecycleSnapshot{
		LifecyclePeer: a.Lifecycle.LifecyclePeer, MeasurementID: m.ID,
		ReceiveMS: decimalInt(m.ReceiveMS), ReplyMS: decimalInt(m.ReplyMS),
		Applied: []lc.LifecycleApplied{result.Applied}, FinalAcks: []lc.LifecycleFinalAck{},
		Usage: []lc.LifecycleUsage{}, Statuses: result.Statuses,
	}, nil
}

func (r *storeRPC) LifecycleChunk(context.Context, lc.LifecycleChunk) (runtime.LifecycleChunkResult, error) {
	return runtime.LifecycleChunkResult{}, lc.ErrDisabled
}

func (r *storeRPC) LifecycleLease(_ context.Context, l lc.LifecycleLease) (lc.LifecycleLease, error) {
	return r.store.Lease(l, r.now)
}

func (r *storeRPC) LifecycleSnapshot(_ context.Context, p lc.LifecyclePeer, next string) (lc.LifecycleSnapshot, error) {
	return r.store.Snapshot(p, r.now, r.now+5, next)
}

func (r *storeRPC) LifecycleReceipts(_ context.Context, b lc.LifecycleReceipts) (lc.LifecycleReceipts, error) {
	return r.store.Receipts(b)
}

func dispatchFixture(t *testing.T) (*RenewalDispatcher, *storeRPC, *replica.Store) {
	t.Helper()
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	db := database.GetDB()
	if err := db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',1,NULL,'prepaired',?,?,4,'active','client-lifecycle-v1','','{}',NULL)`,
		wirecodec.Sha256Hex([]byte("once")), 1_800_000_600_000).Error; err != nil {
		t.Fatal(err)
	}
	clock, err := replica.NewClock("b7")
	if err != nil {
		t.Fatal(err)
	}
	store, err := replica.New(db, clock)
	if err != nil {
		t.Fatal(err)
	}
	rpc := &storeRPC{store: store, now: 1_800_000_001_000}
	if _, err = store.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r1", Nonce: "once", Capability: lc.Capability},
		1_800_000_001_000, 1_800_000_001_005); err != nil {
		t.Fatal(err)
	}
	if err = db.Exec("INSERT INTO master_peer VALUES('B',7,'M',4,NULL,0,1)").Error; err != nil {
		t.Fatal(err)
	}
	d := NewRenewalDispatcher()
	send := true
	d.now = func() int64 {
		send = !send
		if send {
			return rpc.now + 30
		}
		return rpc.now - 20
	}
	return d, rpc, store
}

func desiredApply(t *testing.T, generation, revision string, allow bool) lc.LifecycleApply {
	t.Helper()
	m := lc.LifecycleMember{
		ClientID: "c7", Email: "cycle", Membership: "1", ContractID: "p1", Kind: "standalone", Owner: "master",
		Revision: "1", MemberRevision: revision, Period: "1", Window: "0", EndMS: "0", DelayedMS: "0", ActivationVersion: "0",
		Policy: lc.LifecyclePolicy{Mode: "none", Value: 0, Zone: "UTC", Cap: "0", Spent: "0", QuotaBytes: "1000"},
		Allow:  allow, Stops: []lc.LifecycleStop{},
	}
	if !allow {
		m.Stops = append(m.Stops, lc.LifecycleStop{Reason: lc.Manual, Scope: "member", Since: revision})
	}
	settings, err := json.Marshal(map[string]any{"clients": []map[string]any{
		{"email": "cycle", "enable": allow, "id": "0b6d5c2e-7c1a-4f4e-9d3b-000000000000", "totalGB": 1000},
	}})
	if err != nil {
		t.Fatal(err)
	}
	a := lc.LifecycleApply{
		Inbound: lc.LifecycleInbound{
			Total: "0", ExpiryTime: "0", Port: 443, Protocol: "vless", Enable: true, Tag: "t",
			ShareAddrStrategy: "node", Settings: string(settings), StreamSettings: "{}", Sniffing: "{}", TrafficReset: "never",
		},
		Lifecycle: lc.LifecycleConfig{
			LifecyclePeer: lc.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", BootID: "b7"},
			InboundID:     "i9", Generation: generation, Operation: "replace", Enabled: true, EnableEpoch: "1",
			Members: []lc.LifecycleMember{m}, Removed: []lc.LifecycleRemoval{}, InitialLeases: []lc.LifecycleGrant{},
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

func ackOf(t *testing.T, target, inbound string) (int64, int64) {
	t.Helper()
	var generation, ack int64
	if err := database.GetDB().Raw("SELECT generation FROM desired_inbound WHERE target_id=? AND inbound_id=?", target, inbound).Scan(&generation).Error; err != nil {
		t.Fatal(err)
	}
	if err := database.GetDB().Raw("SELECT ack_generation FROM desired_inbound WHERE target_id=? AND inbound_id=?", target, inbound).Scan(&ack).Error; err != nil {
		t.Fatal(err)
	}
	return generation, ack
}

func TestDispatchSettlesConfirmedGenerationAndIssuesLeases(t *testing.T) {
	dispatcher, rpc, store := dispatchFixture(t)
	sync := func(at int64) {
		t.Helper()
		rpc.now = at
		if err := dispatcher.Sync(context.Background(), "B", rpc, at); err != nil {
			t.Fatal(err)
		}
	}
	if err := dispatcher.PublishDesired(desiredApply(t, "1", "1", true)); err != nil {
		t.Fatal(err)
	}
	sync(rpc.now)
	// The peer answers pending until its runtime confirms, so nothing settles.
	if _, ack := ackOf(t, "B", "i9"); ack != 0 {
		t.Fatalf("pending enforcement settled generation %d", ack)
	}
	if err := store.Confirm("M", "B", "i9", 1, "serving", nil); err != nil {
		t.Fatal(err)
	}
	sync(rpc.now + 10)
	if generation, ack := ackOf(t, "B", "i9"); generation != 1 || ack != 1 {
		t.Fatalf("confirmed generation did not settle: %d %d", generation, ack)
	}
	var seq, issued int64
	if err := database.GetDB().Raw("SELECT lease_seq FROM master_lease WHERE client_id='c7'").Scan(&seq).Error; err != nil {
		t.Fatal(err)
	}
	if err := database.GetDB().Raw("SELECT issued_ms FROM master_lease WHERE client_id='c7'").Scan(&issued).Error; err != nil {
		t.Fatal(err)
	}
	if seq != 1 || issued != 1_800_000_001_010 {
		t.Fatalf("lease issuance not persisted: seq=%d issued=%d", seq, issued)
	}
	// A refresh inside the cadence issues nothing and never re-dates a lease.
	sync(rpc.now + 1000)
	var count int64
	if err := database.GetDB().Raw("SELECT count(*) FROM master_lease").Scan(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("lease refreshed inside its cadence: %d rows", count)
	}
	if err := database.GetDB().Raw("SELECT lease_seq FROM master_lease").Scan(&seq).Error; err != nil || seq != 1 {
		t.Fatalf("early refresh %d %v", seq, err)
	}
	sync(rpc.now + 4000)
	if err := database.GetDB().Raw("SELECT lease_seq FROM master_lease WHERE client_id='c7'").Scan(&seq).Error; err != nil {
		t.Fatal(err)
	}
	if seq != 2 {
		t.Fatalf("lease sequence after refresh = %d, want 2", seq)
	}
	dispatcher.block("B", "i9")
	sync(rpc.now + 6000)
	if err := database.GetDB().Raw("SELECT lease_seq FROM master_lease").Scan(&seq).Error; err != nil || seq != 2 {
		t.Fatalf("blocked target got lease %d %v", seq, err)
	}
	if err := database.GetDB().Exec("UPDATE desired_inbound SET retry_at_ms=0;UPDATE master_peer SET enrolled=0").Error; err != nil {
		t.Fatal(err)
	}
	sync(rpc.now + 6000)
	if err := database.GetDB().Raw("SELECT lease_seq FROM master_lease").Scan(&seq).Error; err != nil || seq != 2 {
		t.Fatalf("unenrolled target got lease %d %v", seq, err)
	}
}

func TestDispatchNeverIssuesLeaseForADeniedMember(t *testing.T) {
	dispatcher, rpc, store := dispatchFixture(t)
	if err := dispatcher.PublishDesired(desiredApply(t, "1", "1", false)); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Sync(context.Background(), "B", rpc, rpc.now); err != nil {
		t.Fatal(err)
	}
	if err := store.Confirm("M", "B", "i9", 1, "denied", nil); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Sync(context.Background(), "B", rpc, rpc.now+10); err != nil {
		t.Fatal(err)
	}
	var count int64
	if err := database.GetDB().Raw("SELECT count(*) FROM master_lease").Scan(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("a denied member received %d leases", count)
	}
}

func TestDispatchConflictDoesNotChurnAndBlocksAnAheadPeer(t *testing.T) {
	dispatcher, rpc, store := dispatchFixture(t)
	if err := dispatcher.PublishDesired(desiredApply(t, "1", "1", true)); err != nil {
		t.Fatal(err)
	}
	rpc.conflict = true
	if err := dispatcher.Sync(context.Background(), "B", rpc, rpc.now); err != nil {
		t.Fatal(err)
	}
	if _, ack := ackOf(t, "B", "i9"); ack != 0 {
		t.Fatalf("a rejected dispatch settled: %d", ack)
	}
	var retries int64
	if err := database.GetDB().Raw("SELECT retry_count FROM desired_inbound WHERE inbound_id='i9'").Scan(&retries).Error; err != nil {
		t.Fatal(err)
	}
	if retries != 1 {
		t.Fatalf("rejected dispatch scheduled %d retries", retries)
	}
	// A peer that is ahead of committed state is blocked for review.
	ahead := desiredApply(t, "5", "2", true)
	if _, err := store.Apply(ahead, rpc.now); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.PublishDesired(desiredApply(t, "2", "2", true)); err != nil {
		t.Fatal(err)
	}
	rpc.conflict = true
	if err := dispatcher.Sync(context.Background(), "B", rpc, rpc.now+100); err != nil {
		t.Fatal(err)
	}
	var retryAt int64
	if err := database.GetDB().Raw("SELECT retry_at_ms FROM desired_inbound WHERE inbound_id='i9'").Scan(&retryAt).Error; err != nil {
		t.Fatal(err)
	}
	if retryAt == 0 {
		t.Fatal("a peer ahead of committed state stayed in hot retry")
	}
}

func TestPublishDesiredRefusesStaleGeneration(t *testing.T) {
	dispatcher, _, _ := dispatchFixture(t)
	if err := dispatcher.PublishDesired(desiredApply(t, "3", "1", true)); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.PublishDesired(desiredApply(t, "2", "1", true)); err == nil {
		t.Fatal("a lower generation was published")
	}
}

func TestPairingProvisionsTargetAndFence(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	if err := PairTarget(7, "B", "M", 4, "once", 1_800_000_000_000); err != nil {
		t.Fatal(err)
	}
	node, err := TargetNode("B")
	if err != nil || node != 7 {
		t.Fatalf("target node = %d %v", node, err)
	}
	targets, err := ProvisionedTargets()
	if err != nil || len(targets) != 1 || targets[0] != "B" {
		t.Fatalf("provisioned targets = %v %v", targets, err)
	}
	tokenID := int64(1)
	if err = PairAuthority("M", "B", 4, "bearer", &tokenID, nil, "once", 1_800_000_000_000); err != nil {
		t.Fatal(err)
	}
	var state, mode string
	if err = database.GetDB().Raw("SELECT pairing_state FROM replica_fence").Scan(&state).Error; err != nil {
		t.Fatal(err)
	}
	if err = database.GetDB().Raw("SELECT mode FROM replica_fence").Scan(&mode).Error; err != nil {
		t.Fatal(err)
	}
	if state != "prepaired" || mode != "seeded" {
		t.Fatalf("fence = %s/%s, want prepaired/seeded", state, mode)
	}
}

func TestDispatchReplayAndKeyChange(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	a := desiredApply(t, "1", "1", true)
	m := a.Lifecycle.Members[0]
	issue := func(at int64) lc.LifecycleGrant {
		t.Helper()
		g, ok, err := d.nextGrant("B", a, m, peerClock{MeasurementID: decimalInt(at), OffsetMinMS: -20, OffsetMaxMS: 20}, at)
		if err != nil || !ok {
			t.Fatalf("missing grant %v", err)
		}
		return g
	}
	first := issue(r.now)
	if retry := issue(r.now + 1000); retry != first {
		t.Errorf("redated %+v to %+v", first, retry)
	}
	if err := database.GetDB().Exec("UPDATE master_lease SET acknowledged=1").Error; err != nil {
		t.Fatal(err)
	}
	m.MemberRevision = "2"
	if g := issue(r.now + 2000); g.LeaseSeq != "2" || g.MemberRevision != "2" {
		t.Fatalf("key change %+v", g)
	}
}

func TestDispatchRealRTT(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	if err := d.PublishDesired(desiredApply(t, "1", "1", true)); err != nil {
		t.Fatal(err)
	}
	r.now += 20
	start := r.now - 30
	d.now = func() int64 { v := start; start += 50; return v }
	if err := d.dispatch(t.Context(), "B", r, r.now-20); err != nil {
		t.Fatal(err)
	}
	if c := d.clock["B"]; c.OffsetMinMS != -20 || c.OffsetMaxMS != 20 {
		t.Fatalf("50ms RTT 10ms processing: %+v", c)
	}
}

func TestPairingRequiresHigherEpochAndDropsOldDeliveries(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	if err := d.PublishDesired(desiredApply(t, "1", "1", true)); err != nil {
		t.Fatal(err)
	}
	if err := PairTarget(7, "B", "M", 3, "once", r.now); err == nil {
		t.Error("epoch downgrade accepted")
	}
	if err := PairTarget(7, "B", "M", 5, "once", r.now); err != nil {
		t.Fatal(err)
	}
	if generation, _ := ackOf(t, "B", "i9"); generation != 0 {
		t.Error("old delivery survived re-pair")
	}
	if err := database.GetDB().Exec("UPDATE replica_fence SET pairing_state='fenced'").Error; err != nil {
		t.Fatal(err)
	}
	token := int64(7)
	if err := PairAuthority("M", "B", 5, "bearer", &token, nil, "next", r.now); err != nil {
		t.Fatal(err)
	}
}
