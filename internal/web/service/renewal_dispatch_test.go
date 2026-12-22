package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
)

var errLost = errors.New("connection lost")

// storeRPC is the node side of the protocol, driven in process. It performs
// the same decode, state machine and reply construction as the HTTP routes.
type storeRPC struct {
	store *replica.Store
	// now is the one simulated clock; every request advances it.
	now          int64
	oneWay, work int64
	// mark, once set, also charges real time: the node's monotonic floor counts
	// it, so a large batch under -race would otherwise look like clock drift.
	mark time.Time
	// conflict forces a conflict for the next apply.
	conflict bool
	// confirm lets the node's runtime take every payload before it answers.
	confirm bool
	// Hooks run when a request leaves the master and before its reply returns.
	sendApply, sendLease, replyApply, replyLease func() error
	sendSnapshot, replySnapshot                  func() error
	leases                                       []lc.LifecycleLease
	refused                                      int
}

// wireError is what the HTTP status of a node error decodes to on the master.
func wireError(err error) error {
	switch {
	case errors.Is(err, replica.ErrLocalDeny):
		return lc.ErrConflict
	case errors.Is(err, replica.ErrNotEnrolled), errors.Is(err, replica.ErrFenced):
		return lc.ErrRefused
	case errors.Is(err, replica.ErrMode):
		return lc.ErrDisabled
	}
	return err
}

func hook(f func() error) error {
	if f == nil {
		return nil
	}
	return f()
}

// exchange simulates one request and returns the peer's receive and reply time.
func (r *storeRPC) exchange() (int64, int64) {
	if !r.mark.IsZero() {
		r.now += time.Since(r.mark).Milliseconds()
		r.mark = time.Now()
	}
	receive := r.now + r.oneWay
	r.now = receive + r.work + r.oneWay
	return receive, receive + r.work
}

func (r *storeRPC) LifecycleEnroll(_ context.Context, e lc.LifecycleEnroll) (lc.LifecycleEnrollment, error) {
	receive, reply := r.exchange()
	return r.store.Enroll(e, receive, reply)
}

func (r *storeRPC) LifecycleApply(_ context.Context, a lc.LifecycleApply) (lc.LifecycleSnapshot, error) {
	receive, reply := r.exchange()
	if err := hook(r.sendApply); err != nil {
		return lc.LifecycleSnapshot{}, err
	}
	if r.conflict {
		r.conflict = false
		return lc.LifecycleSnapshot{}, lc.ErrConflict
	}
	result, err := r.store.Apply(a, receive)
	if err != nil {
		return lc.LifecycleSnapshot{}, wireError(err)
	}
	if r.confirm && !result.Stale {
		if err = r.store.Confirm("M", "B", a.Lifecycle.InboundID, unsigned(a.Lifecycle.Generation), "ready", nil); err != nil {
			return lc.LifecycleSnapshot{}, err
		}
		if result.Applied, err = r.store.Applied("M", "B", a.Lifecycle.InboundID); err != nil {
			return lc.LifecycleSnapshot{}, err
		}
	}
	m := r.store.Measure(a.Lifecycle.LifecyclePeer, receive, reply)
	if err = hook(r.replyApply); err != nil {
		return lc.LifecycleSnapshot{}, err
	}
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

func (r *storeRPC) LifecycleLease(ctx context.Context, l lc.LifecycleLease) (lc.LifecycleLease, error) {
	if err := ctx.Err(); err != nil {
		return lc.LifecycleLease{}, err
	}
	r.leases = append(r.leases, l)
	receive, _ := r.exchange()
	if err := hook(r.sendLease); err != nil {
		return lc.LifecycleLease{}, err
	}
	raw, err := json.Marshal(l)
	if err != nil {
		return lc.LifecycleLease{}, err
	}
	var got lc.LifecycleLease
	if err = lc.Decode(raw, &got); err == nil {
		got, err = r.store.Lease(got, receive)
	}
	if err != nil {
		r.refused++
		return lc.LifecycleLease{}, wireError(err)
	}
	if err = hook(r.replyLease); err != nil {
		return lc.LifecycleLease{}, err
	}
	return got, nil
}

func (r *storeRPC) LifecycleSnapshot(_ context.Context, p lc.LifecyclePeer, next string) (lc.LifecycleSnapshot, error) {
	receive, reply := r.exchange()
	if err := hook(r.sendSnapshot); err != nil {
		return lc.LifecycleSnapshot{}, err
	}
	out, err := r.store.Snapshot(p, receive, reply, next)
	if err != nil {
		return out, wireError(err)
	}
	return out, hook(r.replySnapshot)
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
		1_800_000_001_000, 1_800_000_001_000); err != nil {
		t.Fatal(err)
	}
	if err = db.Exec("INSERT INTO master_peer VALUES('B',7,'M',4,NULL,0,1)").Error; err != nil {
		t.Fatal(err)
	}
	d := NewRenewalDispatcher()
	d.now = func() int64 { return rpc.now }
	return d, rpc, store
}

func syncTarget(t *testing.T, d *RenewalDispatcher, rpc *storeRPC) {
	t.Helper()
	if err := d.Sync(t.Context(), "B", rpc); err != nil {
		t.Fatal(err)
	}
}

// settleClients publishes one inbound per entry and confirms it on both sides,
// so the next Sync owes a first lease to every client.
func settleClients(t *testing.T, d *RenewalDispatcher, rpc *storeRPC, inbounds map[string][]string) {
	t.Helper()
	for inbound, clients := range inbounds {
		a := desiredInbound(t, inbound, "1", clients...)
		if err := d.PublishDesired(a); err != nil {
			t.Fatal(err)
		}
		if _, err := rpc.store.Apply(a, rpc.now); err != nil {
			t.Fatal(err)
		}
		if err := rpc.store.Confirm("M", "B", inbound, 1, "ready", nil); err != nil {
			t.Fatal(err)
		}
		d.settle(a)
	}
}

func clientIDs(prefix string, n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("%s%03d", prefix, i)
	}
	return ids
}

// leasedLinks counts links the node currently serves under a live cutoff.
func leasedLinks(t *testing.T, now int64) int64 {
	t.Helper()
	var n int64
	if err := database.GetDB().Raw("SELECT count(*) FROM replica_link WHERE cutoff_ms>?", now).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	return n
}

func desiredInbound(t *testing.T, inbound, generation string, clients ...string) lc.LifecycleApply {
	t.Helper()
	a := desiredApply(t, generation, "1", true)
	a.Lifecycle.InboundID = inbound
	base, members, settings := a.Lifecycle.Members[0], []lc.LifecycleMember{}, []map[string]any{}
	for _, id := range clients {
		m := base
		m.ClientID, m.Email, m.ContractID = id, id+"@x", "p-"+id
		members = append(members, m)
		settings = append(settings, map[string]any{"email": m.Email, "enable": true, "totalGB": 1000})
	}
	raw, err := json.Marshal(map[string]any{"clients": settings})
	if err != nil {
		t.Fatal(err)
	}
	a.Lifecycle.Members, a.Inbound.Settings = members, string(raw)
	if a.Digest, err = a.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	return a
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
		syncTarget(t, dispatcher, rpc)
	}
	desired := desiredApply(t, "1", "1", true)
	if err := dispatcher.PublishDesired(desired); err != nil {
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
	dispatcher.block(desired)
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
	syncTarget(t, dispatcher, rpc)
	if err := store.Confirm("M", "B", "i9", 1, "denied", nil); err != nil {
		t.Fatal(err)
	}
	rpc.now += 10
	syncTarget(t, dispatcher, rpc)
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
	syncTarget(t, dispatcher, rpc)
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
	rpc.now += 100
	syncTarget(t, dispatcher, rpc)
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
	node, peer, err := TargetPeer("B")
	if want := (lc.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B"}); err != nil || node != 7 || peer != want {
		t.Fatalf("target peer = %d %+v %v", node, peer, err)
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

// A lost grant may only be repeated while the node still holds the clock
// measurement it echoes; afterwards the next sequence replaces it.
func TestDispatchReplayAndKeyChange(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	settleClients(t, d, r, map[string][]string{"i9": {"c7"}})
	lose := true
	r.sendLease = func() error {
		var payload string
		if err := database.GetDB().Raw("SELECT payload FROM master_lease").Scan(&payload).Error; err != nil {
			t.Fatal(err)
		}
		sent, _ := json.Marshal(r.leases[len(r.leases)-1].Grants[0])
		if payload != string(sent) {
			t.Fatalf("sent %s before persisting it: %s", sent, payload)
		}
		if lose {
			return errLost
		}
		return nil
	}
	attempt := func(after int64) lc.LifecycleGrant {
		t.Helper()
		r.now += after
		sent := len(r.leases)
		if err := d.Sync(t.Context(), "B", r); err != nil && !errors.Is(err, errLost) {
			t.Fatal(err)
		}
		if len(r.leases) != sent+1 {
			t.Fatalf("sent %d lease requests", len(r.leases)-sent)
		}
		return r.leases[sent].Grants[0]
	}
	first := attempt(0)
	if retry := attempt(1000); retry != first {
		t.Fatalf("same measurement redated %+v to %+v", first, retry)
	}
	lose = false
	next := attempt(5000)
	if next.LeaseSeq != "2" || next.MeasurementID == first.MeasurementID || next.IssuedMS != decimalInt(r.now) {
		t.Fatalf("changed measurement repeated a doomed grant: %+v then %+v", first, next)
	}
	if n := leasedLinks(t, r.now); n != 1 {
		t.Fatal("the node did not install the replacement")
	}
	a := desiredInbound(t, "i9", "2", "c7")
	a.Lifecycle.Members[0].MemberRevision = "2"
	var err error
	if a.Digest, err = a.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	if err = d.PublishDesired(a); err != nil {
		t.Fatal(err)
	}
	if _, err = r.store.Apply(a, r.now); err != nil {
		t.Fatal(err)
	}
	d.settle(a)
	if g := attempt(1000); g.LeaseSeq != "3" || g.MemberRevision != "2" {
		t.Fatalf("key change %+v", g)
	}
}

// Tick 3 is the last use of its measurement, so tick 4 cannot repeat the grant.
func TestDispatchLostLeaseNeverReachesCutoff(t *testing.T) {
	for _, lost := range []string{"request", "reply"} {
		t.Run(lost, func(t *testing.T) {
			d, r, store := dispatchFixture(t)
			settleClients(t, d, r, map[string][]string{"i9": {"c7"}})
			tick := 0
			lose := func() error {
				if tick == 3 {
					return errLost
				}
				return nil
			}
			if lost == "request" {
				r.sendLease = lose
			} else {
				r.replyLease = lose
			}
			for ; tick < 12; tick++ {
				if err := d.Sync(t.Context(), "B", r); err != nil && !errors.Is(err, errLost) {
					t.Fatalf("tick %d: %v", tick, err)
				}
				expired, err := store.Expire(r.now)
				if err != nil || len(expired) != 0 {
					t.Fatalf("tick %d withdrew %+v %v", tick, expired, err)
				}
				r.now += 5000
			}
			if r.refused != 0 {
				t.Fatalf("the node refused %d requests", r.refused)
			}
		})
	}
}

func TestDispatchLeasesEveryClientInsideTheMeasurementTTL(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	r.oneWay = 50
	settleClients(t, d, r, map[string][]string{"i9": clientIDs("c", 600)})
	r.mark = time.Now()
	syncTarget(t, d, r)
	if n := leasedLinks(t, r.now); n != 600 {
		t.Fatalf("%d of 600 clients leased, %d requests refused", n, r.refused)
	}
	var pending int64
	if err := database.GetDB().Raw("SELECT count(*) FROM master_lease WHERE acknowledged=0").Scan(&pending).Error; err != nil || pending != 0 {
		t.Fatalf("%d confirmed grants stayed unacknowledged: %v", pending, err)
	}
}

func TestDispatchRemeasuresDuringALongPass(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	inbounds := map[string][]string{}
	for _, id := range clientIDs("i", 6) {
		inbounds[id] = []string{"c-" + id}
	}
	settleClients(t, d, r, inbounds)
	r.sendLease = func() error { r.now += 3000; return nil }
	syncTarget(t, d, r)
	if n := leasedLinks(t, r.now); n != 6 || r.refused != 0 {
		t.Fatalf("%d of 6 inbounds leased, %d refused", n, r.refused)
	}
}

func TestDispatchIsolatesARefusedGrant(t *testing.T) {
	d, r, store := dispatchFixture(t)
	settleClients(t, d, r, map[string][]string{"i9": clientIDs("c", 100)})
	if err := store.SetLocalDeny("M", "B", "c050", true, "emergency"); err != nil {
		t.Fatal(err)
	}
	denied := map[lc.LifecycleGrant]int{}
	for tick := range 9 {
		sent := len(r.leases)
		syncTarget(t, d, r)
		requests := r.leases[sent:]
		// Isolation is paid once; afterwards the bad grant only costs its probe.
		if tick > 0 && len(requests) > 2 {
			t.Fatalf("tick %d sent %d lease requests", tick, len(requests))
		}
		for _, l := range requests {
			if len(l.Grants) == 1 && l.Grants[0].ClientID == "c050" {
				denied[l.Grants[0]]++
			}
		}
		expired, err := store.Expire(r.now)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range expired {
			if s.ClientID != "c050" {
				t.Fatalf("tick %d withdrew healthy %s", tick, s.ClientID)
			}
		}
		if n := leasedLinks(t, r.now); n != 99 {
			t.Fatalf("tick %d leased %d of 99 healthy clients", tick, n)
		}
		r.now += 5000
	}
	if len(denied) < 2 {
		t.Fatalf("the refused link was probed %d times", len(denied))
	}
	for g, n := range denied {
		if n != 1 {
			t.Fatalf("refused bytes sent %d times: %+v", n, g)
		}
	}
	if err := store.SetLocalDeny("M", "B", "c050", false, ""); err != nil {
		t.Fatal(err)
	}
	r.now += maxRetryMS
	syncTarget(t, d, r)
	if n := leasedLinks(t, r.now); n != 100 {
		t.Fatalf("%d of 100 leased after the local stop was cleared", n)
	}
}

// An apply that outlived its deadline replaces the node's measurement after the
// master read it. That refuses every grant at once, not a single bad one.
func TestDispatchRecoversASupersededMeasurementAtOnce(t *testing.T) {
	d, r, store := dispatchFixture(t)
	settleClients(t, d, r, map[string][]string{"i9": clientIDs("c", 20)})
	syncTarget(t, d, r)
	r.now += 5000
	store.Measure(lc.LifecyclePeer{AuthorityID: "M", TargetID: "B"}, r.now, r.now)
	sent := len(r.leases)
	syncTarget(t, d, r)
	if r.refused != 1 || len(r.leases) != sent+2 {
		t.Fatalf("%d requests, %d refused", len(r.leases)-sent, r.refused)
	}
	var renewed int64
	if err := database.GetDB().Raw("SELECT count(*) FROM replica_link WHERE issued_ms=?", r.now).Scan(&renewed).Error; err != nil || renewed != 20 {
		t.Fatalf("%d of 20 leases renewed: %v", renewed, err)
	}
}

// Each pass is cut after one request and i000 always loses it, so a fixed
// order would never reach the other inbounds.
func TestDispatchCutPassesStarveNoInbound(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	settleClients(t, d, r, map[string][]string{"i000": {"a"}, "i001": {"b"}, "i002": {"c"}})
	for range 4 {
		ctx, cancel := context.WithCancel(t.Context())
		r.sendLease = func() error {
			cancel()
			if r.leases[len(r.leases)-1].InboundID == "i000" {
				return errLost
			}
			return nil
		}
		if err := d.Sync(ctx, "B", r); err != nil && !errors.Is(err, errLost) && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		cancel()
		r.now += 5000
	}
	if n := leasedLinks(t, r.now); n != 2 {
		t.Fatalf("%d of 2 reachable inbounds leased", n)
	}
}

func TestDispatchDeliveriesDoNotStarveSettledLeases(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(r *storeRPC)
	}{
		{"hanging applies", func(r *storeRPC) {
			r.sendApply = func() error { r.now += 10000; return context.DeadlineExceeded }
		}},
		{"unreadable conflict", func(r *storeRPC) {
			r.sendApply = func() error {
				r.sendSnapshot = func() error { r.sendSnapshot = nil; return errLost }
				return lc.ErrConflict
			}
		}},
		{"lost apply reply", func(r *storeRPC) {
			r.replyApply = func() error { return errLost }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, r, store := dispatchFixture(t)
			settleClients(t, d, r, map[string][]string{"i9": {"c7"}})
			for _, id := range []string{"i1", "i2", "i3", "i4"} {
				if err := d.PublishDesired(desiredInbound(t, id, "1", "c-"+id)); err != nil {
					t.Fatal(err)
				}
			}
			tc.setup(r)
			for tick := range 8 {
				if err := d.Sync(t.Context(), "B", r); err != nil {
					t.Fatalf("tick %d: %v", tick, err)
				}
				if n := leasedLinks(t, r.now); n != 1 {
					t.Fatalf("tick %d: the settled inbound lost its lease", tick)
				}
				if expired, err := store.Expire(r.now); err != nil || len(expired) != 0 {
					t.Fatalf("tick %d withdrew %+v %v", tick, expired, err)
				}
				r.now += 5000
			}
			if r.refused != 0 {
				t.Fatalf("the node refused %d leases", r.refused)
			}
		})
	}
}

// An invalid payload is that inbound's problem; a refusal is the peer's.
func TestDispatchRejectedInboundKeepsTheOthersLeased(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		leased int64
	}{{"invalid payload", lc.ErrInvalid, 1}, {"refused peer", lc.ErrRefused, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			d, r, _ := dispatchFixture(t)
			settleClients(t, d, r, map[string][]string{"i9": {"c7"}})
			if err := d.PublishDesired(desiredInbound(t, "i1", "1", "c1")); err != nil {
				t.Fatal(err)
			}
			applies := 0
			r.sendApply = func() error { applies++; return tc.err }
			for range 8 {
				syncTarget(t, d, r)
				r.now += 5000
			}
			if n := leasedLinks(t, r.now); n != tc.leased {
				t.Fatalf("%d leases, want %d", n, tc.leased)
			}
			if applies != 1 {
				t.Fatalf("the rejected payload was sent %d times", applies)
			}
			if err := d.PublishDesired(desiredInbound(t, "i1", "2", "c1")); err != nil {
				t.Fatal(err)
			}
			syncTarget(t, d, r)
			if applies != 2 {
				t.Fatal("a new desired generation stayed parked")
			}
		})
	}
}

func TestDispatchRealRTT(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	if err := d.PublishDesired(desiredApply(t, "1", "1", true)); err != nil {
		t.Fatal(err)
	}
	r.oneWay, r.work = 20, 10
	syncTarget(t, d, r)
	if c := d.target("B").clock; c == nil || c.OffsetMinMS != -20 || c.OffsetMaxMS != 20 {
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
