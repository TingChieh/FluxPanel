package service

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
)

const (
	leaseDurationMS    = 30000
	leaseUncertaintyMS = 2000
	leaseRefreshMS     = 5000
	clockBudgetMS      = 2000
	// Below the five-second tick, so RPC latency never skips a whole tick.
	leaseDueMS = 4000
	// Half the wire limit: a node must check a whole batch inside its drift budget.
	leaseBatchSize = lc.MaxEntries / 2
	// Extra requests one pass may spend isolating refused grants.
	maxLeaseProbes = 64
	maxRetryMS     = 60000
	// One blocked row withholds the target's leases, a rejected row only its own.
	blockedRetryAtMS  = int64(math.MaxInt64)
	rejectedRetryAtMS = blockedRetryAtMS - 1
)

// peerClock is the newest authenticated measurement of one target's clock.
type peerClock struct {
	MeasurementID string
	OffsetMinMS   int64
	OffsetMaxMS   int64
	MeasuredMS    int64
}

type leaseLink struct{ inbound, client string }

// leaseRefusal keeps one grant the peer refused on its own out of the shared
// batches until its next probe.
type leaseRefusal struct {
	key     string
	count   int
	retryMS int64
}

// dispatchTarget is only touched by the single Sync holding running. A nil
// clock means the peer may hold a newer measurement than the last one read.
type dispatchTarget struct {
	id      string
	running sync.Mutex
	clock   *peerClock
	refused map[leaseLink]leaseRefusal
}

// RenewalDispatcher publishes desired inbound state, dispatches it to an
// enrolled target and refreshes authority leases. It never decides policy: it
// only delivers what a committed decision already contains.
type RenewalDispatcher struct {
	now func() int64

	mu      sync.Mutex
	targets map[string]*dispatchTarget
}

func NewRenewalDispatcher() *RenewalDispatcher {
	return &RenewalDispatcher{now: func() int64 { return time.Now().UnixMilli() }, targets: map[string]*dispatchTarget{}}
}

func (d *RenewalDispatcher) target(id string) *dispatchTarget {
	d.mu.Lock()
	defer d.mu.Unlock()
	t := d.targets[id]
	if t == nil {
		t = &dispatchTarget{id: id, refused: map[leaseLink]leaseRefusal{}}
		d.targets[id] = t
	}
	return t
}

// PublishDesired stores the next full payload for one target inbound. The
// generation only ever increases, so a rejected dispatch is superseded rather
// than retried forever.
func (d *RenewalDispatcher) PublishDesired(a lc.LifecycleApply) error {
	content, err := json.Marshal(a)
	if err != nil {
		return err
	}
	if err = lc.Decode(content, &lc.LifecycleApply{}); err != nil {
		return err
	}
	return database.GetDB().Transaction(func(tx *gorm.DB) error {
		var generation int64
		if err := tx.Raw("SELECT generation FROM desired_inbound WHERE target_id=? AND inbound_id=?",
			a.Lifecycle.TargetID, a.Lifecycle.InboundID).Scan(&generation).Error; err != nil {
			return err
		}
		if unsigned(a.Lifecycle.Generation) <= generation {
			return lc.ErrConflict
		}
		return tx.Exec(`INSERT INTO desired_inbound(target_id,inbound_id,generation,content,digest,ack_generation,ack_digest,retry_at_ms,retry_count)
		 VALUES(?,?,?,?,?,0,'',0,0)
		 ON CONFLICT(target_id,inbound_id) DO UPDATE SET generation=excluded.generation,content=excluded.content,
		 digest=excluded.digest,retry_at_ms=0,retry_count=0`,
			a.Lifecycle.TargetID, a.Lifecycle.InboundID, unsigned(a.Lifecycle.Generation), content, a.Digest).Error
	})
}

// Sync renews the leases of settled inbounds, then dispatches every due
// delivery. A target already being synced is left to that run.
func (d *RenewalDispatcher) Sync(ctx context.Context, target string, rpc runtime.LifecycleRPC) error {
	t := d.target(target)
	if !t.running.TryLock() {
		return nil
	}
	defer t.running.Unlock()
	leasedMS := d.now()
	errs := []error{d.refreshLeases(ctx, t, rpc)}
	rows, err := dueDeliveries(target, d.now())
	errs = append(errs, err)
	for _, row := range rows {
		if ctx.Err() != nil {
			break
		}
		errs = append(errs, d.deliver(ctx, t, rpc, row))
		// A long queue of deliveries must not outlive the leases it waits beside.
		if d.now()-leasedMS >= leaseRefreshMS {
			leasedMS = d.now()
			errs = append(errs, d.refreshLeases(ctx, t, rpc))
		}
	}
	if len(rows) > 0 && ctx.Err() == nil {
		errs = append(errs, d.refreshLeases(ctx, t, rpc))
	}
	return errors.Join(errs...)
}

// measure returns a clock measurement young enough to reach the peer before
// it expires, pulling a snapshot when the last one is missing or too old.
func (d *RenewalDispatcher) measure(ctx context.Context, t *dispatchTarget, rpc runtime.LifecycleRPC, a lc.LifecycleApply) (peerClock, error) {
	if t.clock != nil {
		if age := d.now() - t.clock.MeasuredMS; age >= -clockBudgetMS && age <= leaseRefreshMS {
			return *t.clock, nil
		}
	}
	if _, err := d.snapshot(ctx, t, rpc, a.Lifecycle.LifecyclePeer, ""); err != nil {
		if permanent(err) {
			d.block(t.id, a.Lifecycle.InboundID)
		}
		return peerClock{}, fmt.Errorf("%w: %w", errNoMeasurement, err)
	}
	if t.clock == nil {
		return peerClock{}, errNoMeasurement
	}
	return *t.clock, nil
}

// snapshot also replaces the measurement, which the peer may supersede even
// when its reply is lost.
func (d *RenewalDispatcher) snapshot(ctx context.Context, t *dispatchTarget, rpc runtime.LifecycleRPC, p lc.LifecyclePeer, next string) (lc.LifecycleSnapshot, error) {
	t.clock = nil
	sent := d.now()
	reply, err := rpc.LifecycleSnapshot(ctx, p, next)
	if err == nil {
		t.recordClock(reply, sent, d.now())
	}
	return reply, err
}

type delivery struct {
	InboundID  string `gorm:"column:inbound_id"`
	Generation int64  `gorm:"column:generation"`
	Content    []byte `gorm:"column:content"`
	Digest     string `gorm:"column:digest"`
	RetryCount int64  `gorm:"column:retry_count"`
}

// Deliveries that keep failing go last, so they cannot starve the others.
func dueDeliveries(target string, nowMS int64) ([]delivery, error) {
	var rows []delivery
	err := database.GetDB().Raw(`SELECT inbound_id,generation,content,digest,retry_count FROM desired_inbound
	 WHERE target_id=? AND ack_generation<generation AND retry_at_ms<=? ORDER BY retry_count,inbound_id`, target, nowMS).Scan(&rows).Error
	return rows, err
}

func (d *RenewalDispatcher) deliver(ctx context.Context, t *dispatchTarget, rpc runtime.LifecycleRPC, row delivery) error {
	var a lc.LifecycleApply
	if err := json.Unmarshal(row.Content, &a); err != nil {
		return err
	}
	t.clock = nil
	sent := d.now()
	reply, err := rpc.LifecycleApply(ctx, a)
	received := d.now()
	if err == nil {
		t.recordClock(reply, sent, received)
		// Only a confirmed runtime state settles the acknowledged generation.
		for _, applied := range reply.Applied {
			if applied.InboundID == row.InboundID && applied.Generation == decimalInt(row.Generation) &&
				applied.Digest == row.Digest && applied.Runtime != "pending" {
				d.settle(t.id, row.InboundID, row.Generation, row.Digest)
			}
		}
		return nil
	}
	if errors.Is(err, lc.ErrRefused) {
		d.block(t.id, row.InboundID)
		return nil
	}
	if errors.Is(err, lc.ErrInvalid) {
		d.reject(t.id, row)
		return nil
	}
	if errors.Is(err, lc.ErrConflict) {
		settled, rerr := d.resolveConflict(ctx, t, rpc, row)
		if settled {
			return nil
		}
		err = rerr
	}
	d.backoff(t.id, row.InboundID, row.RetryCount)
	if err != nil {
		logger.Warningf("lifecycle dispatch to %s/%s failed: %v", t.id, row.InboundID, err)
	}
	return nil
}

// resolveConflict applies the readback rules: a superseded generation is
// dropped, an already applied digest settles, and a peer that is unexpectedly
// ahead fences that target for review.
func (d *RenewalDispatcher) resolveConflict(ctx context.Context, t *dispatchTarget, rpc runtime.LifecycleRPC, row delivery) (bool, error) {
	target, inbound, generation, digest := t.id, row.InboundID, row.Generation, row.Digest
	var current struct {
		Generation int64  `gorm:"column:generation"`
		Content    []byte `gorm:"column:content"`
	}
	if err := database.GetDB().Raw("SELECT generation,content FROM desired_inbound WHERE target_id=? AND inbound_id=?", target, inbound).Scan(&current).Error; err != nil {
		return false, err
	}
	if current.Generation != generation {
		// The rejected generation was superseded; the latest dispatch covers it.
		return true, nil
	}
	var a lc.LifecycleApply
	if err := json.Unmarshal(current.Content, &a); err != nil {
		return false, err
	}
	seen := map[string]bool{}
	for next := ""; !seen[next]; {
		seen[next] = true
		snapshot, err := d.snapshot(ctx, t, rpc, a.Lifecycle.LifecyclePeer, next)
		if err != nil {
			if permanent(err) {
				d.block(target, inbound)
				return true, nil
			}
			return false, err
		}
		for _, applied := range snapshot.Applied {
			if applied.InboundID != inbound {
				continue
			}
			if applied.Generation == decimalInt(generation) && applied.Digest == digest && applied.Runtime != "pending" {
				d.settle(target, inbound, generation, digest)
				return true, nil
			}
			if unsigned(applied.Generation) > generation {
				// The peer is ahead of committed state: stop issuing and review.
				d.block(target, inbound)
				return true, nil
			}
		}
		next = snapshot.Next
		if next == "" {
			return false, nil
		}
	}
	return false, lc.ErrConflict
}

func permanent(err error) bool { return errors.Is(err, lc.ErrRefused) || errors.Is(err, lc.ErrInvalid) }

func (d *RenewalDispatcher) settle(target, inbound string, generation int64, digest string) {
	if err := database.GetDB().Exec(`UPDATE desired_inbound SET ack_generation=?,ack_digest=?,retry_count=0,retry_at_ms=0
	 WHERE target_id=? AND inbound_id=? AND generation=? AND digest=?`, generation, digest, target, inbound, generation, digest).Error; err != nil {
		logger.Warning("lifecycle ack settlement failed:", err)
	}
}

func (d *RenewalDispatcher) backoff(target, inbound string, retries int64) {
	delay := int64(1000) << min(retries, 6)
	if delay > maxRetryMS {
		delay = maxRetryMS
	}
	// Jitter keeps a fleet of retries from synchronizing.
	delay = delay/2 + rand.Int63n(delay/2+1)
	if err := database.GetDB().Exec("UPDATE desired_inbound SET retry_count=retry_count+1,retry_at_ms=? WHERE target_id=? AND inbound_id=?",
		d.now()+delay, target, inbound).Error; err != nil {
		logger.Warning("lifecycle retry scheduling failed:", err)
	}
}

// reject parks one payload the peer found invalid until its desired state
// changes. The peer itself is healthy, so its other inbounds keep their leases.
func (d *RenewalDispatcher) reject(target string, row delivery) {
	logger.Warningf("lifecycle payload %s/%s generation %d was rejected as invalid", target, row.InboundID, row.Generation)
	if err := database.GetDB().Exec("UPDATE desired_inbound SET retry_at_ms=? WHERE target_id=? AND inbound_id=? AND generation=?",
		rejectedRetryAtMS, target, row.InboundID, row.Generation).Error; err != nil {
		logger.Warning("lifecycle rejection failed:", err)
	}
}

// block fences the whole target for review: no lease leaves until an operator
// repairs it.
func (d *RenewalDispatcher) block(target, inbound string) {
	if err := database.GetDB().Exec("UPDATE desired_inbound SET retry_at_ms=? WHERE target_id=? AND inbound_id=?", blockedRetryAtMS, target, inbound).Error; err != nil {
		logger.Warning("lifecycle block failed:", err)
	}
}

// recordClock bounds the peer's clock with its own answer: with master send
// m0 and receive m3 and peer receive n1 and reply n2, the offset lies in
// [n2-m3, n1-m0].
func (t *dispatchTarget) recordClock(reply lc.LifecycleSnapshot, sentMS, receivedMS int64) {
	if reply.MeasurementID == "" || receivedMS < sentMS || unsigned(reply.ReplyMS) < unsigned(reply.ReceiveMS) {
		return
	}
	offsetMin := unsigned(reply.ReplyMS) - receivedMS
	offsetMax := unsigned(reply.ReceiveMS) - sentMS
	if offsetMin > offsetMax || offsetMin < -clockBudgetMS || offsetMax > clockBudgetMS {
		return
	}
	t.clock = &peerClock{MeasurementID: reply.MeasurementID, OffsetMinMS: offsetMin, OffsetMaxMS: offsetMax, MeasuredMS: receivedMS}
}

// leasable selects settled inbounds of an enrolled, unblocked target. It is
// evaluated again under the writer before every issuance.
const leasable = ` FROM desired_inbound WHERE target_id=@target AND ack_generation=generation
 AND EXISTS(SELECT 1 FROM master_peer WHERE target_id=@target AND enrolled=1
 AND authority_id=json_extract(desired_inbound.content,'$.lifecycle.authorityId')
 AND epoch=CAST(json_extract(desired_inbound.content,'$.lifecycle.epoch') AS INTEGER))
 AND NOT EXISTS(SELECT 1 FROM desired_inbound WHERE target_id=@target AND retry_at_ms=@blocked)`

type leaseRow struct {
	ClientID     string `gorm:"column:client_id"`
	GrantKey     string `gorm:"column:grant_key"`
	Payload      string `gorm:"column:payload"`
	IssuedMS     int64  `gorm:"column:issued_ms"`
	LeaseSeq     int64  `gorm:"column:lease_seq"`
	UntilMS      int64  `gorm:"column:until_ms"`
	Acknowledged bool   `gorm:"column:acknowledged"`
}

// current reports whether the row still covers this grant key.
func (r leaseRow) current(key string, nowMS int64) bool {
	return r.GrantKey == key && r.UntilMS-leaseUncertaintyMS > nowMS
}

// urgency orders by cutoff. An unconfirmed lease counts from its last attempt,
// so a batch that keeps getting lost cannot hold the head of the queue.
func (r leaseRow) urgency() int64 {
	if r.Acknowledged || r.LeaseSeq == 0 {
		return r.UntilMS
	}
	return r.IssuedMS + leaseDurationMS
}

func leaseRows(db *gorm.DB, target, inbound string, clients []string) (map[string]leaseRow, error) {
	var rows []leaseRow
	err := db.Raw(`SELECT client_id,grant_key,payload,issued_ms,lease_seq,until_ms,acknowledged FROM master_lease
	 WHERE target_id=? AND inbound_id=? AND client_id IN ?`, target, inbound, clients).Scan(&rows).Error
	out := make(map[string]leaseRow, len(rows))
	for _, row := range rows {
		out[row.ClientID] = row
	}
	return out, err
}

// leaseBatch is one lease request: links of a single inbound, most urgent
// first. A probe holds one link the peer refused before.
type leaseBatch struct {
	apply   lc.LifecycleApply
	members []lc.LifecycleMember
	urgency int64
	probe   bool
}

func (b leaseBatch) with(members []lc.LifecycleMember) leaseBatch {
	b.members = members
	return b
}

func (b leaseBatch) clients() []string {
	ids := make([]string, len(b.members))
	for i, m := range b.members {
		ids[i] = m.ClientID
	}
	return ids
}

// dueLeases lists shared batches by urgency and separate probes for links the
// peer refused on their own.
func (d *RenewalDispatcher) dueLeases(t *dispatchTarget) (batches, probes []leaseBatch, err error) {
	var rows []struct {
		Content []byte `gorm:"column:content"`
	}
	if err = database.GetDB().Raw("SELECT content"+leasable+" ORDER BY inbound_id",
		map[string]any{"target": t.id, "blocked": blockedRetryAtMS}).Scan(&rows).Error; err != nil {
		return nil, nil, err
	}
	nowMS := d.now()
	refused := map[leaseLink]leaseRefusal{}
	for _, row := range rows {
		b := leaseBatch{}
		if err = json.Unmarshal(row.Content, &b.apply); err != nil {
			return nil, nil, err
		}
		c := b.apply.Lifecycle
		if !c.Enabled || c.Operation != "replace" {
			continue
		}
		prior, err := leaseRows(database.GetDB(), t.id, c.InboundID, b.with(c.Members).clients())
		if err != nil {
			return nil, nil, err
		}
		for _, m := range c.Members {
			if !m.Allow || leaseUntil(m, nowMS)-nowMS <= leaseUncertaintyMS {
				continue
			}
			_, key, err := leaseKey(b.apply, m)
			if err != nil {
				return nil, nil, err
			}
			link := leaseLink{c.InboundID, m.ClientID}
			if r, ok := t.refused[link]; ok && r.key == key {
				refused[link] = r
				if nowMS >= r.retryMS {
					probe := b.with([]lc.LifecycleMember{m})
					probe.probe, probe.urgency = true, r.retryMS
					probes = append(probes, probe)
				}
				continue
			}
			if last := prior[m.ClientID]; !last.Acknowledged || !last.current(key, nowMS) || nowMS-last.IssuedMS >= leaseDueMS {
				b.members = append(b.members, m)
			}
		}
		slices.SortStableFunc(b.members, func(x, y lc.LifecycleMember) int {
			return cmp.Compare(prior[x.ClientID].urgency(), prior[y.ClientID].urgency())
		})
		// Even maximum-size grants keep such a batch far below the 4 MiB body cap.
		for members := range slices.Chunk(b.members, leaseBatchSize) {
			batch := b.with(members)
			batch.urgency = prior[members[0].ClientID].urgency()
			batches = append(batches, batch)
		}
	}
	t.refused = refused
	byUrgency := func(x, y leaseBatch) int { return cmp.Compare(x.urgency, y.urgency) }
	slices.SortStableFunc(batches, byUrgency)
	slices.SortStableFunc(probes, byUrgency)
	return batches, probes, nil
}

// refreshLeases renews every due link of a settled inbound. The peer installs
// a request all-or-nothing, so a refused batch is halved until the bad grant
// stands alone, after all other batches had their turn.
func (d *RenewalDispatcher) refreshLeases(ctx context.Context, t *dispatchTarget, rpc runtime.LifecycleRPC) error {
	batches, probes, err := d.dueLeases(t)
	if err != nil {
		return err
	}
	var errs []error
	var split []leaseBatch
	remeasured := false
	for _, b := range batches {
		err := d.lease(ctx, t, rpc, b)
		if refusedGrant(err) && !remeasured {
			// A superseded measurement refuses every grant alike.
			remeasured, t.clock = true, nil
			err = d.lease(ctx, t, rpc, b)
		}
		if refusedGrant(err) {
			split = append(split, d.divide(t, b)...)
		} else if err != nil {
			errs = append(errs, err)
			if stopsLeasing(ctx, err) {
				return errors.Join(errs...)
			}
		}
	}
	// Depth first, so every pass settles or isolates links for good.
	slices.Reverse(probes)
	stack := append(probes, split...)
	for budget := maxLeaseProbes; budget > 0 && len(stack) > 0; budget-- {
		b := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		err := d.lease(ctx, t, rpc, b)
		if refusedGrant(err) {
			stack = append(stack, d.divide(t, b)...)
		} else if err != nil {
			errs = append(errs, err)
			if stopsLeasing(ctx, err) {
				break
			}
		}
	}
	return errors.Join(errs...)
}

var errNoMeasurement = errors.New("lifecycle target has no usable clock measurement")

func refusedGrant(err error) bool {
	return !errors.Is(err, errNoMeasurement) &&
		(errors.Is(err, lc.ErrConflict) || errors.Is(err, lc.ErrInvalid) || errors.Is(err, lc.ErrTooLarge))
}

func stopsLeasing(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, lc.ErrRefused) || errors.Is(err, lc.ErrDisabled) || errors.Is(err, errNoMeasurement)
}

// divide halves a refused batch, or schedules the next probe of a single link.
func (d *RenewalDispatcher) divide(t *dispatchTarget, b leaseBatch) []leaseBatch {
	if half := len(b.members) / 2; half > 0 {
		return []leaseBatch{b.with(b.members[half:]), b.with(b.members[:half])}
	}
	_, key, err := leaseKey(b.apply, b.members[0])
	if err != nil {
		logger.Warning("lifecycle grant key failed:", err)
		return nil
	}
	link := leaseLink{b.apply.Lifecycle.InboundID, b.members[0].ClientID}
	r := t.refused[link]
	if r.count == 0 {
		logger.Warningf("lifecycle lease to %s/%s refused for client %s", t.id, link.inbound, link.client)
	}
	r.key, r.retryMS = key, d.now()+min(int64(leaseRefreshMS)<<min(r.count, 6), maxRetryMS)
	r.count++
	t.refused[link] = r
	return nil
}

// lease issues and sends one batch, then acknowledges the confirmed grants.
func (d *RenewalDispatcher) lease(ctx context.Context, t *dispatchTarget, rpc runtime.LifecycleRPC, b leaseBatch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	clock, err := d.measure(ctx, t, rpc, b.apply)
	if err != nil {
		return err
	}
	grants, err := d.issue(t.id, b, clock)
	if err != nil || len(grants) == 0 {
		return err
	}
	c := b.apply.Lifecycle
	_, err = rpc.LifecycleLease(ctx, lc.LifecycleLease{LifecyclePeer: c.LifecyclePeer, InboundID: c.InboundID, Grants: grants})
	if err != nil {
		if errors.Is(err, lc.ErrRefused) {
			d.block(t.id, c.InboundID)
		}
		return fmt.Errorf("lifecycle lease to %s/%s: %w", t.id, c.InboundID, err)
	}
	return database.GetDB().Transaction(func(tx *gorm.DB) error {
		for _, g := range grants {
			delete(t.refused, leaseLink{c.InboundID, g.ClientID})
			if err := tx.Exec("UPDATE master_lease SET acknowledged=1 WHERE target_id=? AND inbound_id=? AND client_id=? AND lease_seq=?",
				t.id, c.InboundID, g.ClientID, unsigned(g.LeaseSeq)).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

// issue persists every grant of a batch before dispatch, and nothing at all
// once the inbound changed, was blocked or lost its pairing meanwhile.
func (d *RenewalDispatcher) issue(target string, b leaseBatch, clock peerClock) ([]lc.LifecycleGrant, error) {
	var grants []lc.LifecycleGrant
	c := b.apply.Lifecycle
	err := database.GetDB().Transaction(func(tx *gorm.DB) error {
		var settled int64
		if err := tx.Raw("SELECT count(*)"+leasable+" AND inbound_id=@inbound AND generation=@generation AND digest=@digest", map[string]any{
			"target": target, "blocked": blockedRetryAtMS, "inbound": c.InboundID, "generation": unsigned(c.Generation), "digest": b.apply.Digest,
		}).Scan(&settled).Error; err != nil || settled == 0 {
			return err
		}
		prior, err := leaseRows(tx, target, c.InboundID, b.clients())
		if err != nil {
			return err
		}
		nowMS := d.now()
		for _, m := range b.members {
			grant, issued, err := nextGrant(tx, target, b, m, prior[m.ClientID], clock, nowMS)
			if err != nil {
				return err
			}
			if issued {
				grants = append(grants, grant)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return grants, nil
}

func leaseKey(a lc.LifecycleApply, m lc.LifecycleMember) (lc.LifecycleGrant, string, error) {
	key := lc.LifecycleGrant{
		ClientID: m.ClientID, Membership: m.Membership, MemberRevision: m.MemberRevision,
		EnableEpoch: a.Lifecycle.EnableEpoch, Window: m.Window,
	}
	raw, err := json.Marshal(struct {
		Peer lc.LifecyclePeer
		Key  lc.LifecycleGrant
	}{a.Lifecycle.LifecyclePeer, key})
	return key, string(raw), err
}

// leaseUntil caps a lease issued now at every applicable deadline.
func leaseUntil(m lc.LifecycleMember, nowMS int64) int64 {
	until := nowMS + leaseDurationMS
	for _, end := range []string{m.EndMS, childEnd(m)} {
		if end != "" && end != "0" && unsigned(end) < until {
			until = unsigned(end)
		}
	}
	if m.DelayedMS != "0" && unsigned(m.DelayedMS) < until-nowMS {
		until = nowMS + unsigned(m.DelayedMS)
	}
	if m.Child != nil && unsigned(m.Child.DelayedMS) > 0 {
		until = min(until, nowMS+unsigned(m.Child.DelayedMS))
	}
	return until
}

// nextGrant repeats an unconfirmed grant byte for byte while the peer still
// holds its measurement. Any other grant takes the next sequence.
func nextGrant(tx *gorm.DB, target string, b leaseBatch, m lc.LifecycleMember, prior leaseRow, clock peerClock, nowMS int64) (lc.LifecycleGrant, bool, error) {
	grant, key, err := leaseKey(b.apply, m)
	if err != nil {
		return grant, false, err
	}
	until := leaseUntil(m, nowMS)
	if until-nowMS <= leaseUncertaintyMS {
		return grant, false, nil
	}
	if !prior.Acknowledged && !b.probe && prior.current(key, nowMS) {
		var saved lc.LifecycleGrant
		if err = json.Unmarshal([]byte(prior.Payload), &saved); err != nil {
			return saved, false, err
		}
		if saved.MeasurementID == clock.MeasurementID {
			return saved, true, nil
		}
	}
	grant.LeaseSeq, grant.MeasurementID = decimalInt(prior.LeaseSeq+1), clock.MeasurementID
	grant.OffsetMinMS, grant.OffsetMaxMS = decimalInt(clock.OffsetMinMS), decimalInt(clock.OffsetMaxMS)
	grant.IssuedMS, grant.UntilMS = decimalInt(nowMS), decimalInt(until)
	payload, err := json.Marshal(grant)
	if err != nil {
		return grant, false, err
	}
	err = tx.Exec(`INSERT INTO master_lease(target_id,inbound_id,client_id,grant_key,lease_seq,issued_ms,until_ms,measurement_id,payload,acknowledged)
	 VALUES(?,?,?,?,?,?,?,?,?,0)
	 ON CONFLICT(target_id,inbound_id,client_id) DO UPDATE SET grant_key=excluded.grant_key,lease_seq=excluded.lease_seq,
	 issued_ms=excluded.issued_ms,until_ms=excluded.until_ms,measurement_id=excluded.measurement_id,payload=excluded.payload,acknowledged=0`,
		target, b.apply.Lifecycle.InboundID, m.ClientID, key, prior.LeaseSeq+1, nowMS, until, clock.MeasurementID, string(payload)).Error
	return grant, err == nil, err
}

func childEnd(m lc.LifecycleMember) string {
	if m.Child == nil {
		return ""
	}
	return m.Child.EndMS
}
