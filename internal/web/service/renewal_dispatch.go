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
	// The transport's own timeout: what a delivery may take until one was timed,
	// and all that is ever set aside for the next one.
	maxTurnMS = 10000
	// One blocked row withholds the target's leases, a rejected row only its own.
	blockedRetryAtMS  = int64(math.MaxInt64)
	rejectedRetryAtMS = blockedRetryAtMS - 1
)

// DispatchPassLimit bounds one Sync. It ends just before the third five-second
// tick: a pass that missed it would add an idle tick to a 28-second lease.
const DispatchPassLimit = 14 * time.Second

// peerClock is the newest authenticated measurement of one peer's clock. It says
// nothing about another boot, epoch or node behind the same target.
type peerClock struct {
	Peer          lc.LifecyclePeer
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

// dispatchTarget is only touched by the single Sync holding running.
type dispatchTarget struct {
	id      string
	running sync.Mutex
	pairedState
}

// pairedState is everything remembered about the peer of one pairing. The next
// pairing starts afresh, for it may name another node.
type pairedState struct {
	peer lc.LifecyclePeer
	// A nil clock means the peer may hold a newer measurement than the last read.
	clock   *peerClock
	refused map[leaseLink]leaseRefusal
	// queue holds the place of every undelivered inbound, longest waiting first.
	queue []string
	// starved means the last pass had no room for any due delivery.
	starved bool
	// How long the last delivery and the last confirmed lease request took, to
	// tell whether the pass still has room for another one.
	turnMS, leaseMS int64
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
		t = &dispatchTarget{id: id}
		d.targets[id] = t
	}
	return t
}

// PublishDesired stores the next full payload for one target inbound. It refuses
// a generation that does not increase and content built for a replaced pairing.
func (d *RenewalDispatcher) PublishDesired(a lc.LifecycleApply) error {
	content, err := json.Marshal(a)
	if err != nil {
		return err
	}
	if err = lc.Decode(content, &lc.LifecycleApply{}); err != nil {
		return err
	}
	return database.GetDB().Transaction(func(tx *gorm.DB) error {
		var paired bool
		if database.IsPostgresDB(tx) {
			var found int
			if err := tx.Raw(
				"SELECT 1 FROM master_peer WHERE target_id=@target AND authority_id=@authority AND epoch=@epoch FOR UPDATE",
				requestArgs(a),
			).Scan(&found).Error; err != nil {
				return err
			}
			paired = found == 1
		} else {
			if err := tx.Raw("SELECT "+samePairing, requestArgs(a)).Scan(&paired).Error; err != nil {
				return err
			}
		}
		if !paired {
			return fmt.Errorf("%w: target is paired differently", lc.ErrConflict)
		}
		var generation int64
		if err := tx.Raw("SELECT generation FROM desired_inbound WHERE target_id=? AND inbound_id=?",
			a.Lifecycle.TargetID, a.Lifecycle.InboundID).Scan(&generation).Error; err != nil {
			return err
		}
		if unsigned(a.Lifecycle.Generation) <= generation {
			return lc.ErrConflict
		}
		res := tx.Exec(`INSERT INTO desired_inbound(target_id,inbound_id,generation,content,digest,ack_generation,ack_digest,retry_at_ms,retry_count)
		 VALUES(?,?,?,?,?,0,'',0,0)
		 ON CONFLICT(target_id,inbound_id) DO UPDATE SET generation=excluded.generation,content=excluded.content,
		 digest=excluded.digest,retry_at_ms=0,retry_count=0
		 WHERE desired_inbound.generation < excluded.generation`,
			a.Lifecycle.TargetID, a.Lifecycle.InboundID, unsigned(a.Lifecycle.Generation), content, a.Digest)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return lc.ErrConflict
		}
		return nil
	})
}

// samePairing holds while the target is still paired as it was for a request.
// A higher epoch always replaces the pairing, so the pair names one node.
const samePairing = `EXISTS(SELECT 1 FROM master_peer WHERE target_id=@target AND authority_id=@authority AND epoch=@epoch)`

// sameRequest selects the desired row a request was built from, or nothing once
// that row or its pairing was replaced while the answer was on its way.
const sameRequest = ` WHERE target_id=@target AND inbound_id=@inbound AND generation=@generation AND digest=@digest AND ` + samePairing

func pairingArgs(p lc.LifecyclePeer) map[string]any {
	return map[string]any{"target": p.TargetID, "authority": p.AuthorityID, "epoch": unsigned(p.Epoch)}
}

func requestArgs(a lc.LifecycleApply) map[string]any {
	args := pairingArgs(a.Lifecycle.LifecyclePeer)
	args["inbound"], args["generation"], args["digest"] = a.Lifecycle.InboundID, unsigned(a.Lifecycle.Generation), a.Digest
	return args
}

// Sync renews the leases of settled inbounds, then gives each due delivery one
// turn. A target already being synced is left to that run.
func (d *RenewalDispatcher) Sync(ctx context.Context, target string, rpc runtime.LifecycleRPC) error {
	t := d.target(target)
	if !t.running.TryLock() {
		return nil
	}
	defer t.running.Unlock()
	// The pass serves this pairing to its end. After a re-pairing it finds nothing
	// more to send, for its connection leads to the old node.
	_, peer, err := TargetPeer(target)
	if err != nil {
		return err
	}
	if peer != t.peer {
		t.pairedState = pairedState{peer: peer, refused: map[leaseLink]leaseRefusal{}, turnMS: maxTurnMS}
	}
	var errs []error
	var due []string
	leasedMS := int64(0)
	refresh := func() {
		leasedMS = d.now()
		errs = append(errs, d.refreshLeases(ctx, t, rpc))
	}
	// Leases that fill whole passes yield the head of the next one to a delivery.
	lead := t.starved
	if !lead {
		refresh()
	}
	if rows, err := dueDeliveries(target, rejectedRetryAtMS-1); err != nil {
		errs = append(errs, err)
	} else {
		due = t.line(rows, d.now())
	}
	turns, full := 0, false
	for _, inbound := range due {
		first := lead && turns == 0
		if ctx.Err() != nil || !first && d.room(ctx) <= t.turnMS {
			full = true
			break
		}
		began := d.now()
		served, err := d.deliver(ctx, t, rpc, inbound, first)
		errs = append(errs, err)
		if !served {
			if full = ctx.Err() != nil; full {
				t.turnMS = maxTurnMS
			}
			continue
		}
		turns++
		t.turnMS = min(d.now()-began, maxTurnMS)
		t.requeue(inbound)
		// A long queue of deliveries must not outlive the leases it waits beside.
		if d.now()-leasedMS >= leaseRefreshMS {
			refresh()
		}
	}
	t.starved = full && turns == 0
	if (lead || len(due) > 0) && ctx.Err() == nil {
		refresh()
	}
	return errors.Join(errs...)
}

// line gives every waiting row a place and lists the due ones in order. A place
// outlives backoff and new generations, and is lost once nothing waits.
func (t *dispatchTarget) line(rows []delivery, nowMS int64) []string {
	waiting := make(map[string]bool, len(rows))
	for _, row := range rows {
		waiting[row.InboundID] = row.RetryAtMS <= nowMS
	}
	placed := make(map[string]bool, len(rows))
	t.queue = slices.DeleteFunc(t.queue, func(inbound string) bool {
		_, ok := waiting[inbound]
		placed[inbound] = ok
		return !ok
	})
	for _, row := range rows {
		if !placed[row.InboundID] {
			t.queue = append(t.queue, row.InboundID)
		}
	}
	var due []string
	for _, inbound := range t.queue {
		if waiting[inbound] {
			due = append(due, inbound)
		}
	}
	return due
}

// room is the time this pass has left. A request that needs longer is doomed and
// would only waste what older leases can still use.
func (d *RenewalDispatcher) room(ctx context.Context) int64 {
	deadline, ok := ctx.Deadline()
	if !ok {
		return math.MaxInt64
	}
	return deadline.UnixMilli() - d.now()
}

func (t *dispatchTarget) requeue(inbound string) {
	t.queue = append(slices.DeleteFunc(t.queue, func(id string) bool { return id == inbound }), inbound)
}

// measure returns a clock measurement young enough to reach the peer before
// it expires, pulling a snapshot when the last one is missing or too old.
func (d *RenewalDispatcher) measure(ctx context.Context, t *dispatchTarget, rpc runtime.LifecycleRPC, a lc.LifecycleApply) (peerClock, error) {
	if t.clock != nil && t.clock.Peer == a.Lifecycle.LifecyclePeer {
		if age := d.now() - t.clock.MeasuredMS; age >= -clockBudgetMS && age <= leaseRefreshMS {
			return *t.clock, nil
		}
	}
	if _, err := d.snapshot(ctx, t, rpc, a.Lifecycle.LifecyclePeer, ""); err != nil {
		if errors.Is(err, lc.ErrRefused) {
			d.block(a)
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
		t.recordClock(p, reply, sent, d.now())
	}
	return reply, err
}

// delivery is one undelivered row. Its content is read when its turn comes.
type delivery struct {
	InboundID string `gorm:"column:inbound_id"`
	RetryAtMS int64  `gorm:"column:retry_at_ms"`
}

// enrolledPairingSQL holds for desired rows built for the current pairing once
// the peer enrolled; before that it refuses everything, which must not count.
func enrolledPairingSQL(db *gorm.DB) string {
	if database.IsPostgresDB(db) {
		return `EXISTS(SELECT 1 FROM master_peer WHERE target_id=@target AND enrolled=true
 AND authority_id=(convert_from(desired_inbound.content,'UTF8')::jsonb #>> '{lifecycle,authorityId}')
 AND epoch=((convert_from(desired_inbound.content,'UTF8')::jsonb #>> '{lifecycle,epoch}')::bigint))`
	}
	return `EXISTS(SELECT 1 FROM master_peer WHERE target_id=@target AND enrolled=true
 AND authority_id=json_extract(desired_inbound.content,'$.lifecycle.authorityId')
 AND epoch=CAST(json_extract(desired_inbound.content,'$.lifecycle.epoch') AS INTEGER))`
}

func dispatchableSQL(db *gorm.DB) string {
	return ` FROM desired_inbound WHERE target_id=@target AND ack_generation<generation AND retry_at_ms<=@now AND ` + enrolledPairingSQL(db)
}

// dueDeliveries lists what may be sent at one time. Rows seen together for the
// first time queue up in this order, so failing ones stay behind after a restart.
func dueDeliveries(target string, nowMS int64) ([]delivery, error) {
	db := database.GetDB()
	var rows []delivery
	err := db.Raw("SELECT inbound_id,retry_at_ms"+dispatchableSQL(db)+" ORDER BY retry_count,inbound_id",
		map[string]any{"target": target, "now": nowMS}).Scan(&rows).Error
	return rows, err
}

// deliver sends one inbound's payload as it stands now and reports whether that
// was its turn. A lead delivery had the whole pass, so running out counts.
func (d *RenewalDispatcher) deliver(ctx context.Context, t *dispatchTarget, rpc runtime.LifecycleRPC, inbound string, lead bool) (bool, error) {
	var row struct {
		Content    []byte `gorm:"column:content"`
		RetryCount int64  `gorm:"column:retry_count"`
	}
	db := database.GetDB()
	args := pairingArgs(t.peer)
	args["inbound"], args["now"] = inbound, d.now()
	if err := db.Raw("SELECT content,retry_count"+dispatchableSQL(db)+" AND inbound_id=@inbound AND "+samePairing, args).Scan(&row).Error; err != nil || row.Content == nil {
		// Settled, parked or paired again since the pass began.
		return false, err
	}
	var a lc.LifecycleApply
	if err := json.Unmarshal(row.Content, &a); err != nil {
		return true, err
	}
	t.clock = nil
	sent := d.now()
	reply, err := rpc.LifecycleApply(ctx, a)
	received := d.now()
	if err == nil {
		t.recordClock(a.Lifecycle.LifecyclePeer, reply, sent, received)
		for _, applied := range reply.Applied {
			if confirms(applied, a) {
				d.settle(a)
			}
		}
		return true, nil
	}
	if errors.Is(err, lc.ErrRefused) {
		d.block(a)
		return true, nil
	}
	// An explicit 422, or our own encoder refusing bytes the peer would refuse too.
	if errors.Is(err, lc.ErrInvalid) {
		d.reject(a)
		return true, nil
	}
	if errors.Is(err, lc.ErrConflict) {
		settled, rerr := d.resolveConflict(ctx, t, rpc, a)
		if settled {
			return true, nil
		}
		err = rerr
	}
	if ended := ctx.Err(); err != nil && ended != nil && (!lead || errors.Is(ended, context.Canceled)) {
		// Cut off by the pass, not by the peer: keep the place and add no backoff.
		return false, nil
	}
	d.backoff(a, row.RetryCount)
	if err != nil {
		logger.Warningf("lifecycle dispatch to %s/%s failed: %v", t.id, inbound, err)
	}
	return true, nil
}

// confirms reports whether the peer's runtime took exactly this payload. Only
// that settles a generation, never a mere commit.
func confirms(applied lc.LifecycleApplied, a lc.LifecycleApply) bool {
	return applied.InboundID == a.Lifecycle.InboundID && applied.Generation == a.Lifecycle.Generation &&
		applied.Digest == a.Digest && applied.Runtime != "pending"
}

// resolveConflict drops a superseded generation, settles an already applied digest
// and fences a target whose peer is unexpectedly ahead for review.
func (d *RenewalDispatcher) resolveConflict(ctx context.Context, t *dispatchTarget, rpc runtime.LifecycleRPC, a lc.LifecycleApply) (bool, error) {
	var current bool
	if err := database.GetDB().Raw("SELECT EXISTS(SELECT 1 FROM desired_inbound"+sameRequest+")", requestArgs(a)).Scan(&current).Error; err != nil {
		return false, err
	}
	if !current {
		// The rejected generation was superseded; the latest dispatch covers it.
		return true, nil
	}
	seen := map[string]bool{}
	for next := ""; !seen[next]; {
		seen[next] = true
		snapshot, err := d.snapshot(ctx, t, rpc, a.Lifecycle.LifecyclePeer, next)
		if err != nil {
			if errors.Is(err, lc.ErrRefused) {
				d.block(a)
				return true, nil
			}
			return false, err
		}
		for _, applied := range snapshot.Applied {
			if confirms(applied, a) {
				d.settle(a)
				return true, nil
			}
			if applied.InboundID == a.Lifecycle.InboundID && unsigned(applied.Generation) > unsigned(a.Lifecycle.Generation) {
				// The peer is ahead of committed state: stop issuing and review.
				d.block(a)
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

// conclude records what an answer means for the request it belongs to. A late
// answer matches no row, so it cannot touch a newer generation or pairing.
func (d *RenewalDispatcher) conclude(a lc.LifecycleApply, set string, retryAtMS int64) {
	args := requestArgs(a)
	args["at"] = retryAtMS
	if err := database.GetDB().Exec("UPDATE desired_inbound SET "+set+sameRequest, args).Error; err != nil {
		logger.Warningf("lifecycle verdict on %s/%s not recorded: %v", a.Lifecycle.TargetID, a.Lifecycle.InboundID, err)
	}
}

func (d *RenewalDispatcher) settle(a lc.LifecycleApply) {
	d.conclude(a, "ack_generation=generation,ack_digest=digest,retry_count=0,retry_at_ms=@at", 0)
}

func (d *RenewalDispatcher) backoff(a lc.LifecycleApply, retries int64) {
	delay := int64(1000) << min(retries, 6)
	if delay > maxRetryMS {
		delay = maxRetryMS
	}
	// Jitter keeps a fleet of retries from synchronizing.
	delay = delay/2 + rand.Int63n(delay/2+1)
	d.conclude(a, "retry_count=retry_count+1,retry_at_ms=@at", d.now()+delay)
}

// reject parks one payload the peer found invalid until its desired state
// changes. The peer itself is healthy, so its other inbounds keep their leases.
func (d *RenewalDispatcher) reject(a lc.LifecycleApply) {
	logger.Warningf("lifecycle payload %s/%s generation %s was rejected as invalid", a.Lifecycle.TargetID, a.Lifecycle.InboundID, a.Lifecycle.Generation)
	d.conclude(a, "retry_at_ms=@at", rejectedRetryAtMS)
}

// block fences the whole target for review: no lease leaves until an operator
// repairs it.
func (d *RenewalDispatcher) block(a lc.LifecycleApply) {
	d.conclude(a, "retry_at_ms=@at", blockedRetryAtMS)
}

// recordClock bounds the peer's clock with its own answer: with master send
// m0 and receive m3 and peer receive n1 and reply n2, the offset lies in
// [n2-m3, n1-m0].
func (t *dispatchTarget) recordClock(p lc.LifecyclePeer, reply lc.LifecycleSnapshot, sentMS, receivedMS int64) {
	if reply.MeasurementID == "" || receivedMS < sentMS || unsigned(reply.ReplyMS) < unsigned(reply.ReceiveMS) {
		return
	}
	offsetMin := unsigned(reply.ReplyMS) - receivedMS
	offsetMax := unsigned(reply.ReceiveMS) - sentMS
	if offsetMin > offsetMax || offsetMin < -clockBudgetMS || offsetMax > clockBudgetMS {
		return
	}
	t.clock = &peerClock{Peer: p, MeasurementID: reply.MeasurementID, OffsetMinMS: offsetMin, OffsetMaxMS: offsetMax, MeasuredMS: receivedMS}
}

// leasableSQL selects settled inbounds of an enrolled, unblocked target under
// one pairing; it is re-evaluated under the writer before every issuance.
func leasableSQL(db *gorm.DB) string {
	return ` FROM desired_inbound WHERE target_id=@target AND ack_generation=generation AND ` + enrolledPairingSQL(db) + ` AND ` + samePairing + `
 AND NOT EXISTS(SELECT 1 FROM desired_inbound WHERE target_id=@target AND retry_at_ms=@blocked)`
}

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
	args := pairingArgs(t.peer)
	args["blocked"] = blockedRetryAtMS
	db := database.GetDB()
	if err = db.Raw("SELECT content"+leasableSQL(db)+" ORDER BY inbound_id", args).Scan(&rows).Error; err != nil {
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

// refreshLeases renews every due link of a settled inbound. The peer refuses a batch whole,
// so one is halved until the bad grant stands alone, after all others had their turn.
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
		if errors.Is(err, errPassFull) {
			return errors.Join(errs...)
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
		if errors.Is(err, errPassFull) {
			break
		}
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

var (
	errNoMeasurement = errors.New("lifecycle target has no usable clock measurement")
	errPassFull      = errors.New("no time left in this lifecycle pass")
)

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
	// Issuing moves a lease to the end of the queue, so never issue one in vain.
	if d.room(ctx) < t.leaseMS {
		return errPassFull
	}
	grants, err := d.issue(t.id, b, clock)
	if err != nil || len(grants) == 0 {
		return err
	}
	c := b.apply.Lifecycle
	sent := d.now()
	_, err = rpc.LifecycleLease(ctx, lc.LifecycleLease{LifecyclePeer: c.LifecyclePeer, InboundID: c.InboundID, Grants: grants})
	if err != nil {
		if errors.Is(err, lc.ErrRefused) {
			d.block(b.apply)
		}
		return fmt.Errorf("lifecycle lease to %s/%s: %w", t.id, c.InboundID, err)
	}
	t.leaseMS = d.now() - sent
	return database.GetDB().Transaction(func(tx *gorm.DB) error {
		for _, g := range grants {
			delete(t.refused, leaseLink{c.InboundID, g.ClientID})
			key, err := grantKey(c.LifecyclePeer, g)
			if err != nil {
				return err
			}
			// Sequences restart with every epoch, so only the key tells two leases apart.
			args := requestArgs(b.apply)
			args["client"], args["seq"], args["key"] = g.ClientID, unsigned(g.LeaseSeq), key
			if err := tx.Exec(`UPDATE master_lease SET acknowledged=true WHERE target_id=@target AND inbound_id=@inbound
			 AND client_id=@client AND lease_seq=@seq AND grant_key=@key AND `+samePairing, args).Error; err != nil {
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
		args := requestArgs(b.apply)
		args["blocked"] = blockedRetryAtMS
		var settled int64
		if err := tx.Raw("SELECT count(*)"+leasableSQL(tx)+" AND inbound_id=@inbound AND generation=@generation AND digest=@digest", args).Scan(&settled).Error; err != nil || settled == 0 {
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
	grant := lc.LifecycleGrant{
		ClientID: m.ClientID, Membership: m.Membership, MemberRevision: m.MemberRevision,
		EnableEpoch: a.Lifecycle.EnableEpoch, Window: m.Window,
	}
	key, err := grantKey(a.Lifecycle.LifecyclePeer, grant)
	return grant, key, err
}

// grantKey names the link state a grant covers, without its sequence or times.
func grantKey(p lc.LifecyclePeer, g lc.LifecycleGrant) (string, error) {
	raw, err := json.Marshal(struct {
		Peer lc.LifecyclePeer
		Key  lc.LifecycleGrant
	}{p, lc.LifecycleGrant{
		ClientID: g.ClientID, Membership: g.Membership, MemberRevision: g.MemberRevision,
		EnableEpoch: g.EnableEpoch, Window: g.Window,
	}})
	return string(raw), err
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
	 VALUES(?,?,?,?,?,?,?,?,?,false)
	 ON CONFLICT(target_id,inbound_id,client_id) DO UPDATE SET grant_key=excluded.grant_key,lease_seq=excluded.lease_seq,
	 issued_ms=excluded.issued_ms,until_ms=excluded.until_ms,measurement_id=excluded.measurement_id,payload=excluded.payload,acknowledged=false`,
		target, b.apply.Lifecycle.InboundID, m.ClientID, key, prior.LeaseSeq+1, nowMS, until, clock.MeasurementID, string(payload)).Error
	return grant, err == nil, err
}

func childEnd(m lc.LifecycleMember) string {
	if m.Child == nil {
		return ""
	}
	return m.Child.EndMS
}
