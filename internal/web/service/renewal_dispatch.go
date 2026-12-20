package service

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"math/rand"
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
	measurementMaxAge  = 10000
	clockBudgetMS      = 2000
	maxRetryMS         = 60000
	blockedRetryAtMS   = int64(math.MaxInt64)
)

// peerClock is the newest authenticated measurement of one target's clock.
type peerClock struct {
	MeasurementID string
	OffsetMinMS   int64
	OffsetMaxMS   int64
	MeasuredMS    int64
}

// RenewalDispatcher publishes desired inbound state, dispatches it to an
// enrolled target and refreshes authority leases. It never decides policy: it
// only delivers what a committed decision already contains.
type RenewalDispatcher struct {
	now func() int64

	mu    sync.Mutex
	clock map[string]peerClock
}

func NewRenewalDispatcher() *RenewalDispatcher {
	return &RenewalDispatcher{now: func() int64 { return time.Now().UnixMilli() }, clock: map[string]peerClock{}}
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

// Sync dispatches every due delivery and refreshes the leases of settled
// inbounds. A partial or lost reply never advances the acknowledged
// generation.
func (d *RenewalDispatcher) Sync(ctx context.Context, target string, rpc runtime.LifecycleRPC, nowMS int64) error {
	if err := d.dispatch(ctx, target, rpc, nowMS); err != nil {
		return err
	}
	if err := d.refreshClock(ctx, target, rpc, nowMS); err != nil {
		return err
	}
	return d.refreshLeases(ctx, target, rpc, nowMS)
}

// refreshClock keeps a recent authenticated measurement so lease issuance can
// continue between deliveries.
func (d *RenewalDispatcher) refreshClock(ctx context.Context, target string, rpc runtime.LifecycleRPC, nowMS int64) error {
	d.mu.Lock()
	clock, ok := d.clock[target]
	d.mu.Unlock()
	if ok && nowMS-clock.MeasuredMS >= -clockBudgetMS && nowMS-clock.MeasuredMS <= leaseRefreshMS {
		return nil
	}
	var row struct {
		Content []byte `gorm:"column:content"`
	}
	if err := database.GetDB().Raw("SELECT content FROM desired_inbound WHERE target_id=? ORDER BY inbound_id LIMIT 1", target).Scan(&row).Error; err != nil {
		return err
	}
	if len(row.Content) == 0 {
		return nil
	}
	var a lc.LifecycleApply
	if err := json.Unmarshal(row.Content, &a); err != nil {
		return err
	}
	sent := d.now()
	snapshot, err := rpc.LifecycleSnapshot(ctx, a.Lifecycle.LifecyclePeer, "")
	received := d.now()
	if err != nil {
		if permanent(err) {
			d.block(target, a.Lifecycle.InboundID)
		}
		return nil
	}
	d.recordClock(target, snapshot, sent, received)
	return nil
}

func (d *RenewalDispatcher) dispatch(ctx context.Context, target string, rpc runtime.LifecycleRPC, nowMS int64) error {
	var rows []struct {
		InboundID     string `gorm:"column:inbound_id"`
		Generation    int64  `gorm:"column:generation"`
		Content       []byte `gorm:"column:content"`
		Digest        string `gorm:"column:digest"`
		RetryAtMS     int64  `gorm:"column:retry_at_ms"`
		RetryCount    int64  `gorm:"column:retry_count"`
		AckGeneration int64  `gorm:"column:ack_generation"`
	}
	if err := database.GetDB().Raw(`SELECT inbound_id,generation,content,digest,retry_at_ms,retry_count,ack_generation FROM desired_inbound
	 WHERE target_id=? AND ack_generation<generation AND retry_at_ms<=? ORDER BY inbound_id`, target, nowMS).Scan(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		var a lc.LifecycleApply
		if err := json.Unmarshal(row.Content, &a); err != nil {
			return err
		}
		sent := d.now()
		reply, err := rpc.LifecycleApply(ctx, a)
		received := d.now()
		if err != nil {
			if permanent(err) {
				d.block(target, row.InboundID)
				continue
			}
			if errors.Is(err, lc.ErrConflict) {
				if settled, ferr := d.resolveConflict(ctx, target, rpc, row.InboundID, row.Generation, row.Digest, nowMS); ferr != nil || settled {
					if ferr != nil {
						return ferr
					}
					continue
				}
			}
			d.backoff(target, row.InboundID, row.RetryCount, nowMS)
			if !errors.Is(err, lc.ErrConflict) {
				logger.Warningf("lifecycle dispatch to %s/%s failed: %v", target, row.InboundID, err)
			}
			continue
		}
		d.recordClock(target, reply, sent, received)
		// Only a confirmed runtime state settles the acknowledged generation.
		for _, applied := range reply.Applied {
			if applied.InboundID == row.InboundID && applied.Generation == decimalInt(row.Generation) &&
				applied.Digest == row.Digest && applied.Runtime != "pending" {
				d.settle(target, row.InboundID, row.Generation, row.Digest, nowMS)
			}
		}
	}
	return nil
}

// resolveConflict applies the readback rules: a superseded generation is
// dropped, an already applied digest settles, and a peer that is unexpectedly
// ahead fences that target for review.
func (d *RenewalDispatcher) resolveConflict(ctx context.Context, target string, rpc runtime.LifecycleRPC, inbound string, generation int64, digest string, nowMS int64) (bool, error) {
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
		sent := d.now()
		snapshot, err := rpc.LifecycleSnapshot(ctx, a.Lifecycle.LifecyclePeer, next)
		received := d.now()
		if err != nil {
			if permanent(err) {
				d.block(target, inbound)
				return true, nil
			}
			return false, err
		}
		d.recordClock(target, snapshot, sent, received)
		for _, applied := range snapshot.Applied {
			if applied.InboundID != inbound {
				continue
			}
			if applied.Generation == decimalInt(generation) && applied.Digest == digest && applied.Runtime != "pending" {
				d.settle(target, inbound, generation, digest, nowMS)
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

func (d *RenewalDispatcher) settle(target, inbound string, generation int64, digest string, nowMS int64) {
	if err := database.GetDB().Exec(`UPDATE desired_inbound SET ack_generation=?,ack_digest=?,retry_count=0,retry_at_ms=0
	 WHERE target_id=? AND inbound_id=? AND generation=? AND digest=?`, generation, digest, target, inbound, generation, digest).Error; err != nil {
		logger.Warning("lifecycle ack settlement failed:", err)
	}
}

func (d *RenewalDispatcher) backoff(target, inbound string, retries, nowMS int64) {
	delay := int64(1000) << min(retries, 6)
	if delay > maxRetryMS {
		delay = maxRetryMS
	}
	// Jitter keeps a fleet of retries from synchronizing.
	delay = delay/2 + rand.Int63n(delay/2+1)
	if err := database.GetDB().Exec("UPDATE desired_inbound SET retry_count=retry_count+1,retry_at_ms=? WHERE target_id=? AND inbound_id=?",
		nowMS+delay, target, inbound).Error; err != nil {
		logger.Warning("lifecycle retry scheduling failed:", err)
	}
}

// block keeps a target inbound out of hot retries until an operator repairs
// it.
func (d *RenewalDispatcher) block(target, inbound string) {
	if err := database.GetDB().Exec("UPDATE desired_inbound SET retry_at_ms=? WHERE target_id=? AND inbound_id=?", blockedRetryAtMS, target, inbound).Error; err != nil {
		logger.Warning("lifecycle block failed:", err)
	}
}

// recordClock bounds the peer's clock with its own answer: with master send
// m0 and receive m3 and peer receive n1 and reply n2, the offset lies in
// [n2-m3, n1-m0].
func (d *RenewalDispatcher) recordClock(target string, reply lc.LifecycleSnapshot, sentMS, receivedMS int64) {
	if reply.MeasurementID == "" || receivedMS < sentMS || unsigned(reply.ReplyMS) < unsigned(reply.ReceiveMS) {
		return
	}
	offsetMin := unsigned(reply.ReplyMS) - receivedMS
	offsetMax := unsigned(reply.ReceiveMS) - sentMS
	if offsetMin > offsetMax || offsetMin < -clockBudgetMS || offsetMax > clockBudgetMS {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.clock[target] = peerClock{MeasurementID: reply.MeasurementID, OffsetMinMS: offsetMin, OffsetMaxMS: offsetMax, MeasuredMS: receivedMS}
}

// refreshLeases issues a new grant for every eligible link of a settled
// inbound. Issuance is persisted before dispatch and never re-dated.
func (d *RenewalDispatcher) refreshLeases(ctx context.Context, target string, rpc runtime.LifecycleRPC, nowMS int64) error {
	d.mu.Lock()
	clock, ok := d.clock[target]
	d.mu.Unlock()
	if !ok || nowMS-clock.MeasuredMS > measurementMaxAge {
		return nil
	}
	var rows []struct {
		InboundID string `gorm:"column:inbound_id"`
		Content   []byte `gorm:"column:content"`
	}
	if err := database.GetDB().Raw(`SELECT inbound_id,content FROM desired_inbound WHERE target_id=? AND ack_generation=generation
 AND EXISTS(SELECT 1 FROM master_peer WHERE target_id=? AND enrolled=1
 AND authority_id=json_extract(desired_inbound.content,'$.lifecycle.authorityId')
 AND epoch=CAST(json_extract(desired_inbound.content,'$.lifecycle.epoch') AS INTEGER))
 AND NOT EXISTS(SELECT 1 FROM desired_inbound WHERE target_id=? AND retry_at_ms=?) ORDER BY inbound_id`, target, target, target, blockedRetryAtMS).Scan(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		var a lc.LifecycleApply
		if err := json.Unmarshal(row.Content, &a); err != nil {
			return err
		}
		if !a.Lifecycle.Enabled || a.Lifecycle.Operation != "replace" {
			continue
		}
		var leases []lc.LifecycleLease
		for _, m := range a.Lifecycle.Members {
			if !m.Allow {
				continue
			}
			grant, issued, err := d.nextGrant(target, a, m, clock, nowMS)
			if err != nil {
				return err
			}
			if !issued {
				continue
			}
			leases = append(leases, lc.LifecycleLease{LifecyclePeer: a.Lifecycle.LifecyclePeer, InboundID: a.Lifecycle.InboundID, Grants: []lc.LifecycleGrant{grant}})
		}
		for _, lease := range leases {
			if _, err := rpc.LifecycleLease(ctx, lease); err != nil {
				if permanent(err) {
					d.block(target, lease.InboundID)
					return nil
				}
				// Issuance stays persisted; a lost reply is retried with the
				// same bytes, never with a new date.
				logger.Warningf("lifecycle lease to %s/%s failed: %v", target, lease.InboundID, err)
				continue
			}
			if err := database.GetDB().Exec("UPDATE master_lease SET acknowledged=1 WHERE target_id=? AND inbound_id=? AND client_id=? AND lease_seq=?",
				target, lease.InboundID, lease.Grants[0].ClientID, unsigned(lease.Grants[0].LeaseSeq)).Error; err != nil {
				logger.Warning("lifecycle lease ack failed:", err)
				return err
			}
		}
	}
	return nil
}

func (d *RenewalDispatcher) nextGrant(target string, a lc.LifecycleApply, m lc.LifecycleMember, clock peerClock, nowMS int64) (lc.LifecycleGrant, bool, error) {
	key := lc.LifecycleGrant{
		ClientID: m.ClientID, Membership: m.Membership, MemberRevision: m.MemberRevision,
		EnableEpoch: a.Lifecycle.EnableEpoch, Window: m.Window,
	}
	keyRaw, err := json.Marshal(struct {
		Peer lc.LifecyclePeer
		Key  lc.LifecycleGrant
	}{a.Lifecycle.LifecyclePeer, key})
	if err != nil {
		return lc.LifecycleGrant{}, false, err
	}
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
	if until-nowMS <= leaseUncertaintyMS {
		return lc.LifecycleGrant{}, false, nil
	}
	var prior struct {
		GrantKey     string
		Payload      string
		IssuedMS     int64 `gorm:"column:issued_ms"`
		LeaseSeq     int64 `gorm:"column:lease_seq"`
		UntilMS      int64 `gorm:"column:until_ms"`
		Acknowledged int64 `gorm:"column:acknowledged"`
	}
	if err = database.GetDB().Raw("SELECT grant_key,payload,issued_ms,lease_seq,until_ms,acknowledged FROM master_lease WHERE target_id=? AND inbound_id=? AND client_id=?",
		target, a.Lifecycle.InboundID, m.ClientID).Scan(&prior).Error; err != nil {
		return lc.LifecycleGrant{}, false, err
	}
	seq := prior.LeaseSeq
	// Refresh every five seconds, never more often.
	if prior.GrantKey == string(keyRaw) && prior.UntilMS-leaseUncertaintyMS > nowMS {
		if prior.Acknowledged == 0 {
			var saved lc.LifecycleGrant
			if err = json.Unmarshal([]byte(prior.Payload), &saved); err != nil {
				return saved, false, err
			}
			return saved, true, nil
		}
		if nowMS-prior.IssuedMS < leaseRefreshMS {
			return lc.LifecycleGrant{}, false, nil
		}
	}
	grant := lc.LifecycleGrant{
		ClientID: m.ClientID, Membership: m.Membership, MemberRevision: m.MemberRevision,
		EnableEpoch: a.Lifecycle.EnableEpoch, Window: m.Window, LeaseSeq: decimalInt(seq + 1), MeasurementID: clock.MeasurementID,
		OffsetMinMS: decimalInt(clock.OffsetMinMS), OffsetMaxMS: decimalInt(clock.OffsetMaxMS),
		IssuedMS: decimalInt(nowMS), UntilMS: decimalInt(until),
	}
	payload, err := json.Marshal(grant)
	if err != nil {
		return grant, false, err
	}
	result := database.GetDB().Exec(`INSERT INTO master_lease(target_id,inbound_id,client_id,grant_key,lease_seq,issued_ms,until_ms,measurement_id,payload,acknowledged)
	 VALUES(?,?,?,?,?,?,?,?,?,0)
	 ON CONFLICT(target_id,inbound_id,client_id) DO UPDATE SET grant_key=excluded.grant_key,lease_seq=excluded.lease_seq,
	 issued_ms=excluded.issued_ms,until_ms=excluded.until_ms,measurement_id=excluded.measurement_id,payload=excluded.payload,acknowledged=0 WHERE master_lease.lease_seq=excluded.lease_seq-1`,
		target, a.Lifecycle.InboundID, m.ClientID, string(keyRaw), seq+1, nowMS, until, clock.MeasurementID, string(payload))
	if result.Error == nil && result.RowsAffected != 1 {
		return grant, false, lc.ErrConflict
	}
	if err = result.Error; err != nil {
		return lc.LifecycleGrant{}, false, err
	}
	return grant, true, nil
}

func childEnd(m lc.LifecycleMember) string {
	if m.Child == nil {
		return ""
	}
	return m.Child.EndMS
}
