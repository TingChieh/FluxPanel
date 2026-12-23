package replica

import (
	"encoding/json"
	"errors"

	"gorm.io/gorm"

	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

func cutoff(g lc.LifecycleGrant) int64 { return unsigned(g.UntilMS) - UncertaintyMS }

// A grant is usable only while the node's own clock, shifted by the verified
// offset interval, still precedes the cutoff. The node never extends from its
// receive time.
func leaseExpired(g lc.LifecycleGrant, nowMS int64) bool {
	return nowMS-unsigned(g.OffsetMinMS) >= cutoff(g)
}

// installLeases processes inline grants against the incoming grant key. An
// expired, replayed or foreign grant is ignored without blocking the config.
func (s *Store) installLeases(tx *gorm.DB, f *Fence, a lc.LifecycleApply, nowMS int64) error {
	if len(a.Lifecycle.InitialLeases) == 0 || f.Mode != "active" {
		return nil
	}
	m, ok := s.clock.currentMeasurement(a.Lifecycle.LifecyclePeer)
	if !ok || nowMS < m.ReplyMS || nowMS-m.ReplyMS > MeasurementTTL {
		return nil
	}
	for _, g := range a.Lifecycle.InitialLeases {
		if g.MeasurementID != m.ID || leaseExpired(g, nowMS) {
			continue
		}
		if err := s.grant(tx, a.Lifecycle.LifecyclePeer, a.Lifecycle.InboundID, g, nowMS); err != nil && !errors.Is(err, lc.ErrConflict) && !errors.Is(err, ErrLocalDeny) {
			return err
		}
	}
	return nil
}

// Lease refreshes installed keys only. A repeated sequence with identical
// bytes returns the stored result without extending time.
func (s *Store) Lease(l lc.LifecycleLease, nowMS int64) (lc.LifecycleLease, error) {
	if nowMS <= 0 {
		return lc.LifecycleLease{}, lc.ErrInvalid
	}
	err := s.db.Transaction(func(tx *gorm.DB) error {
		f, err := s.bound(tx, l.LifecyclePeer)
		if err != nil {
			return err
		}
		if f.Mode != "active" {
			return ErrMode
		}
		for _, g := range l.Grants {
			if leaseExpired(g, nowMS) {
				return lc.ErrConflict
			}
			if err = s.grant(tx, l.LifecyclePeer, l.InboundID, g, nowMS); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return lc.LifecycleLease{}, err
	}
	return l, nil
}

func (s *Store) grant(tx *gorm.DB, p lc.LifecyclePeer, inboundID string, g lc.LifecycleGrant, nowMS int64) error {
	var row linkRow
	ok, err := found(tx.Table("replica_link").Where("authority_id=? AND target_id=? AND inbound_id=? AND client_id=?",
		p.AuthorityID, p.TargetID, inboundID, g.ClientID), &row)
	if err != nil {
		return err
	}
	if !ok || row.Removed {
		return lc.ErrConflict
	}
	var key GrantKey
	if err := json.Unmarshal([]byte(row.GrantKey), &key); err != nil {
		return err
	}
	if key.Epoch != p.Epoch || key.BootID != p.BootID || key.Membership != g.Membership || key.MemberRevision != g.MemberRevision ||
		key.EnableEpoch != g.EnableEpoch || key.Window != g.Window {
		return lc.ErrConflict
	}
	var inbound inboundRow
	if ok, err = found(tx.Table("replica_inbound").Where("authority_id=? AND target_id=? AND inbound_id=?", p.AuthorityID, p.TargetID, inboundID), &inbound); err != nil {
		return err
	} else if !ok {
		return lc.ErrConflict
	}
	var member memberRow
	if ok, err = found(tx.Table("replica_member").Where("authority_id=? AND target_id=? AND client_id=?", p.AuthorityID, p.TargetID, g.ClientID), &member); err != nil {
		return err
	} else if !ok {
		return lc.ErrConflict
	}
	// A link still on an older revision waits for its own inbound payload.
	if unsigned(key.MemberRevision) != member.MemberRevision {
		return lc.ErrConflict
	}
	var m lc.LifecycleMember
	if err := json.Unmarshal([]byte(member.Policy), &m); err != nil {
		return err
	}
	// Transport-only denial lifts on a fresh matching lease; a policy stop,
	// a local emergency stop and a closed gate never do.
	if member.LocalDeny && member.DenyReason != denyLease {
		return ErrLocalDeny
	}
	// A transport-only denial is exactly what a fresh lease may lift.
	transport := member
	if transport.LocalDeny && transport.DenyReason == denyLease {
		transport.LocalDeny = false
	}
	if !eligible(inbound, row, m, transport, nowMS) {
		return lc.ErrConflict
	}
	if unsigned(g.LeaseSeq) < row.LeaseSeq {
		return lc.ErrConflict
	}
	var status LinkStatus
	if err := json.Unmarshal([]byte(row.Status), &status); err != nil {
		return err
	}
	if unsigned(g.LeaseSeq) == row.LeaseSeq {
		// An identical replay settles without extending the cutoff.
		if status.Grant == nil || *status.Grant != g || row.CutoffMS != cutoff(g) || row.IssuedMS != unsigned(g.IssuedMS) {
			return lc.ErrConflict
		}
		return nil
	}
	status.OffsetMinMS, status.OffsetMaxMS = unsigned(g.OffsetMinMS), unsigned(g.OffsetMaxMS)
	measurement, measured := s.clock.currentMeasurement(p)
	if !measured || g.MeasurementID != measurement.ID || nowMS < measurement.ReplyMS || nowMS-measurement.ReplyMS > MeasurementTTL {
		return lc.ErrConflict
	}
	effective := s.clock.enforcementTime(nowMS)
	if effective-nowMS > UncertaintyMS || leaseExpired(g, effective) {
		return lc.ErrConflict
	}
	status.Grant = &g
	status.Allow, status.Reason = true, "granted"
	if row.CutoffMS == 0 || member.LocalDeny || !status.Serving {
		if err := markPending(tx, p.AuthorityID, p.TargetID, g.ClientID); err != nil {
			return err
		}
	}
	raw, err := marshal(status)
	if err != nil {
		return err
	}
	if err = tx.Exec(`UPDATE replica_link SET lease_seq=?,issued_ms=?,cutoff_ms=?,status=?
	 WHERE authority_id=? AND target_id=? AND inbound_id=? AND client_id=?`, unsigned(g.LeaseSeq), unsigned(g.IssuedMS), cutoff(g), raw,
		p.AuthorityID, p.TargetID, inboundID, g.ClientID).Error; err != nil {
		return err
	}
	if member.LocalDeny {
		return tx.Exec("UPDATE replica_member SET local_deny=false,deny_reason='' WHERE authority_id=? AND target_id=? AND client_id=?",
			p.AuthorityID, p.TargetID, g.ClientID).Error
	}
	return nil
}
