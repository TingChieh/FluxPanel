package replica

import (
	"encoding/json"

	"gorm.io/gorm"

	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

// LinkPlan is one link's authority verdict combined with this panel's own
// enforcement state. It never decides policy; it only says what the runtime
// must look like for the committed decision.
type LinkPlan struct {
	ClientID string
	Email    string
	// Eligible links still need a live grant before serving.
	Eligible       bool
	CredentialHash string
	DrainDueMS     int64
	Granted        bool
	Reason         string
	// Withdraw marks a credential this panel previously served and must now
	// remove. Only such a link can schedule a D7 restart.
	Withdraw       bool
	MemberRevision string
}

// InboundPlan is everything enforcement needs for one adopted inbound.
type InboundPlan struct {
	AuthorityID, TargetID, InboundID string
	Generation                       int64
	Deleted, Enabled                 bool
	Apply                            lc.LifecycleApply
	Links                            []LinkPlan
	LocalInboundID                   *int64
	observed                         map[string]linkRow
}

// Plan reads the committed decision and this panel's fences for one inbound.
func (s *Store) Plan(authority, target, inbound string, nowMS int64) (InboundPlan, error) {
	nowMS = s.clock.enforcementTime(nowMS)
	var out InboundPlan
	err := s.db.Transaction(func(tx *gorm.DB) error {
		var row inboundRow
		if ok, err := found(tx.Table("replica_inbound").Where("authority_id=? AND target_id=? AND inbound_id=?", authority, target, inbound), &row); err != nil {
			return err
		} else if !ok {
			return lc.ErrConflict
		}
		if err := json.Unmarshal(row.Content, &out.Apply); err != nil {
			return err
		}
		out.AuthorityID, out.TargetID, out.InboundID = authority, target, inbound
		out.Generation, out.Deleted, out.Enabled, out.LocalInboundID = row.Generation, row.Deleted, row.Enabled, row.LocalInboundID
		var links []linkRow
		if err := tx.Table("replica_link").Where("authority_id=? AND target_id=? AND inbound_id=?", authority, target, inbound).Order("client_id").Find(&links).Error; err != nil {
			return err
		}
		out.observed = make(map[string]linkRow, len(links))
		for _, l := range links {
			out.observed[l.ClientID] = l
			var status LinkStatus
			if err := json.Unmarshal([]byte(l.Status), &status); err != nil {
				return err
			}
			var member memberRow
			if err := tx.Table("replica_member").Where("authority_id=? AND target_id=? AND client_id=?", authority, target, l.ClientID).Take(&member).Error; err != nil {
				return err
			}
			var m lc.LifecycleMember
			if err := json.Unmarshal([]byte(member.Policy), &m); err != nil {
				return err
			}
			allowed := eligible(row, l, m, member, nowMS)
			granted := allowed && l.CutoffMS > 0 && nowMS-status.OffsetMinMS < l.CutoffMS
			if member.LocalDeny {
				status.Reason = member.DenyReason
			}
			plan := LinkPlan{Eligible: allowed, CredentialHash: status.CredentialHash, DrainDueMS: status.DrainDueMS, ClientID: l.ClientID, Email: status.Email, Granted: granted, Reason: status.Reason, MemberRevision: m.MemberRevision}
			if !granted && status.Serving {
				plan.Withdraw = true
			}
			out.Links = append(out.Links, plan)
		}
		return nil
	})
	if err != nil {
		return InboundPlan{}, err
	}
	return out, nil
}

// BindLocalInbound records which local inbound row carries an adopted
// incarnation. Enforcement refuses to run without it.
func (s *Store) BindLocalInbound(authority, target, inbound string, localID int64) error {
	if localID <= 0 {
		return lc.ErrInvalid
	}
	result := s.db.Exec("UPDATE replica_inbound SET local_inbound_id=? WHERE authority_id=? AND target_id=? AND inbound_id=?",
		localID, authority, target, inbound)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return lc.ErrConflict
	}
	return nil
}

// Applied reports the durable runtime status of one adopted inbound.
func (s *Store) Applied(authority, target, inbound string) (lc.LifecycleApplied, error) {
	var row inboundRow
	if ok, err := found(s.db.Table("replica_inbound").Where("authority_id=? AND target_id=? AND inbound_id=?", authority, target, inbound), &row); err != nil {
		return lc.LifecycleApplied{}, err
	} else if !ok {
		return lc.LifecycleApplied{}, lc.ErrConflict
	}
	return lc.LifecycleApplied{InboundID: row.InboundID, Generation: decimal(row.Generation), Digest: row.Digest, Runtime: row.RuntimeStatus}, nil
}

// Statuses returns the durable per-link enforcement status of one inbound.
func (s *Store) Statuses(authority, target, inbound string) ([]lc.LifecycleStatus, error) {
	var links []linkRow
	if err := s.db.Table("replica_link").Where("authority_id=? AND target_id=? AND inbound_id=?", authority, target, inbound).Order("client_id").Find(&links).Error; err != nil {
		return nil, err
	}
	out := make([]lc.LifecycleStatus, 0, len(links))
	for _, l := range links {
		var status LinkStatus
		if err := json.Unmarshal([]byte(l.Status), &status); err != nil {
			return nil, err
		}
		var member memberRow
		if err := s.db.Table("replica_member").Where("authority_id=? AND target_id=? AND client_id=?", authority, target, l.ClientID).Take(&member).Error; err != nil {
			return nil, err
		}
		out = append(out, lc.LifecycleStatus{
			InboundID: inbound, ClientID: l.ClientID, MemberRevision: decimal(member.MemberRevision),
			Reason: reasonOrGranted(status.Reason), CredentialRemoved: status.CredentialRemoved, DrainDueMS: decimal(status.DrainDueMS), DrainState: drainState(status),
		})
	}
	return out, nil
}

// RequireEnrolled refuses any lifecycle work for a peer this panel has not
// adopted, including staging a chunked transfer.
func (s *Store) RequireEnrolled(p lc.LifecyclePeer) error {
	return s.db.Transaction(func(tx *gorm.DB) error {
		_, err := s.bound(tx, p)
		return err
	})
}
