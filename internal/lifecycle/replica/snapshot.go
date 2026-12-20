package replica

import (
	"encoding/json"

	"gorm.io/gorm"

	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

// Work is one inbound whose durable desired state is not yet confirmed in the
// runtime. Crash recovery reads it straight from storage.
type Work struct {
	AuthorityID, TargetID, InboundID string
	Generation                       int64
	Deleted                          bool
	Apply                            lc.LifecycleApply
}

// Snapshot answers an authenticated pull with applied generations, local
// enforcement status and durably committed final receipts. It carries no bytes
// until this panel collects its own source streams.
func (s *Store) Snapshot(p lc.LifecyclePeer, receiveMS, replyMS int64, next string) (lc.LifecycleSnapshot, error) {
	if receiveMS <= 0 || replyMS < receiveMS {
		return lc.LifecycleSnapshot{}, lc.ErrInvalid
	}
	m := s.clock.measure(receiveMS, replyMS)
	out := lc.LifecycleSnapshot{
		LifecyclePeer: p, MeasurementID: m.ID, ReceiveMS: decimal(receiveMS), ReplyMS: decimal(replyMS),
		Applied: []lc.LifecycleApplied{}, FinalAcks: []lc.LifecycleFinalAck{}, Usage: []lc.LifecycleUsage{},
	}
	err := s.db.Transaction(func(tx *gorm.DB) error {
		if _, err := s.bound(tx, p); err != nil {
			return err
		}
		var rows []inboundRow
		query := tx.Table("replica_inbound").Where("authority_id=? AND target_id=?", p.AuthorityID, p.TargetID)
		if next != "" {
			query = query.Where("inbound_id>?", next)
		}
		if err := query.Order("inbound_id").Find(&rows).Error; err != nil {
			return err
		}
		budget := lc.MaxEntries
		for _, row := range rows {
			if budget == 0 {
				out.Next = row.InboundID
				break
			}
			budget--
			out.Applied = append(out.Applied, lc.LifecycleApplied{InboundID: row.InboundID, Generation: decimal(row.Generation), Digest: row.Digest, Runtime: row.RuntimeStatus})
			var links []linkRow
			if err := tx.Table("replica_link").Where("authority_id=? AND target_id=? AND inbound_id=?", p.AuthorityID, p.TargetID, row.InboundID).Order("client_id").Find(&links).Error; err != nil {
				return err
			}
			for _, l := range links {
				if budget == 0 {
					out.Next = row.InboundID
					break
				}
				var status LinkStatus
				if err := json.Unmarshal([]byte(l.Status), &status); err != nil {
					return err
				}
				var member memberRow
				if err := tx.Table("replica_member").Where("authority_id=? AND target_id=? AND client_id=?", p.AuthorityID, p.TargetID, l.ClientID).Take(&member).Error; err != nil {
					return err
				}
				budget--
				out.Statuses = append(out.Statuses, lc.LifecycleStatus{
					InboundID: row.InboundID, ClientID: l.ClientID, MemberRevision: decimal(member.MemberRevision),
					Reason: status.Reason, CredentialRemoved: status.CredentialRemoved, DrainDueMS: decimal(status.DrainDueMS), DrainState: drainState(status),
				})
			}
		}
		var receipts []struct {
			ClientID string `gorm:"column:client_id"`
			SourceID string `gorm:"column:source_id"`
			StreamID string `gorm:"column:stream_id"`
			Window   int64  `gorm:"column:window"`
			Seq      int64  `gorm:"column:seq"`
		}
		if err := tx.Table("replica_receipt").Where("authority_id=? AND target_id=? AND final=1 AND source_id=?", p.AuthorityID, p.TargetID, p.TargetID).
			Order("client_id,source_id,stream_id,window").Find(&receipts).Error; err != nil {
			return err
		}
		for _, r := range receipts {
			if budget == 0 {
				break
			}
			budget--
			out.FinalAcks = append(out.FinalAcks, lc.LifecycleFinalAck{ClientID: r.ClientID, SourceID: r.SourceID, StreamID: r.StreamID, Window: decimal(r.Window), CommittedFinalSeq: decimal(r.Seq)})
		}
		return nil
	})
	if err != nil {
		return lc.LifecycleSnapshot{}, err
	}
	return out, nil
}

// Receipts records the highest sequence the authority committed per usage key.
// An older receipt never lowers a stored watermark.
func (s *Store) Receipts(r lc.LifecycleReceipts) (lc.LifecycleReceipts, error) {
	err := s.db.Transaction(func(tx *gorm.DB) error {
		if _, err := s.bound(tx, r.LifecyclePeer); err != nil {
			return err
		}
		for _, a := range r.Receipts {
			var seq int64
			if err := tx.Raw(`SELECT seq FROM replica_receipt WHERE authority_id=? AND target_id=? AND client_id=? AND source_id=? AND stream_id=? AND window=?`,
				r.AuthorityID, r.TargetID, a.ClientID, a.SourceID, a.StreamID, unsigned(a.Window)).Scan(&seq).Error; err != nil {
				return err
			}
			if unsigned(a.Seq) < seq {
				return lc.ErrConflict
			}
			if err := tx.Exec(`INSERT INTO replica_receipt(authority_id,target_id,client_id,source_id,stream_id,window,seq,final)
			 VALUES(?,?,?,?,?,?,?,0)
			 ON CONFLICT(authority_id,target_id,client_id,source_id,stream_id,window) DO UPDATE SET seq=excluded.seq`,
				r.AuthorityID, r.TargetID, a.ClientID, a.SourceID, a.StreamID, unsigned(a.Window), unsigned(a.Seq)).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return lc.LifecycleReceipts{}, err
	}
	return r, nil
}

// Expire fails closed: a lease that reached its cutoff, or a deadline that
// passed, latches a local denial and withdraws the link. It reports every
// affected link so the caller can enforce D7.
func (s *Store) Expire(nowMS int64) ([]lc.LifecycleStatus, error) {
	if nowMS <= 0 {
		return nil, lc.ErrInvalid
	}
	var out []lc.LifecycleStatus
	err := s.db.Transaction(func(tx *gorm.DB) error {
		var links []linkRow
		if err := tx.Table("replica_link").Where("removed=0").Order("authority_id,target_id,inbound_id,client_id").Find(&links).Error; err != nil {
			return err
		}
		for _, l := range links {
			var status LinkStatus
			if err := json.Unmarshal([]byte(l.Status), &status); err != nil {
				return err
			}
			var member memberRow
			if err := tx.Table("replica_member").Where("authority_id=? AND target_id=? AND client_id=?", l.AuthorityID, l.TargetID, l.ClientID).Take(&member).Error; err != nil {
				return err
			}
			var m lc.LifecycleMember
			if err := json.Unmarshal([]byte(member.Policy), &m); err != nil {
				return err
			}
			var inbound inboundRow
			if err := tx.Table("replica_inbound").Where("authority_id=? AND target_id=? AND inbound_id=?", l.AuthorityID, l.TargetID, l.InboundID).Take(&inbound).Error; err != nil {
				return err
			}
			reason := ""
			if l.CutoffMS > 0 && nowMS-status.OffsetMinMS >= l.CutoffMS {
				reason = "lease_expired"
			} else if !deadlineLive(m, nowMS) {
				reason = "deadline_expired"
			}
			if reason == "" || member.LocalDeny {
				continue
			}
			if err := tx.Exec("UPDATE replica_member SET local_deny=1,deny_reason=? WHERE authority_id=? AND target_id=? AND client_id=?",
				reason, l.AuthorityID, l.TargetID, l.ClientID).Error; err != nil {
				return err
			}
			status.Allow, status.Reason, status.Withdrawn, status.DrainState = false, reason, true, "pending"
			raw, err := marshal(status)
			if err != nil {
				return err
			}
			if err := tx.Exec(`UPDATE replica_link SET cutoff_ms=0,status=? WHERE authority_id=? AND target_id=? AND inbound_id=? AND client_id=?`,
				raw, l.AuthorityID, l.TargetID, l.InboundID, l.ClientID).Error; err != nil {
				return err
			}
			if err := tx.Exec("UPDATE replica_inbound SET runtime_status='pending' WHERE authority_id=? AND target_id=? AND inbound_id=?",
				l.AuthorityID, l.TargetID, l.InboundID).Error; err != nil {
				return err
			}
			out = append(out, lc.LifecycleStatus{
				InboundID: l.InboundID, ClientID: l.ClientID, MemberRevision: decimal(member.MemberRevision),
				Reason: reason, CredentialRemoved: status.CredentialRemoved, DrainDueMS: decimal(status.DrainDueMS), DrainState: "pending",
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Pending lists every inbound whose runtime confirmation is outstanding.
func (s *Store) Pending() ([]Work, error) {
	var rows []inboundRow
	if err := s.db.Table("replica_inbound").Where("applied_generation<generation AND content IS NOT NULL").
		Order("authority_id,target_id,inbound_id").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]Work, 0, len(rows))
	for _, row := range rows {
		var a lc.LifecycleApply
		if err := json.Unmarshal(row.Content, &a); err != nil {
			return nil, err
		}
		out = append(out, Work{AuthorityID: row.AuthorityID, TargetID: row.TargetID, InboundID: row.InboundID, Generation: row.Generation, Deleted: row.Deleted, Apply: a})
	}
	return out, nil
}

// Confirm records what the runtime actually did for one generation. A stale
// confirmation never lowers the applied watermark.
func (s *Store) Confirm(authority, target, inbound string, generation int64, runtime string, statuses []lc.LifecycleStatus) error {
	return s.db.Transaction(func(tx *gorm.DB) error {
		var row inboundRow
		if err := tx.Table("replica_inbound").Where("authority_id=? AND target_id=? AND inbound_id=?", authority, target, inbound).Take(&row).Error; err != nil {
			return err
		}
		if generation != row.Generation || row.AppliedGeneration > generation {
			return lc.ErrConflict
		}
		for _, st := range statuses {
			var l linkRow
			if err := tx.Table("replica_link").Where("authority_id=? AND target_id=? AND inbound_id=? AND client_id=?", authority, target, inbound, st.ClientID).Take(&l).Error; err != nil {
				return err
			}
			var status LinkStatus
			if err := json.Unmarshal([]byte(l.Status), &status); err != nil {
				return err
			}
			status.CredentialRemoved, status.DrainDueMS, status.DrainState = st.CredentialRemoved, unsigned(st.DrainDueMS), st.DrainState
			if st.CredentialRemoved && st.DrainState == "complete" {
				status.Withdrawn, status.Serving = false, false
			}
			raw, err := marshal(status)
			if err != nil {
				return err
			}
			if err := tx.Exec("UPDATE replica_link SET status=? WHERE authority_id=? AND target_id=? AND inbound_id=? AND client_id=?",
				raw, authority, target, inbound, st.ClientID).Error; err != nil {
				return err
			}
		}
		return tx.Exec("UPDATE replica_inbound SET applied_generation=?,runtime_status=? WHERE authority_id=? AND target_id=? AND inbound_id=? AND generation=?",
			generation, runtime, authority, target, inbound, generation).Error
	})
}

// SetLocalDeny is the node's own emergency stop. It never releases a policy
// stop and requires an explicit local clearance.
func (s *Store) SetLocalDeny(authority, target, client string, on bool, reason string) error {
	if on && reason == "" {
		return lc.ErrInvalid
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		result := tx.Exec("UPDATE replica_member SET local_deny=?,deny_reason=? WHERE authority_id=? AND target_id=? AND client_id=?",
			on, reason, authority, target, client)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return lc.ErrConflict
		}
		return tx.Exec(`UPDATE replica_link SET cutoff_ms=0 WHERE authority_id=? AND target_id=? AND client_id=?`, authority, target, client).Error
	})
}

func deadlineLive(m lc.LifecycleMember, nowMS int64) bool {
	end, delay := m.EndMS, m.DelayedMS
	if m.Child != nil {
		end, delay = m.Child.EndMS, m.Child.DelayedMS
	}
	return end == "0" || nowMS < unsigned(end)-unsigned(delay)
}
