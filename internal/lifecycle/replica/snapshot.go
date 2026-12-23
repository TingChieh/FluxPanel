package replica

import (
	"encoding/json"
	"strconv"
	"strings"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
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
	phase := 0
	var cursor int64
	if next != "" {
		part, id, ok := strings.Cut(next, ".")
		n, err := strconv.ParseInt(id, 10, 64)
		if !ok || err != nil || n < 0 || len(part) != 1 || part[0] < '0' || part[0] > '2' {
			return lc.LifecycleSnapshot{}, lc.ErrInvalid
		}
		phase, cursor = int(part[0]-'0'), n
	}
	out := lc.LifecycleSnapshot{
		LifecyclePeer: p, ReceiveMS: decimal(receiveMS), ReplyMS: decimal(replyMS),
		Applied: []lc.LifecycleApplied{}, FinalAcks: []lc.LifecycleFinalAck{}, Usage: []lc.LifecycleUsage{},
	}
	err := database.ReadSnapshot(s.db, func(tx *gorm.DB) error {
		if _, err := s.boundRead(tx, p); err != nil {
			return err
		}
		out.MeasurementID = s.clock.measure(p, receiveMS, replyMS).ID
		base, err := json.Marshal(out)
		if err != nil {
			return err
		}
		remaining := lc.MaxPage - len(base) - 128
		budget := lc.MaxEntries
		// Keyset pagination uses the last emitted row within each independent stream.
		type phaseQuery struct {
			selectSQL string
			posCol    string
		}
		var queries []phaseQuery
		if tx.Name() == "postgres" {
			queries = []phaseQuery{
				{"SELECT pos,inbound_id,generation,digest,runtime_status FROM replica_inbound", "pos"},
				{"SELECT l.pos,l.inbound_id,l.client_id,l.status,m.member_revision FROM replica_link l JOIN replica_member m USING(authority_id,target_id,client_id)", "l.pos"},
				{`SELECT pos,client_id,source_id,stream_id,"window",seq FROM replica_receipt`, "pos"},
			}
		} else {
			queries = []phaseQuery{
				{"SELECT rowid AS pos,inbound_id,generation,digest,runtime_status FROM replica_inbound", "rowid"},
				{"SELECT l.rowid AS pos,l.inbound_id,l.client_id,l.status,m.member_revision FROM replica_link l JOIN replica_member m USING(authority_id,target_id,client_id)", "l.rowid"},
				{`SELECT rowid AS pos,client_id,source_id,stream_id,"window",seq FROM replica_receipt`, "rowid"},
			}
		}
		for ; phase < len(queries); phase++ {
			var rows []struct {
				Pos, Generation, MemberRevision, Window, Seq                           int64
				InboundID, ClientID, SourceID, StreamID, Digest, RuntimeStatus, Status string
			}
			query := queries[phase].selectSQL + " WHERE authority_id=? AND target_id=? AND " + queries[phase].posCol + ">?"
			if phase == 2 {
				query += " AND final=true AND source_id=target_id"
			}
			if err := tx.Raw(query+" ORDER BY "+queries[phase].posCol+" LIMIT ?", p.AuthorityID, p.TargetID, cursor, budget+1).Scan(&rows).Error; err != nil {
				return err
			}
			for _, r := range rows {
				var entry any
				switch phase {
				case 0:
					entry = lc.LifecycleApplied{InboundID: r.InboundID, Generation: decimal(r.Generation), Digest: r.Digest, Runtime: r.RuntimeStatus}
				case 1:
					var status LinkStatus
					if err := json.Unmarshal([]byte(r.Status), &status); err != nil {
						return err
					}
					entry = lc.LifecycleStatus{InboundID: r.InboundID, ClientID: r.ClientID, MemberRevision: decimal(r.MemberRevision), Reason: reasonOrGranted(status.Reason), CredentialRemoved: status.CredentialRemoved, DrainDueMS: decimal(status.DrainDueMS), DrainState: drainState(status)}
				case 2:
					entry = lc.LifecycleFinalAck{ClientID: r.ClientID, SourceID: r.SourceID, StreamID: r.StreamID, Window: decimal(r.Window), CommittedFinalSeq: decimal(r.Seq)}
				}
				raw, err := json.Marshal(entry)
				if err != nil {
					return err
				}
				if budget == 0 || len(raw)+1 > remaining {
					if budget == lc.MaxEntries {
						return lc.ErrTooLarge
					}
					out.Next = strconv.Itoa(phase) + "." + decimal(cursor)
					return nil
				}
				switch v := entry.(type) {
				case lc.LifecycleApplied:
					out.Applied = append(out.Applied, v)
				case lc.LifecycleStatus:
					out.Statuses = append(out.Statuses, v)
				case lc.LifecycleFinalAck:
					out.FinalAcks = append(out.FinalAcks, v)
				}
				budget--
				remaining -= len(raw) + 1
				cursor = r.Pos
			}
			cursor = 0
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
			if a.SourceID != r.TargetID {
				return lc.ErrConflict
			}
			var seq int64
			if err := tx.Raw(`SELECT seq FROM replica_receipt WHERE authority_id=? AND target_id=? AND client_id=? AND source_id=? AND stream_id=? AND "window"=?`,
				r.AuthorityID, r.TargetID, a.ClientID, a.SourceID, a.StreamID, unsigned(a.Window)).Scan(&seq).Error; err != nil {
				return err
			}
			if unsigned(a.Seq) < seq {
				return lc.ErrConflict
			}
			res := tx.Exec(`INSERT INTO replica_receipt(authority_id,target_id,client_id,source_id,stream_id,"window",seq,final)
			 VALUES(?,?,?,?,?,?,?,false)
			 ON CONFLICT(authority_id,target_id,client_id,source_id,stream_id,"window") DO UPDATE SET seq=excluded.seq
			 WHERE replica_receipt.seq <= excluded.seq`,
				r.AuthorityID, r.TargetID, a.ClientID, a.SourceID, a.StreamID, unsigned(a.Window), unsigned(a.Seq))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				return lc.ErrConflict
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
	nowMS = s.clock.enforcementTime(nowMS)
	var out []lc.LifecycleStatus
	err := s.db.Transaction(func(tx *gorm.DB) error {
		if err := lockAllFencesForUpdate(tx); err != nil {
			return err
		}
		var links []linkRow
		if err := tx.Table("replica_link").Where("removed=false").Order("authority_id,target_id,inbound_id,client_id").Find(&links).Error; err != nil {
			return err
		}
		type memberID struct{ authority, target, client string }
		expired := map[memberID]bool{}
		statuses := make([]LinkStatus, len(links))
		for i, l := range links {
			if err := json.Unmarshal([]byte(l.Status), &statuses[i]); err != nil {
				return err
			}
			if l.CutoffMS > 0 && nowMS-statuses[i].OffsetMinMS >= l.CutoffMS {
				expired[memberID{l.AuthorityID, l.TargetID, l.ClientID}] = true
			}
		}
		for i, l := range links {
			status := statuses[i]
			var member memberRow
			if err := tx.Table("replica_member").Where("authority_id=? AND target_id=? AND client_id=?", l.AuthorityID, l.TargetID, l.ClientID).Take(&member).Error; err != nil {
				return err
			}
			var m lc.LifecycleMember
			if err := json.Unmarshal([]byte(member.Policy), &m); err != nil {
				return err
			}
			reason := ""
			if expired[memberID{l.AuthorityID, l.TargetID, l.ClientID}] {
				reason = denyLease
			} else if !deadlineLive(m, nowMS) {
				reason = denyDeadline
			}
			if member.LocalDeny {
				reason = member.DenyReason
			}
			if reason == "" || (member.LocalDeny && l.CutoffMS == 0 && !status.Serving) {
				continue
			}
			if err := tx.Exec("UPDATE replica_member SET local_deny=true,deny_reason=? WHERE authority_id=? AND target_id=? AND client_id=?",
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
	if err := s.db.Table("replica_inbound").Where("(applied_generation<generation OR runtime_status='pending') AND content IS NOT NULL").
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
	return s.ConfirmPlan(InboundPlan{AuthorityID: authority, TargetID: target, InboundID: inbound, Generation: generation}, runtime, statuses, nil)
}

// A same-generation lease or withdrawal arriving during runtime I/O must stay pending.
func (s *Store) ConfirmPlan(plan InboundPlan, runtime string, statuses []lc.LifecycleStatus, hashes map[string]string) error {
	authority, target, inbound, generation := plan.AuthorityID, plan.TargetID, plan.InboundID, plan.Generation
	return s.db.Transaction(func(tx *gorm.DB) error {
		if err := lockFenceForUpdate(tx, authority, target); err != nil {
			return err
		}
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
			if original, ok := plan.observed[st.ClientID]; ok && (original.LeaseSeq != l.LeaseSeq || original.CutoffMS != l.CutoffMS || original.GrantKey != l.GrantKey) {
				return lc.ErrConflict
			}
			var status LinkStatus
			if err := json.Unmarshal([]byte(l.Status), &status); err != nil {
				return err
			}
			if runtime != "pending" {
				status.CredentialHash = hashes[st.ClientID]
			}
			if st.Reason != "" {
				status.Reason = st.Reason
			}
			status.Serving = !st.CredentialRemoved && runtime != "pending"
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
		if runtime == "pending" {
			return tx.Exec("UPDATE replica_inbound SET runtime_status='pending' WHERE authority_id=? AND target_id=? AND inbound_id=?", authority, target, inbound).Error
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
		if err := lockFenceForUpdate(tx, authority, target); err != nil {
			return err
		}
		result := tx.Exec("UPDATE replica_member SET local_deny=?,deny_reason=? WHERE authority_id=? AND target_id=? AND client_id=?",
			on, reason, authority, target, client)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return lc.ErrConflict
		}
		if err := markPending(tx, authority, target, client); err != nil {
			return err
		}
		return tx.Exec(`UPDATE replica_link SET cutoff_ms=0 WHERE authority_id=? AND target_id=? AND client_id=?`, authority, target, client).Error
	})
}

func deadlineLive(m lc.LifecycleMember, nowMS int64) bool {
	live := func(end, delay string) bool { return end == "0" || nowMS < unsigned(end)-unsigned(delay) }
	return live(m.EndMS, m.DelayedMS) && (m.Child == nil || live(m.Child.EndMS, m.Child.DelayedMS))
}

func markPending(tx *gorm.DB, authority, target, client string) error {
	return tx.Exec(`UPDATE replica_inbound SET runtime_status='pending' WHERE authority_id=? AND target_id=? AND inbound_id IN
(SELECT inbound_id FROM replica_link WHERE authority_id=? AND target_id=? AND client_id=?)`, authority, target, authority, target, client).Error
}

// CompleteDrains records the shared restart for confirmed removals only.
func (s *Store) CompleteDrains() error {
	if s.db.Name() == "postgres" {
		return s.db.Transaction(func(tx *gorm.DB) error {
			if err := lockAllFencesForUpdate(tx); err != nil {
				return err
			}
			return tx.Exec(`UPDATE replica_link
			 SET status=(status::jsonb || '{"drainState":"complete","drainDueMs":0,"withdrawn":false,"serving":false}'::jsonb)::text
			 WHERE (status::jsonb -> 'credentialRemoved') = 'true'::jsonb AND (status::jsonb -> 'drainState') = '"pending"'::jsonb`).Error
		})
	}
	return s.db.Exec(`UPDATE replica_link SET status=json_set(status,'$.drainState','complete','$.drainDueMs',0,'$.withdrawn',json('false'),'$.serving',json('false'))
WHERE json_extract(status,'$.credentialRemoved')=1 AND json_extract(status,'$.drainState')='pending'`).Error
}

func lockFenceForUpdate(tx *gorm.DB, authority, target string) error {
	if tx.Name() != "postgres" {
		return nil
	}
	return tx.Exec(`SELECT 1 FROM replica_fence WHERE authority_id=? AND target_id=? FOR UPDATE`, authority, target).Error
}

func lockAllFencesForUpdate(tx *gorm.DB) error {
	if tx.Name() != "postgres" {
		return nil
	}
	return tx.Exec(`SELECT 1 FROM replica_fence ORDER BY authority_id, target_id FOR UPDATE`).Error
}

func (s *Store) EarliestDrain() (int64, error) {
	var due int64
	if s.db.Name() == "postgres" {
		err := s.db.Raw(`SELECT coalesce(min((status::jsonb->>'drainDueMs')::bigint),0)
		 FROM replica_link
		 WHERE (status::jsonb -> 'drainState') = '"pending"'::jsonb
		   AND pg_catalog.jsonb_typeof(status::jsonb -> 'drainDueMs') = 'number'
		   AND (status::jsonb->>'drainDueMs')::bigint > 0`).Scan(&due).Error
		return due, err
	}
	err := s.db.Raw(`SELECT coalesce(min(json_extract(status,'$.drainDueMs')),0) FROM replica_link WHERE json_extract(status,'$.drainState')='pending' AND json_extract(status,'$.drainDueMs')>0`).Scan(&due).Error
	return due, err
}
