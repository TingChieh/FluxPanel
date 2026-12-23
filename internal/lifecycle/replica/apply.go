package replica

import (
	"encoding/json"
	"errors"
	"reflect"

	"gorm.io/gorm"

	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

// errIsolate marks an authenticated conflict that must fence the target for
// review. A merely stale dispatch stays a plain conflict.
var errIsolate = errors.New("lifecycle conflict requires isolation")

// GrantKey identifies one per-link grant. It survives sibling-only inbound
// generation changes, so an unchanged key keeps its lease and credential.
type GrantKey struct {
	AuthorityID    string `json:"authorityId"`
	Epoch          string `json:"epoch"`
	TargetID       string `json:"targetId"`
	BootID         string `json:"bootId"`
	InboundID      string `json:"inboundId"`
	EnableEpoch    string `json:"enableEpoch"`
	ClientID       string `json:"clientId"`
	Membership     string `json:"membership"`
	MemberRevision string `json:"memberRevision"`
	Window         string `json:"window"`
}

// LinkStatus is the node's own enforcement record for one link. It never
// carries authority: no upstream field can set enable, period or policy here.
type LinkStatus struct {
	Grant          *lc.LifecycleGrant `json:"grant,omitempty"`
	CredentialHash string             `json:"credentialHash,omitempty"`

	Allow             bool   `json:"allow"`
	Email             string `json:"email"`
	Reason            string `json:"reason,omitempty"`
	CredentialRemoved bool   `json:"credentialRemoved"`
	DrainDueMS        int64  `json:"drainDueMs"`
	DrainState        string `json:"drainState,omitempty"`
	OffsetMinMS       int64  `json:"offsetMinMs"`
	OffsetMaxMS       int64  `json:"offsetMaxMs"`
	Withdrawn         bool   `json:"withdrawn,omitempty"`
	Serving           bool   `json:"serving,omitempty"`
}

type inboundRow struct {
	AuthorityID       string `gorm:"column:authority_id"`
	TargetID          string `gorm:"column:target_id"`
	InboundID         string `gorm:"column:inbound_id"`
	Generation        int64  `gorm:"column:generation"`
	EnableEpoch       int64  `gorm:"column:enable_epoch"`
	Enabled           bool   `gorm:"column:enabled"`
	Deleted           bool   `gorm:"column:deleted"`
	Digest            string `gorm:"column:digest"`
	AppliedGeneration int64  `gorm:"column:applied_generation"`
	RuntimeStatus     string `gorm:"column:runtime_status"`
	Content           []byte `gorm:"column:content"`
	LocalInboundID    *int64 `gorm:"column:local_inbound_id"`
}

type memberRow struct {
	AuthorityID    string `gorm:"column:authority_id"`
	TargetID       string `gorm:"column:target_id"`
	ClientID       string `gorm:"column:client_id"`
	ContractID     string `gorm:"column:contract_id"`
	Membership     int64  `gorm:"column:membership"`
	MemberRevision int64  `gorm:"column:member_revision"`
	Window         int64  `gorm:"column:window"`
	Period         int64  `gorm:"column:period"`
	Spent          int64  `gorm:"column:spent"`
	Policy         string `gorm:"column:policy"`
	LocalDeny      bool   `gorm:"column:local_deny"`
	DenyReason     string `gorm:"column:deny_reason"`
}

type linkRow struct {
	AuthorityID string `gorm:"column:authority_id"`
	TargetID    string `gorm:"column:target_id"`
	InboundID   string `gorm:"column:inbound_id"`
	ClientID    string `gorm:"column:client_id"`
	Generation  int64  `gorm:"column:generation"`
	Removed     bool   `gorm:"column:removed"`
	GrantKey    string `gorm:"column:grant_key"`
	LeaseSeq    int64  `gorm:"column:lease_seq"`
	CutoffMS    int64  `gorm:"column:cutoff_ms"`
	IssuedMS    int64  `gorm:"column:issued_ms"`
	Status      string `gorm:"column:status"`
}

// ApplyResult reports what this panel persisted and still owes its runtime.
type ApplyResult struct {
	Applied  lc.LifecycleApplied
	Statuses []lc.LifecycleStatus
	// Stale marks a lower generation whose policy was ignored.
	Stale bool
	// Unchanged marks an identical generation and digest replay.
	Unchanged bool
}

// Apply installs one full inbound payload. Configuration and its inline leases
// commit together; a denied link is persisted before any runtime change.
func (s *Store) Apply(a lc.LifecycleApply, nowMS int64) (ApplyResult, error) {
	var out ApplyResult
	c := a.Lifecycle
	if nowMS <= 0 {
		return out, lc.ErrInvalid
	}
	err := s.db.Transaction(func(tx *gorm.DB) error {
		f, err := s.bound(tx, c.LifecyclePeer)
		if err != nil {
			return err
		}
		var prior inboundRow
		hasPrior, err := found(tx.Table("replica_inbound").Where("authority_id=? AND target_id=? AND inbound_id=?", c.AuthorityID, c.TargetID, c.InboundID), &prior)
		if err != nil {
			return err
		}
		if hasPrior && unsigned(c.Generation) < prior.Generation {
			// A stale dispatch never rolls policy back. Report current versions.
			out.Stale = true
			return s.report(tx, c.LifecyclePeer, prior, nowMS, &out)
		}
		if hasPrior && unsigned(c.Generation) == prior.Generation {
			if a.Digest != prior.Digest {
				return errors.Join(lc.ErrConflict, errIsolate)
			}
			out.Unchanged = true
			if err = rebindLinkGrantKeys(tx, c, a); err != nil {
				return err
			}
			if err = s.installLeases(tx, f, a, nowMS); err != nil {
				return err
			}
			return s.report(tx, c.LifecyclePeer, prior, nowMS, &out)
		}
		if hasPrior && (prior.Deleted || unsigned(c.EnableEpoch) < prior.EnableEpoch || (c.Enabled != prior.Enabled && unsigned(c.EnableEpoch) == prior.EnableEpoch)) {
			return errors.Join(lc.ErrConflict, errIsolate)
		}
		members := map[string]lc.LifecycleMember{}
		for _, m := range c.Members {
			members[m.ClientID] = m
			if err = checkMember(tx, c.LifecyclePeer, m); err != nil {
				return err
			}
		}
		if c.Operation == "delete" && len(members) != 0 {
			return lc.ErrInvalid
		}
		content, err := json.Marshal(a)
		if err != nil {
			return err
		}
		row := inboundRow{
			AuthorityID: c.AuthorityID, TargetID: c.TargetID, InboundID: c.InboundID, Generation: unsigned(c.Generation),
			EnableEpoch: unsigned(c.EnableEpoch), Enabled: c.Enabled, Deleted: c.Operation == "delete", Digest: a.Digest,
			AppliedGeneration: 0, RuntimeStatus: "pending", Content: content,
		}
		if hasPrior {
			row.AppliedGeneration = prior.AppliedGeneration
		}
		res := tx.Exec(`INSERT INTO replica_inbound(authority_id,target_id,inbound_id,generation,enable_epoch,enabled,deleted,digest,applied_generation,runtime_status,content)
		 VALUES(?,?,?,?,?,?,?,?,?,?,?)
		 ON CONFLICT(authority_id,target_id,inbound_id) DO UPDATE SET generation=excluded.generation,enable_epoch=excluded.enable_epoch,
		 enabled=excluded.enabled,deleted=excluded.deleted,digest=excluded.digest,runtime_status='pending',content=excluded.content
		 WHERE replica_inbound.generation < excluded.generation`,
			row.AuthorityID, row.TargetID, row.InboundID, row.Generation, row.EnableEpoch, row.Enabled, row.Deleted, row.Digest, row.AppliedGeneration, row.RuntimeStatus, row.Content)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return lc.ErrConflict
		}
		if err = s.installMembers(tx, c, members, s.clock.enforcementTime(nowMS)); err != nil {
			return err
		}
		if err = s.installLeases(tx, f, a, nowMS); err != nil {
			return err
		}
		return s.report(tx, c.LifecyclePeer, row, nowMS, &out)
	})
	if errors.Is(err, errIsolate) {
		// Isolate an authenticated conflict outside the rolled-back writer.
		if ferr := s.db.Exec("UPDATE replica_fence SET pairing_state='fenced' WHERE authority_id=? AND target_id=?", c.AuthorityID, c.TargetID).Error; ferr != nil {
			return ApplyResult{}, errors.Join(err, ferr)
		}
	}
	if err != nil {
		return ApplyResult{}, err
	}
	return out, nil
}

// checkMember orders member revisions globally per client and never applies
// that check to a removed link.
func checkMember(tx *gorm.DB, p lc.LifecyclePeer, m lc.LifecycleMember) error {
	var prior memberRow
	ok, err := found(tx.Table("replica_member").Where("authority_id=? AND target_id=? AND client_id=?", p.AuthorityID, p.TargetID, m.ClientID), &prior)
	if err != nil || !ok {
		return err
	}
	var old lc.LifecycleMember
	if err := json.Unmarshal([]byte(prior.Policy), &old); err != nil {
		return err
	}
	if unsigned(m.MemberRevision) < prior.MemberRevision || unsigned(m.Membership) < prior.Membership {
		return lc.ErrConflict
	}
	if unsigned(m.Window) < prior.Window {
		return errors.Join(lc.ErrConflict, errIsolate)
	}
	if unsigned(m.MemberRevision) == prior.MemberRevision && !reflect.DeepEqual(old, m) {
		return errors.Join(lc.ErrConflict, errIsolate)
	}
	if m.ContractID == prior.ContractID {
		if unsigned(m.Revision) < unsigned(old.Revision) || unsigned(m.Period) < unsigned(old.Period) || unsigned(m.Policy.Spent) < unsigned(old.Policy.Spent) {
			return errors.Join(lc.ErrConflict, errIsolate)
		}
	} else if unsigned(m.Membership) == prior.Membership {
		return errors.Join(lc.ErrConflict, errIsolate)
	}
	return nil
}

func (s *Store) installMembers(tx *gorm.DB, c lc.LifecycleConfig, members map[string]lc.LifecycleMember, enforcedMS int64) error {
	var links []linkRow
	if err := tx.Table("replica_link").Where("authority_id=? AND target_id=? AND inbound_id=?", c.AuthorityID, c.TargetID, c.InboundID).Find(&links).Error; err != nil {
		return err
	}
	installed := map[string]linkRow{}
	for _, l := range links {
		installed[l.ClientID] = l
	}
	for id, m := range members {
		var prior memberRow
		hasMember, err := found(tx.Table("replica_member").Where("authority_id=? AND target_id=? AND client_id=?", c.AuthorityID, c.TargetID, id), &prior)
		if err != nil {
			return err
		}
		raw, err := marshal(m)
		if err != nil {
			return err
		}
		if !hasMember {
			if err = tx.Exec(`INSERT INTO replica_member(authority_id,target_id,client_id,contract_id,membership,member_revision,"window",period,spent,policy,local_deny,deny_reason)
			 VALUES(?,?,?,?,?,?,?,?,?,?,false,'')`, c.AuthorityID, c.TargetID, id, m.ContractID, unsigned(m.Membership), unsigned(m.MemberRevision),
				unsigned(m.Window), unsigned(m.Period), unsigned(m.Policy.Spent), raw).Error; err != nil {
				return err
			}
		} else if unsigned(m.MemberRevision) > prior.MemberRevision || raw != prior.Policy {
			if err = tx.Exec(`UPDATE replica_member SET contract_id=?,membership=?,member_revision=?,"window"=?,period=?,spent=?,policy=?
			 WHERE authority_id=? AND target_id=? AND client_id=?`, m.ContractID, unsigned(m.Membership), unsigned(m.MemberRevision),
				unsigned(m.Window), unsigned(m.Period), unsigned(m.Policy.Spent), raw, c.AuthorityID, c.TargetID, id).Error; err != nil {
				return err
			}
		}
		if hasMember && prior.LocalDeny && prior.DenyReason == denyDeadline && unsigned(m.MemberRevision) > prior.MemberRevision && deadlineLive(m, enforcedMS) {
			if err = liftDeadlineDenial(tx, c.LifecyclePeer, m); err != nil {
				return err
			}
			prior.LocalDeny, prior.DenyReason = false, ""
		}
		key := GrantKey{
			AuthorityID: c.AuthorityID, Epoch: c.Epoch, TargetID: c.TargetID, BootID: c.BootID, InboundID: c.InboundID,
			EnableEpoch: c.EnableEpoch, ClientID: id, Membership: m.Membership, MemberRevision: m.MemberRevision, Window: m.Window,
		}
		keyRaw, err := marshal(key)
		if err != nil {
			return err
		}
		status := LinkStatus{Allow: m.Allow && c.Enabled, Email: m.Email, Reason: denyReason(m, c.Enabled, prior, hasMember)}
		old, existed := installed[id]
		if existed && old.Removed {
			var tomb GrantKey
			if err = json.Unmarshal([]byte(old.GrantKey), &tomb); err != nil {
				return err
			}
			// A new link after detach needs a fresh membership or member revision.
			if tomb.Membership == m.Membership && tomb.MemberRevision == m.MemberRevision {
				return lc.ErrConflict
			}
		}
		if existed && !old.Removed && old.GrantKey == keyRaw {
			// An unchanged key keeps its credential, lease and drain evidence.
			var kept LinkStatus
			if err = json.Unmarshal([]byte(old.Status), &kept); err != nil {
				return err
			}
			if !status.Allow && (kept.Allow || kept.Serving) {
				kept.Withdrawn, kept.DrainState = true, "pending"
			}
			kept.Allow, kept.Email, kept.Reason = status.Allow, status.Email, status.Reason
			keptRaw, err := marshal(kept)
			if err != nil {
				return err
			}
			if err = tx.Exec(`UPDATE replica_link SET generation=?,status=? WHERE authority_id=? AND target_id=? AND inbound_id=? AND client_id=?`,
				unsigned(c.Generation), keptRaw, c.AuthorityID, c.TargetID, c.InboundID, id).Error; err != nil {
				return err
			}
			continue
		}
		if existed && !old.Removed {
			var before LinkStatus
			if err = json.Unmarshal([]byte(old.Status), &before); err != nil {
				return err
			}
			status.Serving = before.Serving
			status.CredentialHash = before.CredentialHash
			status.DrainDueMS, status.DrainState = before.DrainDueMS, before.DrainState
			if !status.Allow && (before.Allow || before.Serving) {
				status.Withdrawn, status.DrainState = true, "pending"
			}
		}
		statusRaw, err := marshal(status)
		if err != nil {
			return err
		}
		// A new key revokes the lease but keeps its sequence high watermark.
		if err = tx.Exec(`INSERT INTO replica_link(authority_id,target_id,inbound_id,client_id,generation,removed,grant_key,lease_seq,cutoff_ms,issued_ms,status)
		 VALUES(?,?,?,?,?,false,?,0,0,0,?)
		 ON CONFLICT(authority_id,target_id,inbound_id,client_id) DO UPDATE SET generation=excluded.generation,removed=false,
		 grant_key=excluded.grant_key,cutoff_ms=0,issued_ms=0,status=excluded.status`,
			c.AuthorityID, c.TargetID, c.InboundID, id, unsigned(c.Generation), keyRaw, statusRaw).Error; err != nil {
			return err
		}
	}
	// The payload is authoritative for the whole inbound: erase every absent
	// link, whether or not the sender repeated it as a removal hint.
	for id, l := range installed {
		if _, ok := members[id]; ok || l.Removed {
			continue
		}
		var status LinkStatus
		if err := json.Unmarshal([]byte(l.Status), &status); err != nil {
			return err
		}
		status.Allow, status.Withdrawn, status.DrainState, status.Reason = false, true, "pending", "removed"
		raw, err := marshal(status)
		if err != nil {
			return err
		}
		if err = tx.Exec(`UPDATE replica_link SET generation=?,removed=true,cutoff_ms=0,issued_ms=0,status=?
		 WHERE authority_id=? AND target_id=? AND inbound_id=? AND client_id=?`, unsigned(c.Generation), raw, c.AuthorityID, c.TargetID, c.InboundID, id).Error; err != nil {
			return err
		}
	}
	return nil
}

// rebindLinkGrantKeys updates stored grant keys when an unchanged generation
// replays after a restart or re-pairing changed bootId or epoch.
func rebindLinkGrantKeys(tx *gorm.DB, c lc.LifecycleConfig, a lc.LifecycleApply) error {
	var links []linkRow
	if err := tx.Table("replica_link").Where("authority_id=? AND target_id=? AND inbound_id=?", c.AuthorityID, c.TargetID, c.InboundID).Find(&links).Error; err != nil {
		return err
	}
	stale := false
	for _, l := range links {
		var key GrantKey
		if err := json.Unmarshal([]byte(l.GrantKey), &key); err != nil {
			return err
		}
		if key.BootID != c.BootID || key.Epoch != c.Epoch {
			stale = true
			break
		}
	}
	if !stale {
		return nil
	}
	content, err := json.Marshal(a)
	if err != nil {
		return err
	}
	for _, l := range links {
		var key GrantKey
		if err := json.Unmarshal([]byte(l.GrantKey), &key); err != nil {
			return err
		}
		key.BootID, key.Epoch = c.BootID, c.Epoch
		raw, err := marshal(key)
		if err != nil {
			return err
		}
		if err := tx.Exec(`UPDATE replica_link SET grant_key=?,cutoff_ms=0,issued_ms=0 WHERE authority_id=? AND target_id=? AND inbound_id=? AND client_id=?`,
			raw, c.AuthorityID, c.TargetID, c.InboundID, l.ClientID).Error; err != nil {
			return err
		}
	}
	return tx.Exec("UPDATE replica_inbound SET content=?,runtime_status='pending' WHERE authority_id=? AND target_id=? AND inbound_id=?", content, c.AuthorityID, c.TargetID, c.InboundID).Error
}

// liftDeadlineDenial applies a newer authority revision whose deadlines are
// live. The latch is per client, so sibling inbounds stop reporting it too.
func liftDeadlineDenial(tx *gorm.DB, p lc.LifecyclePeer, m lc.LifecycleMember) error {
	if err := tx.Exec("UPDATE replica_member SET local_deny=false,deny_reason='' WHERE authority_id=? AND target_id=? AND client_id=?",
		p.AuthorityID, p.TargetID, m.ClientID).Error; err != nil {
		return err
	}
	var rows []struct {
		InboundID string `gorm:"column:inbound_id"`
		Status    string `gorm:"column:status"`
		Enabled   bool   `gorm:"column:enabled"`
	}
	if err := tx.Raw(`SELECT l.inbound_id, l.status, COALESCE(i.enabled, false) AS enabled
	 FROM replica_link l
	 LEFT JOIN replica_inbound i ON i.authority_id=l.authority_id AND i.target_id=l.target_id AND i.inbound_id=l.inbound_id
	 WHERE l.authority_id=? AND l.target_id=? AND l.client_id=? AND l.removed=false`,
		p.AuthorityID, p.TargetID, m.ClientID).Scan(&rows).Error; err != nil {
		return err
	}
	for _, r := range rows {
		var status LinkStatus
		if err := json.Unmarshal([]byte(r.Status), &status); err != nil {
			return err
		}
		if status.Reason != denyDeadline {
			continue
		}
		status.Reason = denyReason(m, r.Enabled, memberRow{}, false)
		raw, err := marshal(status)
		if err != nil {
			return err
		}
		if err := tx.Exec("UPDATE replica_link SET status=? WHERE authority_id=? AND target_id=? AND inbound_id=? AND client_id=?",
			raw, p.AuthorityID, p.TargetID, r.InboundID, m.ClientID).Error; err != nil {
			return err
		}
	}
	return markPending(tx, p.AuthorityID, p.TargetID, m.ClientID)
}

func denyReason(m lc.LifecycleMember, enabled bool, prior memberRow, hasMember bool) string {
	if !enabled {
		return "inbound_disabled"
	}
	if hasMember && prior.LocalDeny {
		return prior.DenyReason
	}
	if len(m.Stops) > 0 {
		return string(m.Stops[0].Reason)
	}
	if !m.Allow {
		return "denied"
	}
	// The wire contract requires a reason on every status entry.
	return "granted"
}

// report rebuilds the durable answer for one inbound from persisted rows only.
func (s *Store) report(tx *gorm.DB, p lc.LifecyclePeer, row inboundRow, nowMS int64, out *ApplyResult) error {
	var links []linkRow
	if err := tx.Table("replica_link").Where("authority_id=? AND target_id=? AND inbound_id=?", p.AuthorityID, p.TargetID, row.InboundID).Order("client_id").Find(&links).Error; err != nil {
		return err
	}
	statuses := make([]lc.LifecycleStatus, 0, len(links))
	var runtimeState string
	if err := tx.Raw("SELECT runtime_status FROM replica_inbound WHERE authority_id=? AND target_id=? AND inbound_id=?", p.AuthorityID, p.TargetID, row.InboundID).Scan(&runtimeState).Error; err != nil {
		return err
	}
	pending, ready, serving := runtimeState == "pending", false, false
	for _, l := range links {
		var status LinkStatus
		if err := json.Unmarshal([]byte(l.Status), &status); err != nil {
			return err
		}
		var member memberRow
		if err := tx.Table("replica_member").Where("authority_id=? AND target_id=? AND client_id=?", p.AuthorityID, p.TargetID, l.ClientID).Take(&member).Error; err != nil {
			return err
		}
		var m lc.LifecycleMember
		if err := json.Unmarshal([]byte(member.Policy), &m); err != nil {
			return err
		}
		if eligible(row, l, m, member, nowMS) {
			if l.CutoffMS > 0 {
				serving = true
			} else {
				ready = true
			}
		}
		if (!status.CredentialRemoved && (l.Removed || !status.Allow)) || status.DrainState == "pending" {
			pending = true
		}
		if len(statuses) < MaxStatusReport {
			statuses = append(statuses, lc.LifecycleStatus{
				InboundID: row.InboundID, ClientID: l.ClientID, MemberRevision: m.MemberRevision,
				Reason: status.Reason, CredentialRemoved: status.CredentialRemoved, DrainDueMS: decimal(status.DrainDueMS), DrainState: drainState(status),
			})
		}
	}
	runtime := "denied"
	switch {
	case row.AppliedGeneration < row.Generation, pending:
		runtime = "pending"
	case serving && !ready:
		runtime = "serving"
	case ready:
		runtime = "ready"
	}
	if err := tx.Exec("UPDATE replica_inbound SET runtime_status=? WHERE authority_id=? AND target_id=? AND inbound_id=? AND generation=?",
		runtime, p.AuthorityID, p.TargetID, row.InboundID, row.Generation).Error; err != nil {
		return err
	}
	out.Applied = lc.LifecycleApplied{InboundID: row.InboundID, Generation: decimal(row.Generation), Digest: row.Digest, Runtime: runtime}
	out.Statuses = statuses
	return nil
}

func eligible(row inboundRow, l linkRow, m lc.LifecycleMember, member memberRow, nowMS int64) bool {
	if !row.Enabled || row.Deleted || l.Removed || !m.Allow || member.LocalDeny {
		return false
	}
	return deadlineLive(m, nowMS)
}

func drainState(status LinkStatus) string {
	if status.DrainState == "" {
		return "unknown"
	}
	return status.DrainState
}

func reasonOrGranted(reason string) string {
	if reason == "" {
		return "granted"
	}
	return reason
}
