package service

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

type RenewalPreview struct{ Revision, Period, End, Steps int64 }

// One explicit action is the field mask. Now is supplied by the replay
// clock, outside the immutable request so a lost response can be retried.
type RenewalCommand struct {
	Authority, ID, Actor, Contract, Client, Action string
	Epoch, Revision, MemberRevision                int64
	Policy                                         *RenewalPolicy
	End, Boundary, Window                          int64
	Inclusive, OneTime                             bool
	Confirm                                        *RenewalPreview
	Replacement                                    RenewalBytes
	Evidence, Reason, Destination, Target          string
	DestinationRevision, EnableEpoch               int64
	Sources                                        []RenewalSource
}

type RenewalResult struct {
	Revision, MemberRevision, Period, Spent, End, Window int64
	Purchased                                            int64
	Preview                                              RenewalPreview
	Pending                                              bool
}

func hasStop(stops []RenewalStop, r lc.StopReason) bool {
	return slices.ContainsFunc(stops, func(v RenewalStop) bool { return v.Reason == r })
}

func setStop(stops *[]RenewalStop, stop RenewalStop, on bool) {
	for i, v := range *stops {
		if v.Reason != stop.Reason {
			continue
		}
		if !on {
			*stops = slices.Delete(*stops, i, i+1)
		} else if !reflect.DeepEqual(v.Window, stop.Window) || !reflect.DeepEqual(v.Period, stop.Period) {
			(*stops)[i] = stop
		}
		return
	}
	if on {
		*stops = append(*stops, stop)
	}
}

func (c *RenewalContract) stop(r lc.StopReason, on bool, actor string, window int64) {
	v := RenewalStop{Reason: r, Scope: "contract", Since: c.Revision + 1, Actor: actor}
	if c.Kind == "account" {
		v.Scope = "parent"
	}
	if r == lc.Quota {
		if c.Kind == "account" {
			v.Period = new(c.Period)
		} else {
			v.Window = new(window)
		}
	}
	setStop(&c.Stops, v, on)
}

func (m *RenewalMember) stop(r lc.StopReason, on bool, actor string) {
	v := RenewalStop{Reason: r, Scope: "member", Since: m.MemberRevision + 1, Actor: actor}
	if r == lc.Quota {
		v.Window = new(m.Window)
	}
	setStop(&m.Stops, v, on)
}

func (c *RenewalContract) quarantined() bool { return hasStop(c.Stops, lc.MigrationLegacy) }
func (m *RenewalMember) quarantined() bool   { return hasStop(m.Stops, lc.MigrationLegacy) }

func (c *RenewalContract) diagnose(now int64, actor string) renewalDue {
	if c.Deleted || c.quarantined() {
		return renewalDue{}
	}
	if !c.valid() {
		c.stop(lc.MigrationLegacy, true, actor, 0)
		return renewalDue{}
	}
	if c.EndMS > 0 && c.EndMS <= now && c.Mode != "none" && c.Cap > 0 && c.Cap == c.Spent {
		c.stop(lc.Expiry, true, actor, 0)
		c.stop(lc.CapExhausted, true, actor, 0)
		c.stop(lc.TruncatedCatchUp, false, actor, 0)
		return renewalDue{}
	}
	d, err := c.due(c.EndMS, now)
	if err != nil || d.Steps > math.MaxInt64-max(c.Period, c.Spent) {
		c.stop(lc.MigrationLegacy, true, actor, 0)
		return renewalDue{}
	}
	expired := c.EndMS > 0 && c.EndMS <= now
	capped := expired && c.Mode != "none" && c.Cap > 0
	c.stop(lc.Expiry, expired, actor, 0)
	c.stop(lc.CapExhausted, false, actor, 0)
	c.stop(lc.TruncatedCatchUp, capped && c.Spent < c.Cap && d.Steps > c.Cap-c.Spent, actor, 0)
	return d
}

func (st *shadowState) evaluate(tx *gorm.DB, now int64, actor string, ids ...string) error {
	for _, c := range st.Contracts {
		if c.Deleted || len(ids) > 0 && !slices.Contains(ids, c.ContractID) {
			continue
		}
		ms := st.children(c.ContractID)
		if c.Kind == "standalone" && len(ms) == 0 {
			continue
		}
		c.diagnose(now, actor)
		if c.Kind == "standalone" {
			m := ms[0]
			c.stop(lc.Quota, m.Child.Live.depleted(c.QuotaBytes), actor, m.Window)
			continue
		}
		total, err := st.parentUsage(tx, c)
		if err != nil {
			return err
		}
		c.stop(lc.Quota, total.depleted(c.QuotaBytes), actor, 0)
		for _, m := range ms {
			own := st.Contracts[m.Child.Standalone]
			m.stop(lc.Account, len(c.Stops) > 0, actor)
			m.stop(lc.Expiry, own.EndMS != 0 && own.EndMS <= now, actor)
			m.stop(lc.Quota, m.Child.Live.depleted(own.QuotaBytes), actor)
		}
	}
	return nil
}

func (st *shadowState) blocked(c *RenewalContract, confirmedParentCatchUp bool) bool {
	if c.Deleted || c.quarantined() || hasStop(c.Stops, lc.Manual) {
		return true
	}
	active := false
	for _, m := range st.children(c.ContractID) {
		if m.Child.Barrier || m.quarantined() {
			return true
		}
		// D11 counts configured links even on disabled or unreachable nodes.
		if len(m.Sources) > 0 && (confirmedParentCatchUp || !hasStop(m.Stops, lc.Manual)) {
			active = true
		}
	}
	return !active
}

func (st *shadowState) purchase(tx *gorm.DB, c *RenewalContract, cmd RenewalCommand, now int64, out *RenewalResult) error {
	d := c.diagnose(now, cmd.Actor)
	preview := RenewalPreview{c.Revision, c.Period, c.EndMS, d.Steps}
	out.Preview = preview
	// An explicit parent purchase leaves every child's manual stop intact.
	confirmedParent := c.Kind == "account" && cmd.Action == "catch-up" && cmd.Confirm != nil
	eligible := d.Steps > 0 && (c.Armed || cmd.OneTime) && !st.blocked(c, confirmedParent) && !hasStop(c.Stops, lc.CapExhausted) && !hasStop(c.Stops, lc.TruncatedCatchUp)
	if cmd.Confirm != nil && (!eligible || *cmd.Confirm != preview) || cmd.Confirm == nil && cmd.Action != "tick" && (eligible || cmd.OneTime || cmd.Action == "resume" && hasStop(c.Stops, lc.Expiry)) {
		return database.ErrLifecycleConflict
	}
	if !eligible {
		return nil
	}
	ms := st.children(c.ContractID)
	if ok, err := canOpen(tx, ms, d.Boundary); err != nil {
		return err
	} else if !ok {
		if cmd.Confirm != nil {
			return database.ErrLifecycleConflict
		}
		c.stop(lc.MigrationLegacy, true, cmd.Actor, 0)
		return nil
	}
	old := *c
	c.Spent += d.Steps
	c.Period += d.Steps
	c.RenewalDeadline = RenewalDeadline{EndMS: d.End, ActivationVersion: c.ActivationVersion}
	out.Purchased = d.Steps
	for _, m := range ms {
		if err := st.open(tx, m, &old, cmd, d.Boundary, RenewalBytes{}); err != nil {
			return err
		}
	}
	return nil
}

func (s *RenewalShadow) Apply(now int64, cmd RenewalCommand) (RenewalResult, error) {
	var out RenewalResult
	if cmd.Authority != s.authority || cmd.Epoch != s.epoch || now <= 0 {
		return out, database.ErrLifecycleConflict
	}
	request, err := json.Marshal(struct {
		Mask   []string
		Intent RenewalCommand
	}{[]string{cmd.Action}, cmd})
	if err != nil {
		return out, err
	}
	journal := database.LifecycleCommand{AuthorityID: s.authority, Epoch: s.epoch, CommandID: cmd.ID, Actor: cmd.Actor, ContractID: cmd.Contract, ClientID: cmd.Client, ExpectedRevision: cmd.Revision, ExpectedMemberRevision: cmd.MemberRevision, Request: request}
	err = s.db.Transaction(func(tx *gorm.DB) error {
		st, err := s.load(tx)
		if err != nil {
			return err
		}
		c, m := st.Contracts[cmd.Contract], st.member(cmd.Client)
		if c == nil || cmd.Client != "" && m == nil {
			return database.ErrLifecycleConflict
		}
		var rev int64
		if m != nil {
			rev = m.MemberRevision
		}
		if cmd.Action == "tick" {
			if m != nil || cmd.Confirm != nil || cmd.OneTime || cmd.Actor != "scheduler" {
				return errRenewalInvalid
			}
			journal.ExpectedRevision = c.Revision
			if err = tx.Raw("SELECT expected_revision FROM lifecycle_event WHERE authority_id=? AND epoch=? AND command_id=?", s.authority, s.epoch, cmd.ID).Scan(&journal.ExpectedRevision).Error; err != nil {
				return err
			}
		}
		saved, err := journal.Check(tx, c.Revision, rev)
		if err != nil {
			return err
		}
		if saved != nil {
			return json.Unmarshal(saved, &out)
		}
		if m != nil && m.ContractID != cmd.Contract || c.Deleted || m != nil && m.Deleted || c.Kind == "standalone" && len(st.children(c.ContractID)) == 0 {
			return database.ErrLifecycleConflict
		}
		before, err := s.load(tx)
		if err != nil {
			return err
		}
		var checkpoint int64
		if err = tx.Raw("SELECT CAST(checkpoint AS INTEGER) FROM cutover_unit WHERE unit_id='replay'").Scan(&checkpoint).Error; err != nil {
			return err
		}
		if now < checkpoint || !c.valid() {
			c.stop(lc.MigrationLegacy, true, "clock-or-policy", 0)
		} else if err = st.reduce(tx, c, m, cmd, now, &out); err != nil {
			return err
		}
		affected := []string{c.ContractID}
		if m != nil && m.ContractID != c.ContractID {
			affected = append(affected, m.ContractID)
		}
		if err = st.evaluate(tx, max(now, checkpoint), cmd.Actor, affected...); err != nil {
			return err
		}
		if err = st.persist(tx, before, false); err != nil {
			return err
		}
		out.Revision, out.Period, out.Spent, out.End = c.Revision, c.Period, c.Spent, c.EndMS
		if m != nil {
			out.MemberRevision, out.Window, out.Pending = m.MemberRevision, m.Window, m.Child.Barrier
		}
		if cmd.Action == "tick" && reflect.DeepEqual(before, st) {
			return nil
		}
		if now > checkpoint {
			if err = tx.Exec("UPDATE cutover_unit SET checkpoint=? WHERE unit_id='replay'", decimal(now)).Error; err != nil {
				return err
			}
		}
		return journalDecision(tx, journal, now, before, st, out, cmd)
	})
	if err != nil {
		return RenewalResult{Preview: out.Preview}, err
	}
	return out, nil
}

func journalDecision(tx *gorm.DB, j database.LifecycleCommand, now int64, before, after *shadowState, out RenewalResult, intent RenewalCommand) error {
	image := func(st *shadowState) (string, error) {
		raw, err := json.Marshal(struct {
			Contract, Destination *RenewalContract
			Members               []*RenewalMember
			Subject               *RenewalMember
			Reason, Evidence      string
		}{st.Contracts[j.ContractID], st.Contracts[intent.Destination], st.children(j.ContractID), st.member(j.ClientID), intent.Reason, intent.Evidence})
		return string(raw), err
	}
	b, err := image(before)
	if err != nil {
		return err
	}
	a, err := image(after)
	if err != nil {
		return err
	}
	r, err := json.Marshal(out)
	if err != nil {
		return err
	}
	e := database.LifecycleEvent{AtMS: now, Before: b, After: a, Result: string(r)}
	if out.Purchased > 0 {
		e.OldPeriod = new(before.Contracts[j.ContractID].Period)
	}
	return j.Append(tx, e)
}

func (st *shadowState) reduce(tx *gorm.DB, c *RenewalContract, m *RenewalMember, cmd RenewalCommand, now int64, out *RenewalResult) error {
	if (c.quarantined() || m != nil && m.quarantined()) && !slices.Contains([]string{"stop", "repair", "delete", "tick"}, cmd.Action) {
		return database.ErrLifecycleConflict
	}
	if cmd.Confirm != nil && !slices.Contains([]string{"resume", "plan", "catch-up"}, cmd.Action) || cmd.OneTime && cmd.Confirm == nil {
		return errRenewalInvalid
	}
	if c.Kind == "standalone" && m == nil && cmd.Action != "tick" {
		return database.ErrLifecycleConflict
	}
	child := c.Kind == "account" && m != nil
	switch cmd.Action {
	case "stop", "resume":
		stop := cmd.Action == "stop"
		if child {
			own := st.Contracts[m.Child.Standalone]
			if cmd.Confirm != nil || !stop && own.EndMS != 0 && own.EndMS <= now {
				return database.ErrLifecycleConflict
			}
			if !stop && c.EndMS > 0 && c.EndMS <= now && st.blocked(c, false) {
				return database.ErrLifecycleConflict
			}
			m.stop(lc.Manual, stop, cmd.Actor)
			return nil
		}
		c.stop(lc.Manual, stop, cmd.Actor, 0)
		if stop {
			return nil
		}
	case "deadline":
		target := c
		if child {
			target = st.Contracts[m.Child.Standalone]
		}
		if cmd.End < 0 {
			if cmd.Inclusive || cmd.End >= -2000 || cmd.End == math.MinInt64 || target.ActivationVersion == math.MaxInt64 {
				return errRenewalInvalid
			}
			if child && c.ActivationPeriod != nil {
				return errRenewalInvalid
			}
			for _, member := range st.children(c.ContractID) {
				if child && member != m {
					continue
				}
				if !child && c.Kind == "account" && st.Contracts[member.Child.Standalone].ActivationPeriod != nil {
					return errRenewalInvalid
				}
				for i := range member.Sources {
					member.Sources[i].NoUseThroughMS = 0
				}
			}
			target.RenewalDeadline = RenewalDeadline{DelayedMS: -cmd.End, ActivationVersion: target.ActivationVersion + 1, ActivationPeriod: new(target.Period)}
			return nil
		}
		end, err := target.scheduleEnd(cmd.End, cmd.Inclusive)
		if err != nil || end < 0 || target.ActivationVersion == math.MaxInt64 {
			return errRenewalInvalid
		}
		target.RenewalDeadline = RenewalDeadline{EndMS: end, ActivationVersion: target.ActivationVersion + 1}
		if end != 0 && end <= now {
			if child {
				m.stop(lc.Manual, true, cmd.Actor)
			} else {
				c.stop(lc.Manual, true, cmd.Actor, 0)
			}
		}
		return nil
	case "plan":
		if child || cmd.Policy == nil || !cmd.Policy.valid(c.Spent) {
			return errRenewalInvalid
		}
		c.RenewalPolicy = *cmd.Policy
	case "limit":
		if cmd.Policy == nil || cmd.Policy.QuotaBytes < 0 {
			return errRenewalInvalid
		}
		if child {
			c = st.Contracts[m.Child.Standalone]
		}
		c.QuotaBytes = cmd.Policy.QuotaBytes
		return nil
	case "catch-up":
		if child || cmd.Confirm == nil {
			return errRenewalInvalid
		}
	case "tick":
	case "reset", "scheduled", "correct":
		return st.reset(tx, c, m, cmd, now)
	case "group-reset":
		if m == nil {
			return errRenewalInvalid
		}
		return st.resetGroup(tx, m.Child.Group)
	case "move", "delete", "purge", "relink":
		if m == nil {
			return errRenewalInvalid
		}
		return st.move(tx, c, m, cmd, now)
	case "repair":
		if !cmd.reviewed() {
			return errRenewalInvalid
		}
		if m != nil && m.quarantined() {
			own := st.Contracts[m.Child.Standalone]
			if child && own.ActivationPeriod != nil && c.ActivationPeriod != nil {
				return database.ErrLifecycleConflict
			}
			var conflict bool
			if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM usage_cursor WHERE client_id=? AND json_extract(receipt,'$.Conflict')=1)", m.ClientID).Scan(&conflict).Error; err != nil {
				return err
			}
			if conflict {
				if cmd.Window != m.Window {
					return database.ErrLifecycleConflict
				}
				// Reviewed reconciliation resumes at the last good cursor.
				// Do not change the digest, counters or any earned history.
				if err := tx.Exec("UPDATE usage_cursor SET receipt=json_set(receipt,'$.Conflict',json('false')) WHERE client_id=? AND json_extract(receipt,'$.Conflict')=1", m.ClientID).Error; err != nil {
					return err
				}
			}
			m.stop(lc.MigrationLegacy, false, cmd.Actor)
			if child {
				m.stop(lc.Manual, true, cmd.Actor)
			} else {
				c.stop(lc.Manual, true, cmd.Actor, 0)
			}
		} else if c.quarantined() && !child {
			c.stop(lc.MigrationLegacy, false, cmd.Actor, 0)
			c.stop(lc.Manual, true, cmd.Actor, 0)
		} else {
			return errRenewalInvalid
		}
		return nil
	case "disable-node", "enable-node":
		found := false
		if m == nil {
			return errRenewalInvalid
		}
		for _, in := range st.Inbounds {
			if in.Target != cmd.Target || in.Node == 0 {
				continue
			}
			if in.EnableEpoch != cmd.EnableEpoch {
				return database.ErrLifecycleConflict
			}
			found = found || m.hosted(in.ID)
			if disabled := cmd.Action == "disable-node"; in.Disabled != disabled {
				if in.EnableEpoch == math.MaxInt64 {
					return errRenewalInvalid
				}
				in.Disabled = disabled
				in.EnableEpoch++
			}
		}
		if !found {
			return errRenewalInvalid
		}
		return nil
	default:
		return errRenewalInvalid
	}
	return st.purchase(tx, c, cmd, now, out)
}

func (cmd RenewalCommand) reviewed() bool {
	return lc.ValidID(cmd.Reason) && lc.ValidID(cmd.Evidence)
}

var errSourceConflict = errors.New("conflicting or unissued renewal source")
