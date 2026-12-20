package service

import (
	"math"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

type contribution struct {
	ClientID                                                                       string
	Window, Membership, BindBaselineUp, BindBaselineDown, RetainedUp, RetainedDown int64
	Bound                                                                          bool
}

func (st *shadowState) parentUsage(tx *gorm.DB, c *RenewalContract) (RenewalBytes, error) {
	var rows []contribution
	var total RenewalBytes
	err := tx.Table("lifecycle_account_contribution").Where("parent_contract_id=? AND parent_period=? AND parent_reset_generation=?", c.ContractID, c.Period, c.ParentResetGeneration).Find(&rows).Error
	if err != nil {
		return total, err
	}
	for _, r := range rows {
		total, err = total.plus(RenewalBytes{r.RetainedUp, r.RetainedDown})
		if err != nil {
			return total, err
		}
		if r.Bound {
			m := st.member(r.ClientID)
			if m == nil || m.ContractID != c.ContractID || m.Membership != r.Membership || m.Window != r.Window || m.Deleted {
				return total, errRenewalInvalid
			}
			total, err = total.plus(m.Child.Live.minus(RenewalBytes{r.BindBaselineUp, r.BindBaselineDown}))
			if err != nil {
				return total, err
			}
		}
	}
	return total, nil
}

func (st *shadowState) bindContribution(tx *gorm.DB, m *RenewalMember) error {
	c := st.Contracts[m.ContractID]
	if c.Kind != "account" {
		return nil
	}
	return tx.Exec(`INSERT INTO lifecycle_account_contribution VALUES(?,?,?,?,?,?,?,0,0,?,1)
 ON CONFLICT(parent_contract_id,parent_period,parent_reset_generation,client_id,window) DO UPDATE SET
 bind_baseline_up=excluded.bind_baseline_up,bind_baseline_down=excluded.bind_baseline_down,membership=excluded.membership,bound=1`,
		c.ContractID, c.Period, c.ParentResetGeneration, m.ClientID, m.Window, m.Child.Live.Up, m.Child.Live.Down, m.Membership).Error
}

func freezeContribution(tx *gorm.DB, c *RenewalContract, m *RenewalMember) error {
	if c.Kind != "account" {
		return nil
	}
	result := tx.Exec(`UPDATE lifecycle_account_contribution SET retained_up=retained_up+(?-bind_baseline_up),
 retained_down=retained_down+(?-bind_baseline_down),bind_baseline_up=0,bind_baseline_down=0,bound=0
 WHERE parent_contract_id=? AND parent_period=? AND parent_reset_generation=? AND client_id=? AND window=? AND membership=? AND bound=1 AND bind_baseline_up<=? AND bind_baseline_down<=?`,
		m.Child.Live.Up, m.Child.Live.Down, c.ContractID, c.Period, c.ParentResetGeneration, m.ClientID, m.Window, m.Membership, m.Child.Live.Up, m.Child.Live.Down)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return errRenewalInvalid
	}
	return nil
}

func canOpen(tx *gorm.DB, ms []*RenewalMember, boundary int64) (bool, error) {
	for _, m := range ms {
		if boundary > 0 && m.Child.CoveredThrough >= boundary {
			continue
		}
		if m.Window == math.MaxInt64 || m.Child.Barrier || m.quarantined() {
			return false, nil
		}
		var full bool
		if err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM usage_cursor WHERE client_id=? AND final=0 GROUP BY source_id HAVING count(*)>=32)`, m.ClientID).Scan(&full).Error; err != nil {
			return false, err
		}
		if full {
			return false, nil
		}
	}
	return true, nil
}

func carryBoundWindow(tx *gorm.DB, m *RenewalMember, old, current *RenewalContract) error {
	// The winning window may have opened before this binding. Preserve its
	// baseline before freezing the old key, leaving detached earnings behind.
	result := tx.Exec(`INSERT INTO lifecycle_account_contribution
 (parent_contract_id,parent_period,parent_reset_generation,client_id,window,
 bind_baseline_up,bind_baseline_down,retained_up,retained_down,membership,bound)
 SELECT parent_contract_id,?,?,client_id,window,bind_baseline_up,bind_baseline_down,0,0,membership,1
 FROM lifecycle_account_contribution WHERE parent_contract_id=? AND parent_period=? AND parent_reset_generation=?
 AND client_id=? AND window=? AND membership=? AND bound=1`,
		current.Period, current.ParentResetGeneration, old.ContractID, old.Period, old.ParentResetGeneration, m.ClientID, m.Window, m.Membership)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return errRenewalInvalid
	}
	if err := freezeContribution(tx, old, m); err != nil {
		return err
	}
	return tx.Exec(`UPDATE usage_cursor SET receipt=json_set(receipt,'$.Period',?,'$.Generation',?)
 WHERE client_id=? AND window=? AND membership=? AND closed=0`,
		current.Period, current.ParentResetGeneration, m.ClientID, m.Window, m.Membership).Error
}

func (st *shadowState) open(tx *gorm.DB, m *RenewalMember, old *RenewalContract, cmd RenewalCommand, boundary int64, replacement RenewalBytes) error {
	if boundary > 0 && boundary <= m.Child.CoveredThrough {
		if err := tx.Exec("UPDATE scheduled_open SET causes=json_insert(causes,'$[#]',?) WHERE client_id=? AND boundary_ms=? AND NOT EXISTS(SELECT 1 FROM json_each(causes) WHERE value=?)", cmd.Action, m.ClientID, boundary, cmd.Action).Error; err != nil {
			return err
		}
		current := st.Contracts[m.ContractID]
		if old.Kind == "account" && (old.Period != current.Period || old.ParentResetGeneration != current.ParentResetGeneration) {
			return carryBoundWindow(tx, m, old, current)
		}
		return nil
	}
	if err := freezeContribution(tx, old, m); err != nil {
		return err
	}
	if err := adjustGroupBaselinesForRemovedTraffic(tx, []string{m.Child.Email}); err != nil {
		return err
	}
	if err := tx.Exec(`UPDATE usage_cursor SET closed=1,receipt=json_set(receipt,'$.GroupEpoch',?) WHERE client_id=? AND window=? AND closed=0`, m.Child.GroupEpoch, m.ClientID, m.Window).Error; err != nil {
		return err
	}
	m.Window++
	m.Child.Live = replacement
	if replacement != (RenewalBytes{}) && m.Child.Group != "" {
		if err := applyGroupBaselineShift(tx, map[string]*groupCounters{m.Child.Group: {up: replacement.Up, down: replacement.Down}}, 1); err != nil {
			return err
		}
	}
	if boundary > 0 {
		m.Child.CoveredThrough = boundary
		if err := tx.Exec("INSERT INTO scheduled_open VALUES(?,?,?,?,json_array(?))", m.ClientID, boundary, m.Window, cmd.ID, cmd.Action).Error; err != nil {
			return err
		}
		if err := tx.Exec("DELETE FROM scheduled_open WHERE client_id=? AND boundary_ms<?", m.ClientID, boundary-48*3600000).Error; err != nil {
			return err
		}
	}
	if err := st.bindContribution(tx, m); err != nil {
		return err
	}
	return st.seedWindow(tx, m)
}

func (st *shadowState) reset(tx *gorm.DB, c *RenewalContract, m *RenewalMember, cmd RenewalCommand, now int64) error {
	ms := st.children(c.ContractID)
	if m != nil {
		ms = []*RenewalMember{m}
	}
	var boundary int64
	var replacement RenewalBytes
	if cmd.Action == "scheduled" {
		if cmd.Boundary <= 0 || cmd.Boundary > now {
			return errRenewalInvalid
		}
		boundary = cmd.Boundary
		if cmd.Target != "" {
			in := st.Inbounds[cmd.Target]
			if in == nil || m == nil || !m.hosted(in.ID) {
				return errRenewalInvalid
			}
			if in.Config.PreserveClientTraffic {
				return nil
			}
		}
	}
	if cmd.Action == "correct" {
		if m == nil || !cmd.reviewed() || cmd.Window != m.Window || !cmd.Replacement.valid() {
			return errRenewalInvalid
		}
		if err := requireFinal(tx, m); err != nil {
			return err
		}
		replacement = cmd.Replacement
	}
	parentReset := m == nil && c.Kind == "account"
	if parentReset && boundary > 0 {
		// A child opening says nothing about the parent's retained charges.
		claim := tx.Exec(`INSERT INTO shadow_parent_reset(contract_id,covered_through) VALUES(?,?)
 ON CONFLICT(contract_id) DO UPDATE SET covered_through=excluded.covered_through
 WHERE shadow_parent_reset.covered_through<excluded.covered_through`, c.ContractID, boundary)
		if claim.Error != nil || claim.RowsAffected == 0 {
			return claim.Error
		}
	}
	if ok, err := canOpen(tx, ms, boundary); err != nil {
		return err
	} else if !ok {
		return database.ErrLifecycleConflict
	}
	old := *c
	if parentReset {
		if c.ParentResetGeneration == math.MaxInt64 {
			return errRenewalInvalid
		}
		c.ParentResetGeneration++
	}
	for _, member := range ms {
		if err := st.open(tx, member, &old, cmd, boundary, replacement); err != nil {
			return err
		}
	}
	return nil
}

func (st *shadowState) resetGroup(tx *gorm.DB, name string) error {
	if name == "" {
		return errRenewalInvalid
	}
	var total RenewalBytes
	for _, m := range st.Members {
		if m.Child.Group != name || m.Deleted {
			continue
		}
		if m.Child.GroupEpoch == math.MaxInt64 {
			return errRenewalInvalid
		}
		m.Child.GroupEpoch++
		var err error
		total, err = total.plus(m.Child.Live)
		if err != nil {
			return err
		}
	}
	return tx.Exec(`INSERT INTO client_groups(name,reset_up,reset_down) VALUES(?,?,?) ON CONFLICT(name) DO UPDATE SET reset_up=excluded.reset_up,reset_down=excluded.reset_down`, name, total.Up, total.Down).Error
}

func requireFinal(tx *gorm.DB, m *RenewalMember) error {
	var pending bool
	if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM usage_cursor WHERE client_id=? AND final=0)", m.ClientID).Scan(&pending).Error; err != nil {
		return err
	}
	if pending {
		return database.ErrLifecycleConflict
	}
	return nil
}

func (st *shadowState) move(tx *gorm.DB, c *RenewalContract, m *RenewalMember, cmd RenewalCommand, now int64) error {
	own := st.Contracts[m.Child.Standalone]
	dest := st.Contracts[cmd.Destination]
	// Check on both sides of the drain. V1 has only one activation tuple.
	if (cmd.Action == "move" || cmd.Action == "relink") && dest != nil && dest != own && own.ActivationPeriod != nil && dest.ActivationPeriod != nil {
		return database.ErrLifecycleConflict
	}
	if cmd.Action == "purge" {
		terminal := c.Mode == "none" && len(c.Stops) == 1 || c.Mode != "none" && c.Cap > 0 && c.Cap == c.Spent && len(c.Stops) == 2 && hasStop(c.Stops, lc.CapExhausted)
		if !terminal || c != own || !hasStop(c.Stops, lc.Expiry) || c.EndMS <= 0 || c.EndMS > now || len(m.Stops) != 0 || m.Child.Barrier || !cmd.reviewed() {
			return database.ErrLifecycleConflict
		}
	} else if !m.Child.Barrier {
		m.Child.Barrier = true
		return nil
	}
	// Replay requires reviewed proof of the withdrawal and completed drain.
	if !cmd.reviewed() {
		return database.ErrLifecycleConflict
	}
	if err := requireFinal(tx, m); err != nil {
		return err
	}
	for _, src := range m.Sources {
		for _, link := range src.Links {
			var acknowledged bool
			if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM desired_inbound WHERE inbound_id=? AND target_id=? AND ack_generation=generation AND digest=ack_digest)", link.InboundID, src.ID).Scan(&acknowledged).Error; err != nil {
				return err
			}
			if !acknowledged {
				return database.ErrLifecycleConflict
			}
		}
	}
	if err := freezeContribution(tx, c, m); err != nil {
		return err
	}
	if err := tx.Exec("UPDATE lifecycle_binding SET closed=1 WHERE client_id=? AND membership=?", m.ClientID, m.Membership).Error; err != nil {
		return err
	}
	if err := tx.Exec("UPDATE usage_cursor SET closed=1 WHERE client_id=? AND membership=? AND closed=0", m.ClientID, m.Membership).Error; err != nil {
		return err
	}
	m.Child.Barrier = false
	if cmd.Action == "delete" || cmd.Action == "purge" {
		if err := adjustGroupBaselinesForRemovedTraffic(tx, []string{m.Child.Email}); err != nil {
			return err
		}
		own.Deleted = true
		m.Deleted = true
		m.ClientRowID = nil
		return nil
	}
	if dest == nil || dest.Deleted || dest.quarantined() || dest.Revision != cmd.DestinationRevision || dest != own && dest.Kind != "account" || m.Membership == math.MaxInt64 {
		return database.ErrLifecycleConflict
	}
	if cmd.Action == "relink" && dest != c || cmd.Action == "move" && dest == c {
		return errRenewalInvalid
	}
	if c == own && dest != own {
		m.stop(lc.Manual, hasStop(own.Stops, lc.Manual), cmd.Actor)
		own.Stops = []RenewalStop{}
	}
	if dest == own && dest != c {
		own.stop(lc.Manual, true, cmd.Actor, 0)
		m.Stops = []RenewalStop{}
	}
	m.ContractID = dest.ContractID
	m.Membership++
	m.Sources = cmd.Sources
	if len(m.Sources) == 0 {
		m.Sources = []RenewalSource{}
		if dest == own {
			own.stop(lc.Manual, true, cmd.Actor, 0)
		} else {
			m.stop(lc.Manual, true, cmd.Actor)
		}
	}
	if err := st.bindSources(tx, m, now); err != nil {
		return err
	}
	return st.bindContribution(tx, m)
}

func (st *shadowState) projectClient(tx *gorm.DB, m *RenewalMember) error {
	email := m.Child.Email
	if m.Deleted {
		if err := tx.Where("email=?", email).Delete(&model.ClientRecord{}).Error; err != nil {
			return err
		}
		return tx.Exec("DELETE FROM client_traffics WHERE email=?", email).Error
	}
	c := st.Contracts[m.Child.Standalone]
	enabled := st.allow(m)
	interval, month, week := c.schedule()
	if err := tx.Exec(`UPDATE clients SET enable=?,expiry_time=?,total_gb=?,reset=?,reset_day=?,reset_weekday=?,reset_max=? WHERE email=?`, enabled, c.EndMS-c.DelayedMS, c.QuotaBytes, interval, month, week, c.Cap, email).Error; err != nil {
		return err
	}
	return tx.Exec(`UPDATE client_traffics SET enable=?,expiry_time=?,total=?,reset=?,reset_day=?,reset_weekday=?,reset_max=?,reset_count=?,up=?,down=?,quota_revision=?,last_online=? WHERE email=?`, enabled, c.EndMS-c.DelayedMS, c.QuotaBytes, interval, month, week, c.Cap, c.Spent, m.Child.Live.Up, m.Child.Live.Down, m.Window, m.Child.LastOnline, email).Error
}

func (c *RenewalContract) schedule() (int, int, int) {
	switch c.Mode {
	case "interval":
		return c.Value, 0, 0
	case "week":
		return 0, 0, c.Value
	case "month":
		return 0, c.Value, 0
	}
	return 0, 0, 0
}
