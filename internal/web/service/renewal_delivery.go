package service

import (
	"cmp"
	"encoding/json"
	"math"
	"slices"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

func (m *RenewalMember) hosted(id string) bool {
	for _, s := range m.Sources {
		for _, l := range s.Links {
			if l.InboundID == id {
				return true
			}
		}
	}
	return false
}

func (st *shadowState) allow(m *RenewalMember) bool {
	c := st.Contracts[m.ContractID]
	return !m.Deleted && !c.Deleted && !m.Child.Barrier && len(m.Sources) > 0 && len(m.Stops) == 0 && len(c.Stops) == 0
}

func dptr(v *int64) *string {
	if v == nil {
		return nil
	}
	return new(decimal(*v))
}

func (st *shadowState) projectMember(m *RenewalMember) lc.LifecycleMember {
	c := st.Contracts[m.ContractID]
	p := lc.LifecycleMember{
		ClientID: m.ClientID, Email: m.Child.Email, Membership: decimal(m.Membership), ContractID: c.ContractID, Kind: c.Kind, Owner: "master",
		Revision: decimal(c.Revision), MemberRevision: decimal(m.MemberRevision), Period: decimal(c.Period), Window: decimal(m.Window),
		EndMS: decimal(c.EndMS), DelayedMS: decimal(c.DelayedMS), ActivationPeriod: dptr(c.ActivationPeriod), ActivationVersion: decimal(c.ActivationVersion),
		Armed: c.Armed, Policy: lc.LifecyclePolicy{Mode: c.Mode, Value: c.Value, Zone: c.Zone, Cap: decimal(c.Cap), Spent: decimal(c.Spent), QuotaBytes: decimal(c.QuotaBytes)},
		Allow: st.allow(m), Stops: []lc.LifecycleStop{},
	}
	if c.Kind == "account" {
		own := st.Contracts[m.Child.Standalone]
		activation := dptr(own.ActivationPeriod)
		if activation != nil {
			activation = new(p.Period)
		}
		p.Child = &lc.LifecycleChild{EndMS: decimal(own.EndMS), DelayedMS: decimal(own.DelayedMS), ActivationPeriod: activation, ActivationVersion: decimal(own.ActivationVersion), QuotaBytes: decimal(own.QuotaBytes), Spent: decimal(own.Spent)}
	}
	for _, set := range [][]RenewalStop{c.Stops, m.Stops} {
		for _, s := range set {
			v := lc.LifecycleStop{Reason: s.Reason, Scope: s.Scope, Since: decimal(s.Since)}
			if s.Window != nil {
				v.Window = decimal(*s.Window)
			}
			if s.Period != nil {
				v.Period = decimal(*s.Period)
			}
			p.Stops = append(p.Stops, v)
		}
	}
	slices.SortFunc(p.Stops, func(a, b lc.LifecycleStop) int {
		return cmp.Or(cmp.Compare(a.Scope, b.Scope), cmp.Compare(a.Reason, b.Reason))
	})
	return p
}

func (st *shadowState) projectSettings(m *RenewalMember, link RenewalLink) (map[string]json.RawMessage, error) {
	var client map[string]json.RawMessage
	if json.Unmarshal(link.Settings, &client) != nil || client == nil || lc.HasReservedJSON(link.Settings) {
		return nil, errRenewalInvalid
	}
	own := st.Contracts[m.Child.Standalone]
	interval, month, week := own.schedule()
	for key, value := range map[string]any{"email": m.Child.Email, "enable": st.allow(m), "expiryTime": own.EndMS - own.DelayedMS, "totalGB": own.QuotaBytes, "reset": interval, "resetDay": month, "resetWeekday": week, "resetMax": own.Cap} {
		raw, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		client[key] = raw
	}
	return client, nil
}

type RenewalDelivery struct {
	TargetID, InboundID, Digest string
	Generation, AckGeneration   int64
	Content                     []byte
}

func (st *shadowState) publish(tx *gorm.DB, in *RenewalInbound) error {
	var previous RenewalDelivery
	if err := tx.Table("desired_inbound").Where("target_id=? AND inbound_id=?", in.Target, in.ID).Find(&previous).Error; err != nil {
		return err
	}
	if previous.Generation == math.MaxInt64 {
		return errRenewalInvalid
	}
	gen := previous.Generation + 1
	var authority string
	var epoch int64
	for _, c := range st.Contracts {
		authority, epoch = c.AuthorityID, c.Epoch
		break
	}
	cfg := lc.LifecycleConfig{
		LifecyclePeer: lc.LifecyclePeer{V: 1, AuthorityID: authority, Epoch: decimal(epoch), TargetID: in.Target, BootID: in.Boot},
		Generation:    decimal(gen), InboundID: in.ID, Operation: "replace", Enabled: in.Config.Enable && !in.Disabled, EnableEpoch: decimal(in.EnableEpoch),
		Members: []lc.LifecycleMember{}, Removed: []lc.LifecycleRemoval{}, InitialLeases: []lc.LifecycleGrant{},
	}
	var settings map[string]json.RawMessage
	if json.Unmarshal([]byte(in.Config.Settings), &settings) != nil || settings == nil {
		return errRenewalInvalid
	}
	clients := []map[string]json.RawMessage{}
	removed := map[string]string{}
	if previous.Generation > 0 {
		var last lc.LifecycleApply
		if err := json.Unmarshal(previous.Content, &last); err != nil {
			return err
		}
		for _, r := range last.Lifecycle.Removed {
			if unsigned(r.RemovedAtGeneration) > previous.AckGeneration {
				removed[r.ClientID] = r.RemovedAtGeneration
			}
		}
		for _, member := range last.Lifecycle.Members {
			removed[member.ClientID] = cfg.Generation
		}
	}
	for _, m := range st.Members {
		if !m.hosted(in.ID) {
			continue
		}
		if m.Deleted || m.Child.Barrier || m.quarantined() || st.Contracts[m.ContractID].quarantined() {
			// After the initial projection only a previously present link
			// creates a hint. Never recreate an ACKed or compacted removal.
			if previous.Generation == 0 {
				removed[m.ClientID] = cfg.Generation
			}
			continue
		}
		for _, source := range m.Sources {
			for _, link := range source.Links {
				if link.InboundID != in.ID {
					continue
				}
				client, err := st.projectSettings(m, link)
				if err != nil {
					return err
				}
				clients = append(clients, client)
				cfg.Members = append(cfg.Members, st.projectMember(m))
				delete(removed, m.ClientID)
			}
		}
	}
	for id, g := range removed {
		cfg.Removed = append(cfg.Removed, lc.LifecycleRemoval{ClientID: id, RemovedAtGeneration: g})
	}
	const maxRemovalHints = 1024
	if len(cfg.Removed) > maxRemovalHints {
		slices.SortFunc(cfg.Removed, func(a, b lc.LifecycleRemoval) int {
			return cmp.Or(cmp.Compare(unsigned(b.RemovedAtGeneration), unsigned(a.RemovedAtGeneration)), cmp.Compare(a.ClientID, b.ClientID))
		})
		cfg.Removed = cfg.Removed[:maxRemovalHints]
	}
	slices.SortFunc(cfg.Removed, func(a, b lc.LifecycleRemoval) int { return cmp.Compare(a.ClientID, b.ClientID) })
	var err error
	settings["clients"], err = json.Marshal(clients)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(settings)
	if err != nil {
		return err
	}
	a := lc.LifecycleApply{Inbound: in.Config, Lifecycle: cfg}
	a.Inbound.Enable, a.Inbound.Settings = cfg.Enabled, string(raw)
	a.Digest, err = a.ConfigDigest()
	if err != nil {
		return err
	}
	content, err := json.Marshal(a)
	if err != nil {
		return err
	}
	if err = lc.Decode(content, &lc.LifecycleApply{}); err != nil {
		return err
	}
	return tx.Exec(`INSERT INTO desired_inbound VALUES(?,?,?,?,?,0,'',0,0)
 ON CONFLICT(target_id,inbound_id) DO UPDATE SET generation=excluded.generation,content=excluded.content,digest=excluded.digest,retry_at_ms=0,retry_count=0`, in.Target, in.ID, gen, content, a.Digest).Error
}

// Pending returns copies only. The shadow never issues leases or applies
// these bytes to either the local runtime or a peer.
func (s *RenewalShadow) Pending() ([]RenewalDelivery, error) {
	var rows []RenewalDelivery
	err := s.db.Table("desired_inbound").Where("ack_generation<generation").Order("target_id,inbound_id").Find(&rows).Error
	return rows, err
}

func (s *RenewalShadow) Confirm(peer lc.LifecyclePeer, ack lc.LifecycleApplied) error {
	if ack.Runtime != "ready" && ack.Runtime != "denied" && ack.Runtime != "serving" {
		return database.ErrLifecycleConflict
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		var row RenewalDelivery
		if err := tx.Table("desired_inbound").Where("target_id=? AND inbound_id=?", peer.TargetID, ack.InboundID).Take(&row).Error; err != nil {
			return err
		}
		var a lc.LifecycleApply
		if err := json.Unmarshal(row.Content, &a); err != nil {
			return err
		}
		if peer != a.Lifecycle.LifecyclePeer || ack.Generation != decimal(row.Generation) || ack.Digest != row.Digest {
			return database.ErrLifecycleConflict
		}
		if row.Generation == row.AckGeneration {
			return nil
		}
		return tx.Exec("UPDATE desired_inbound SET ack_generation=generation,ack_digest=digest WHERE target_id=? AND inbound_id=? AND generation=? AND digest=?", peer.TargetID, ack.InboundID, row.Generation, row.Digest).Error
	})
}
