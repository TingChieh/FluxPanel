package service

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strconv"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

type sourceEvidence struct {
	Email, Group, Parent                             string
	GroupEpoch, Period, Generation, Node, EnrolledMS int64
	Conflict                                         bool
}

type renewalCursor struct {
	ClientID, SourceID, StreamID, OriginID, EnrollmentID, Digest string
	Window, Membership, Seq, Up, Down                            int64
	Closed, Final                                                bool
	Receipt                                                      sourceEvidence `gorm:"serializer:json"`
}

func (st *shadowState) bindSources(tx *gorm.DB, m *RenewalMember, now int64) error {
	seen := map[string]bool{}
	for _, source := range m.Sources {
		if seen[source.ID] || !lc.ValidID(source.ID) || !lc.ValidID(source.Stream) || !lc.ValidID(source.Enrollment) || len(source.Links) == 0 || source.EnrolledMS <= 0 || source.EnrolledMS > now || source.NoUseThroughMS > now || source.NoUseThroughMS < 0 {
			return errRenewalInvalid
		}
		seen[source.ID] = true
		var reused bool
		if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM lifecycle_binding WHERE client_id=? AND source_id=? AND stream_id=?)", m.ClientID, source.ID, source.Stream).Scan(&reused).Error; err != nil {
			return err
		}
		if reused {
			return errSourceConflict
		}
		for _, l := range source.Links {
			in := st.Inbounds[l.InboundID]
			if in == nil || in.Target != source.ID || in.Node != 0 && st.Contracts[m.ContractID].Role == "local" {
				return errRenewalInvalid
			}
			if _, err := st.projectSettings(m, l); err != nil {
				m.stop(lc.MigrationLegacy, true, "invalid-settings")
			}
			if err := tx.Exec("INSERT INTO lifecycle_binding VALUES(?,?,?,?,?,?,?,?,0)", m.ClientID, m.Membership, m.ContractID, source.ID, source.Stream, in.ID, m.Child.Email, l.Landing).Error; err != nil {
				return err
			}
		}
	}
	return st.seedWindow(tx, m)
}

func (st *shadowState) seedWindow(tx *gorm.DB, m *RenewalMember) error {
	c := st.Contracts[m.ContractID]
	for _, src := range m.Sources {
		evidence := sourceEvidence{Email: m.Child.Email, Group: m.Child.Group, GroupEpoch: m.Child.GroupEpoch, Node: st.Inbounds[src.Links[0].InboundID].Node, EnrolledMS: src.EnrolledMS}
		if c.Kind == "account" {
			evidence.Parent, evidence.Period, evidence.Generation = c.ContractID, c.Period, c.ParentResetGeneration
		}
		raw, err := json.Marshal(evidence)
		if err != nil {
			return err
		}
		if err = tx.Exec("INSERT INTO usage_cursor VALUES(?,?,?,?,?,?,?,0,0,0,0,0,0,0,?,'')", m.ClientID, src.ID, src.Stream, m.Window, src.ID, src.Enrollment, m.Membership, string(raw)).Error; err != nil {
			return err
		}
	}
	return nil
}

// SourceProof comes from the simulated authenticated channel, independently
// of the report. A local collector also carries its ordered sample fence.
type SourceProof struct {
	Peer                   lc.LifecyclePeer
	Enrollment             string
	CollectorEpoch, Sample int64
}

func (s *RenewalShadow) Settle(now int64, proof SourceProof, raw []byte) ([]lc.LifecycleReceipt, error) {
	var snap lc.LifecycleSnapshot
	if err := lc.Decode(raw, &snap); err != nil {
		return nil, err
	}
	if snap.LifecyclePeer != proof.Peer || snap.AuthorityID != s.authority || snap.Epoch != decimal(s.epoch) || now <= 0 || unsigned(snap.ReplyMS) > now || len(snap.Usage) == 0 {
		return nil, errSourceConflict
	}
	var receipts []lc.LifecycleReceipt
	var conflict bool
	err := s.db.Transaction(func(tx *gorm.DB) error {
		st, err := s.load(tx)
		if err != nil {
			return err
		}
		before, err := s.load(tx)
		if err != nil {
			return err
		}
		var checkpoint int64
		if err = tx.Raw("SELECT CAST(checkpoint AS INTEGER) FROM cutover_unit WHERE unit_id='replay'").Scan(&checkpoint).Error; err != nil {
			return err
		}
		var origin *RenewalInbound
		for _, in := range st.Inbounds {
			if in.Target == snap.TargetID && in.Boot == snap.BootID {
				origin = in
				break
			}
		}
		if origin == nil {
			return errSourceConflict
		}
		if origin.Node == 0 {
			if err = checkSample(tx, proof, raw); err != nil {
				return err
			}
		}
		affected := map[string]bool{}
		for _, u := range snap.Usage {
			m := st.member(u.ClientID)
			if m == nil {
				return errSourceConflict
			}
			if now < checkpoint && !m.Deleted {
				st.Contracts[m.ContractID].stop(lc.MigrationLegacy, true, "clock-regression", 0)
			}
			r, e := st.settleUsage(tx, m, u, proof)
			if errors.Is(e, errSourceConflict) && !m.Deleted {
				m.stop(lc.MigrationLegacy, true, "source-conflict")
				conflict = true
			} else if e != nil {
				return e
			} else {
				receipts = append(receipts, r)
			}
			if !reflect.DeepEqual(st.Contracts[m.Child.Standalone], before.Contracts[m.Child.Standalone]) || !reflect.DeepEqual(m, before.member(m.ClientID)) || !reflect.DeepEqual(st.Contracts[m.ContractID], before.Contracts[m.ContractID]) {
				affected[m.ContractID] = true
			}
		}
		for id := range affected {
			if err = st.evaluate(tx, max(now, checkpoint), "usage", id); err != nil {
				return err
			}
		}
		if err = st.persist(tx, before, false); err != nil {
			return err
		}
		for id := range affected {
			c := st.Contracts[id]
			if c.Deleted {
				continue
			}
			changed := c.Revision != before.Contracts[id].Revision
			for _, m := range st.children(id) {
				if m.MemberRevision != before.member(m.ClientID).MemberRevision {
					changed = true
				}
			}
			if !changed {
				continue
			}
			if now > checkpoint {
				if err = tx.Exec("UPDATE cutover_unit SET checkpoint=? WHERE unit_id='replay'", decimal(now)).Error; err != nil {
					return err
				}
				checkpoint = now
			}
			j := database.LifecycleCommand{AuthorityID: s.authority, Epoch: s.epoch, ContractID: id, CommandID: uuid.NewString(), Actor: "usage", ExpectedRevision: before.Contracts[id].Revision, Request: json.RawMessage(`{"mask":["usage"]}`)}
			if err = journalDecision(tx, j, now, before, st, RenewalResult{Revision: c.Revision, Period: c.Period, Spent: c.Spent, End: c.EndMS}, RenewalCommand{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if conflict {
		return nil, errSourceConflict
	}
	return receipts, nil
}

func checkSample(tx *gorm.DB, p SourceProof, raw []byte) error {
	if p.CollectorEpoch <= 0 || p.Sample <= 0 {
		return errSourceConflict
	}
	var old struct {
		Seq    int64
		Digest string
	}
	if err := tx.Raw("SELECT seq,digest FROM sample_fence WHERE source_id=? AND collector_epoch=?", p.Peer.TargetID, p.CollectorEpoch).Scan(&old).Error; err != nil {
		return err
	}
	digest := wirecodec.Sha256Hex(raw)
	if p.Sample == old.Seq && old.Digest == digest {
		return nil
	}
	if p.Sample != old.Seq+1 {
		return errSourceConflict
	}
	return tx.Exec(`INSERT INTO sample_fence VALUES(?,?,?,?) ON CONFLICT(source_id,collector_epoch) DO UPDATE SET seq=excluded.seq,digest=excluded.digest`, p.Peer.TargetID, p.CollectorEpoch, p.Sample, digest).Error
}

// Phase 1 Decode has already rejected non-canonical and overflowing integers.
func unsigned(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }

func (st *shadowState) settleUsage(tx *gorm.DB, m *RenewalMember, u lc.LifecycleUsage, p SourceProof) (lc.LifecycleReceipt, error) {
	key := []any{m.ClientID, u.SourceID, u.StreamID, unsigned(u.Window)}
	const predicate = "client_id=? AND source_id=? AND stream_id=? AND window=?"
	var cur renewalCursor
	q := tx.Table("usage_cursor").Where(predicate, key...).Find(&cur)
	r := lc.LifecycleReceipt{ClientID: m.ClientID, SourceID: u.SourceID, StreamID: u.StreamID, Window: u.Window, Seq: decimal(cur.Seq)}
	if q.Error != nil {
		return r, q.Error
	}
	if q.RowsAffected == 0 {
		for _, src := range m.Sources {
			if src.ID == p.Peer.TargetID && src.Enrollment == p.Enrollment {
				return r, errSourceConflict
			}
		}
		return r, database.ErrLifecycleConflict
	}
	if cur.OriginID != p.Peer.TargetID || cur.EnrollmentID != p.Enrollment || cur.Membership != unsigned(u.Membership) {
		return r, database.ErrLifecycleConflict
	}
	raw, err := json.Marshal(u)
	if err != nil {
		return r, err
	}
	digest := wirecodec.Sha256Hex(raw)
	if unsigned(u.Seq) < cur.Seq || unsigned(u.Seq) == cur.Seq && cur.Digest == digest {
		return r, nil
	}
	if cur.Receipt.Conflict {
		return r, errSourceConflict
	}
	if unsigned(u.Seq) == cur.Seq || cur.Final || unsigned(u.CollectedMS) < cur.Receipt.EnrolledMS || u.CheckBase(r, decimal(cur.Membership), cur.Up, cur.Down) != nil {
		if err = tx.Exec("UPDATE usage_cursor SET receipt=json_set(receipt,'$.Conflict',json('true')) WHERE "+predicate, key...).Error; err != nil {
			return r, err
		}
		return r, errSourceConflict
	}
	for _, h := range u.Hours {
		if *h.InboundID == "" {
			continue
		}
		var valid bool
		if err = tx.Raw(`SELECT EXISTS(SELECT 1 FROM lifecycle_binding WHERE client_id=? AND membership=? AND source_id=? AND stream_id=? AND inbound_id=? AND landing_tag=? AND email=?)`, m.ClientID, cur.Membership, u.SourceID, u.StreamID, *h.InboundID, h.LandingTag, cur.Receipt.Email).Scan(&valid).Error; err != nil {
			return r, err
		}
		if !valid {
			return r, errSourceConflict
		}
	}
	delta := RenewalBytes{unsigned(u.Up) - cur.Up, unsigned(u.Down) - cur.Down}
	if !delta.valid() {
		return r, errSourceConflict
	}
	if !m.Deleted && cur.Membership == m.Membership {
		if err = st.activate(m, u, cur, delta); err != nil {
			return r, err
		}
	}
	m.Child.Lifetime, err = m.Child.Lifetime.plus(delta)
	if err != nil {
		return r, err
	}
	if delta != (RenewalBytes{}) {
		m.Child.LastOnline = max(m.Child.LastOnline, unsigned(u.CollectedMS))
	}
	if !cur.Closed && !m.Deleted && cur.Window == m.Window && cur.Membership == m.Membership {
		m.Child.Live, err = m.Child.Live.plus(delta)
	} else {
		err = st.late(tx, m, cur, delta)
	}
	if err != nil {
		return r, err
	}
	for _, h := range u.Hours {
		if err = bookHour(tx, cur, h, unsigned(u.Seq)); err != nil {
			return r, err
		}
	}
	r.Seq = u.Seq
	return r, tx.Exec(`UPDATE usage_cursor SET seq=?,up=?,down=?,digest=?,final=? WHERE `+predicate, unsigned(u.Seq), unsigned(u.Up), unsigned(u.Down), digest, u.Final, key[0], key[1], key[2], key[3]).Error
}

func (st *shadowState) activate(m *RenewalMember, u lc.LifecycleUsage, cur renewalCursor, delta RenewalBytes) error {
	c := st.Contracts[m.ContractID]
	period := c.Period
	if c.ActivationPeriod == nil {
		c = st.Contracts[m.Child.Standalone]
	}
	if c.ActivationPeriod == nil {
		return nil
	}
	if u.ActivationPeriod == nil || unsigned(*u.ActivationPeriod) != period || unsigned(u.ActivationVersion) != c.ActivationVersion {
		if cur.Closed {
			return nil
		}
		return errSourceConflict
	}
	first, watermark := unsigned(u.FirstUseMS), unsigned(u.NoUseThroughMS)
	for i := range m.Sources {
		src := &m.Sources[i]
		if src.ID != u.SourceID {
			continue
		}
		if first == 0 && delta != (RenewalBytes{}) || first != 0 && (first < src.EnrolledMS || first <= src.NoUseThroughMS) {
			return errSourceConflict
		}
		src.NoUseThroughMS = max(src.NoUseThroughMS, watermark)
	}
	if first == 0 || c.FirstUseMS != 0 && first >= c.FirstUseMS {
		return nil
	}
	delay := c.DelayedMS
	if c.FirstUseMS > 0 {
		delay = c.EndMS - c.FirstUseMS
	}
	if first > math.MaxInt64-delay {
		return errSourceConflict
	}
	c.FirstUseMS, c.EndMS, c.DelayedMS = first, first+delay, 0
	return nil
}

func (st *shadowState) late(tx *gorm.DB, m *RenewalMember, cur renewalCursor, d RenewalBytes) error {
	e := cur.Receipt
	if e.Group != "" && e.GroupEpoch == m.Child.GroupEpoch {
		if err := applyGroupBaselineShift(tx, map[string]*groupCounters{e.Group: {up: d.Up, down: d.Down}}, -1); err != nil {
			return err
		}
	}
	if c := st.Contracts[e.Parent]; c != nil && c.Period == e.Period && c.ParentResetGeneration == e.Generation {
		return tx.Exec(`UPDATE lifecycle_account_contribution SET retained_up=retained_up+?,retained_down=retained_down+?
 WHERE parent_contract_id=? AND parent_period=? AND parent_reset_generation=? AND client_id=? AND window=? AND bound=0`, d.Up, d.Down, e.Parent, e.Period, e.Generation, m.ClientID, cur.Window).Error
	}
	return nil
}

func bookHour(tx *gorm.DB, c renewalCursor, h lc.LifecycleHour, seq int64) error {
	start, up, down := unsigned(h.StartMS), unsigned(h.Up), unsigned(h.Down)
	if err := tx.Exec(`INSERT INTO usage_hour VALUES(?,?,?,?,0,?,?,?,?,?,?)
 ON CONFLICT(client_id,source_id,stream_id,window,batch,start_ms,inbound_id,landing_tag) DO UPDATE SET
 up=usage_hour.up+excluded.up,down=usage_hour.down+excluded.down,seq=excluded.seq WHERE usage_hour.seq<excluded.seq`,
		c.ClientID, c.SourceID, c.StreamID, c.Window, start, *h.InboundID, h.LandingTag, up, down, seq).Error; err != nil {
		return err
	}
	return tx.Exec(`INSERT INTO usage_pending VALUES(?,?,?,?,?,?) ON CONFLICT(start_ms,origin_node,email,landing_tag)
 DO UPDATE SET up=usage_pending.up+excluded.up,down=usage_pending.down+excluded.down`, start, c.Receipt.Node, c.Receipt.Email, h.LandingTag, up, down).Error
}

// Flush is driven by the replay clock. The shadow never writes the live ledger.
func (s *RenewalShadow) Flush() error {
	return s.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`INSERT INTO traffic_hourlies(hour_bucket,node_id,email,landing_tag,up,down)
 SELECT start_ms/1000,origin_node,email,landing_tag,up,down FROM usage_pending WHERE true
 ON CONFLICT(hour_bucket,node_id,email,landing_tag) DO UPDATE SET up=traffic_hourlies.up+excluded.up,down=traffic_hourlies.down+excluded.down`).Error; err != nil {
			return err
		}
		return tx.Exec("DELETE FROM usage_pending").Error
	})
}
