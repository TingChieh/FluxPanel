package service

import (
	"math"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
)

// Review is a private prediction. CutoffMS bounds a hypothetical remote
// lease, never an authorization, credential or runtime acknowledgement.
type RenewalReview struct {
	Contract                           RenewalContract
	Member                             RenewalMember
	ParentUsage                        RenewalBytes
	PolicyAllows, LinkEnabled, Pending bool
	CutoffMS, UsableUntilMS            int64
}

func (s *RenewalShadow) Review(now int64, client, inbound string) (RenewalReview, error) {
	var out RenewalReview
	err := s.db.Transaction(func(tx *gorm.DB) error {
		st, err := s.load(tx)
		if err != nil {
			return err
		}
		m, in := st.member(client), st.Inbounds[inbound]
		if m == nil || in == nil || !m.hosted(inbound) || now <= 0 || now > math.MaxInt64-30000 {
			return errRenewalInvalid
		}
		var checkpoint int64
		if err = tx.Raw("SELECT CAST(checkpoint AS INTEGER) FROM cutover_unit WHERE unit_id='replay'").Scan(&checkpoint).Error; err != nil {
			return err
		}
		if now < checkpoint {
			return database.ErrLifecycleConflict
		}
		c := st.Contracts[m.ContractID]
		out.Contract, out.Member = *c, *m
		if c.Kind == "account" {
			out.ParentUsage, err = st.parentUsage(tx, c)
			if err != nil {
				return err
			}
		}
		if err = tx.Raw("SELECT generation>ack_generation FROM desired_inbound WHERE inbound_id=? AND target_id=?", in.ID, in.Target).Scan(&out.Pending).Error; err != nil {
			return err
		}
		own := st.Contracts[m.Child.Standalone]
		out.PolicyAllows = st.allow(m) && (c.EndMS == 0 || now < c.EndMS) && (own.EndMS == 0 || now < own.EndMS)
		out.LinkEnabled = in.Config.Enable && !in.Disabled
		if !out.PolicyAllows || !out.LinkEnabled || in.Node == 0 {
			return nil
		}
		until := now + 30000
		for _, plan := range []*RenewalContract{c, st.Contracts[m.Child.Standalone]} {
			if plan.EndMS != 0 {
				until = min(until, plan.EndMS)
			}
			if plan.DelayedMS == 0 {
				continue
			}
			ms := []*RenewalMember{m}
			if plan.Kind == "account" {
				ms = st.children(plan.ContractID)
			}
			for _, child := range ms {
				for _, src := range child.Sources {
					watermark := max(src.EnrolledMS, src.NoUseThroughMS)
					if watermark <= math.MaxInt64-plan.DelayedMS {
						until = min(until, watermark+plan.DelayedMS)
					}
				}
			}
		}
		if until > now+2000 {
			out.CutoffMS, out.UsableUntilMS = until, until-2000
		}
		return nil
	})
	if err != nil {
		return RenewalReview{}, err
	}
	return out, nil
}
