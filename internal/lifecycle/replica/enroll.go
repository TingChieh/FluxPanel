package replica

import (
	"encoding/json"
	"fmt"
	"sync"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

var parentDeathProbe = sync.OnceValue(xray.ProbeParentDeath)

func ParentDeathProbe() error { return parentDeathProbe() }

// Enroll consumes a single-use pairing nonce and binds this boot to the peer.
// An enrolled fence whose recorded boot is stale re-binds only on a node
// restart: every lease is revoked and every inbound returns to pending, so no
// grant survives until the authority sends a full resync.
func (s *Store) Enroll(e lc.LifecycleEnroll, receiveMS, replyMS int64) (lc.LifecycleEnrollment, error) {
	if receiveMS <= 0 || replyMS < receiveMS || e.Capability != lc.Capability {
		return lc.LifecycleEnrollment{}, lc.ErrInvalid
	}
	if ParentDeathProbe() != nil {
		return lc.LifecycleEnrollment{}, lc.ErrRefused
	}
	var reply lc.LifecycleEnrollment
	err := s.db.Transaction(func(tx *gorm.DB) error {
		f, err := s.fence(tx, e.AuthorityID, e.TargetID)
		if err != nil {
			return err
		}
		if f.Protocol != lc.Capability || f.Epoch != unsigned(e.Epoch) || (f.Mode != "seeded" && f.Mode != "active") {
			return ErrNotEnrolled
		}
		switch f.PairingState {
		case "fenced":
			return ErrFenced
		case "enrolled":
			if f.BootID == s.clock.BootID() {
				if f.EnrollmentResult == nil {
					return lc.ErrConflict
				}
				if err = json.Unmarshal([]byte(*f.EnrollmentResult), &reply); err != nil {
					return err
				}
				if reply.RequestID != e.RequestID || reply.BootID != s.clock.BootID() {
					return lc.ErrConflict
				}
				return nil
			}
			if err = s.rebindBoot(tx, e); err != nil {
				return err
			}
		case "prepaired":
			if f.NonceHash == nil || !sameNonce(e.Nonce, *f.NonceHash) {
				return ErrNotEnrolled
			}
			if left := f.NonceDeadlineMS - receiveMS; left <= 0 || left > maxNonceLifeMS {
				return ErrNotEnrolled
			}
			if err = tx.Exec(`UPDATE replica_fence SET pairing_state='enrolled',nonce_hash=NULL,nonce_deadline_ms=0,boot_id=?,enrollment_result=NULL
			 WHERE authority_id=? AND target_id=? AND pairing_state='prepaired'`, s.clock.BootID(), e.AuthorityID, e.TargetID).Error; err != nil {
				return err
			}
			// The local admin could edit these rows until now, so none of them is confirmed.
			if err = tx.Exec(`UPDATE replica_inbound SET runtime_status='pending' WHERE authority_id=? AND target_id=? AND local_inbound_id IS NOT NULL`, e.AuthorityID, e.TargetID).Error; err != nil {
				return err
			}
		default:
			return ErrNotEnrolled
		}
		peer := lc.LifecyclePeer{V: 1, AuthorityID: e.AuthorityID, Epoch: e.Epoch, TargetID: e.TargetID, BootID: s.clock.BootID()}
		m := s.clock.measure(peer, receiveMS, replyMS)
		reply = lc.LifecycleEnrollment{
			LifecyclePeer: peer,
			RequestID:     e.RequestID, Capability: lc.Capability,
			MeasurementID: m.ID, ReceiveMS: decimal(m.ReceiveMS), ReplyMS: decimal(m.ReplyMS),
		}
		raw, err := marshal(reply)
		if err != nil {
			return err
		}
		return tx.Exec("UPDATE replica_fence SET enrollment_result=? WHERE authority_id=? AND target_id=?", raw, e.AuthorityID, e.TargetID).Error
	})
	if err != nil {
		return lc.LifecycleEnrollment{}, err
	}
	return reply, nil
}

// A restart keeps identity and pairing but withdraws every grant until the
// authority resynchronizes this boot.
func (s *Store) rebindBoot(tx *gorm.DB, e lc.LifecycleEnroll) error {
	if err := tx.Exec(`UPDATE replica_fence SET boot_id=?,enrollment_result=NULL WHERE authority_id=? AND target_id=? AND pairing_state='enrolled'`, s.clock.BootID(), e.AuthorityID, e.TargetID).Error; err != nil {
		return err
	}
	if err := tx.Exec(`UPDATE replica_inbound SET applied_generation=0,runtime_status='pending' WHERE authority_id=? AND target_id=?`, e.AuthorityID, e.TargetID).Error; err != nil {
		return err
	}
	return tx.Exec(`UPDATE replica_link SET cutoff_ms=0 WHERE authority_id=? AND target_id=?`, e.AuthorityID, e.TargetID).Error
}

// BootReset removes stale credentials from the restart image before the core starts.
func (s *Store) BootReset() error {
	return s.db.Transaction(func(tx *gorm.DB) error {
		if tx.Name() == "postgres" {
			if err := tx.Exec(`SELECT 1 FROM replica_fence WHERE boot_id<>? ORDER BY authority_id, target_id FOR UPDATE`, s.BootID()).Error; err != nil {
				return err
			}
		}
		const stale = "(authority_id,target_id) IN (SELECT authority_id,target_id FROM replica_fence WHERE boot_id<>?)"
		for _, q := range []string{
			"UPDATE replica_link SET cutoff_ms=0 WHERE " + stale,
			"UPDATE replica_inbound SET applied_generation=0,runtime_status='pending' WHERE " + stale,
		} {
			if err := tx.Exec(q, s.BootID()).Error; err != nil {
				return err
			}
		}
		// Settings may be ciphertext at rest, so only the model's callbacks can edit them.
		var inbounds []model.Inbound
		if err := tx.Select("id", "settings").Where("id IN (SELECT local_inbound_id FROM replica_inbound WHERE local_inbound_id IS NOT NULL AND "+stale+")", s.BootID()).
			Order("id").Find(&inbounds).Error; err != nil {
			return fmt.Errorf("read adopted inbounds: %w", err)
		}
		for _, ib := range inbounds {
			settings, err := withoutClients(ib.Settings)
			if err != nil {
				return fmt.Errorf("clear credentials of adopted inbound %d: %w", ib.Id, err)
			}
			if err = tx.Model(&model.Inbound{}).Where("id=?", ib.Id).Updates(map[string]any{"settings": settings}).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

// Raw values keep every other key's numbers exactly as stored.
func withoutClients(raw string) (string, error) {
	var settings map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &settings); err != nil {
		return "", err
	}
	if settings == nil {
		return "", lc.ErrInvalid
	}
	settings["clients"] = json.RawMessage("[]")
	return marshal(settings)
}
