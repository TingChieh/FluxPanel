package service

import (
	"encoding/json"
	"errors"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
)

// ErrManagedByLifecycle reports a legacy write to a resource an enrolled
// authority owns. Only the enrolled set is retired: an unenrolled, prepaired
// or fenced peer leaves every legacy writer untouched.
var ErrManagedByLifecycle = errors.New("resource is managed by lifecycle V1")

// managedLifecycleSet returns the local inbound rows and client emails this
// panel has adopted for an enrolled peer.
func managedLifecycleSet(db *gorm.DB) (map[int64]bool, map[string]bool, error) {
	inbounds := map[int64]bool{}
	emails := map[string]bool{}
	var rows []struct {
		LocalInboundID *int64 `gorm:"column:local_inbound_id"`
		Status         string `gorm:"column:status"`
	}
	if err := db.Raw(`SELECT i.local_inbound_id AS local_inbound_id, l.status AS status
	 FROM replica_inbound i
	 JOIN replica_fence f ON f.authority_id=i.authority_id AND f.target_id=i.target_id
	 JOIN replica_link l ON l.authority_id=i.authority_id AND l.target_id=i.target_id AND l.inbound_id=i.inbound_id
	 WHERE f.pairing_state='enrolled' AND f.mode IN ('seeded','active')`).Scan(&rows).Error; err != nil {
		return nil, nil, err
	}
	for _, row := range rows {
		if row.LocalInboundID != nil {
			inbounds[*row.LocalInboundID] = true
		}
		var status struct {
			Email string `json:"email"`
		}
		if json.Unmarshal([]byte(row.Status), &status) == nil && status.Email != "" {
			emails[status.Email] = true
		}
	}
	return inbounds, emails, nil
}

// guardManagedInbound refuses a legacy write to an adopted inbound.
func guardManagedInbound(ids ...int64) error {
	inbounds, _, err := managedLifecycleSet(database.GetDB())
	if err != nil || len(inbounds) == 0 {
		return nil
	}
	for _, id := range ids {
		if inbounds[id] {
			return ErrManagedByLifecycle
		}
	}
	return nil
}

// guardManagedClient refuses a legacy write to an adopted client or to a
// client attached to an adopted inbound.
func guardManagedClient(emails []string, inboundIDs ...int64) error {
	inbounds, managed, err := managedLifecycleSet(database.GetDB())
	if err != nil || (len(inbounds) == 0 && len(managed) == 0) {
		return nil
	}
	for _, email := range emails {
		if managed[email] {
			return ErrManagedByLifecycle
		}
	}
	for _, id := range inboundIDs {
		if inbounds[id] {
			return ErrManagedByLifecycle
		}
	}
	return nil
}

// ManagedLifecycleEmails lists the adopted client emails for legacy jobs that
// must skip them instead of refusing a whole batch.
func ManagedLifecycleEmails() (map[string]bool, error) {
	_, emails, err := managedLifecycleSet(database.GetDB())
	return emails, err
}

// ManagedLifecycleInboundIDs lists the adopted inbound rows for legacy jobs.
func ManagedLifecycleInboundIDs() (map[int64]bool, error) {
	inbounds, _, err := managedLifecycleSet(database.GetDB())
	return inbounds, err
}

func int64s(ids []int) []int64 {
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		out = append(out, int64(id))
	}
	return out
}

// managedEmailQuery lists the adopted client emails for a legacy job that
// must skip them instead of refusing a whole batch.
func managedEmailQuery(db *gorm.DB) *gorm.DB {
	return db.Raw(`SELECT DISTINCT json_extract(l.status,'$.email') FROM replica_link l
	 JOIN replica_fence f ON f.authority_id=l.authority_id AND f.target_id=l.target_id
	 WHERE f.pairing_state='enrolled' AND f.mode IN ('seeded','active')`)
}
