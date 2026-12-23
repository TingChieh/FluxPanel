package service

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
)

// ErrManagedByLifecycle reports a legacy write to a resource an enrolled
// authority owns. Only the enrolled set is retired: an unenrolled, prepaired
// or fenced peer leaves every legacy writer untouched.
var ErrManagedByLifecycle = errors.New("resource is managed by lifecycle V1")

const enrolledFence = "f.pairing_state='enrolled' AND f.mode IN ('seeded','active')"

// withdrawnLinkSQL keeps an absent status field on the managed side because
// plain equality would yield NULL.
func withdrawnLinkSQL(db *gorm.DB) string {
	if database.IsPostgresDB(db) {
		return "(l.removed=true AND COALESCE((l.status::jsonb -> 'credentialRemoved') = 'true'::jsonb, false) AND COALESCE((l.status::jsonb -> 'drainState') = '\"complete\"'::jsonb, false))"
	}
	return "(l.removed=true AND json_extract(l.status,'$.credentialRemoved') IS 1 AND json_extract(l.status,'$.drainState') IS 'complete')"
}

// managedLifecycleSet returns the local inbound rows and client emails this panel holds
// for an enrolled peer. A removed link counts until its withdrawal is confirmed.
func managedLifecycleSet(db *gorm.DB) (map[int64]bool, map[string]bool, error) {
	inbounds, err := managedInboundIDs(db)
	if err != nil {
		return nil, nil, err
	}
	emails := map[string]bool{}
	var names []string
	if err := managedEmailQuery(db).Scan(&names).Error; err != nil {
		return nil, nil, err
	}
	for _, name := range names {
		emails[strings.ToLower(name)] = true
	}
	return inbounds, emails, nil
}

// managedInboundIDs lists only the rows an enrolled authority owns right now.
func managedInboundIDs(db *gorm.DB) (map[int64]bool, error) {
	var ids []int64
	if err := db.Raw(`SELECT i.local_inbound_id FROM replica_inbound i
	 JOIN replica_fence f ON f.authority_id=i.authority_id AND f.target_id=i.target_id
	 WHERE i.local_inbound_id IS NOT NULL AND ` + enrolledFence).Scan(&ids).Error; err != nil {
		return nil, err
	}
	inbounds := make(map[int64]bool, len(ids))
	for _, id := range ids {
		inbounds[id] = true
	}
	return inbounds, nil
}

// withoutManagedInbounds drops the inbounds a legacy job may not rewrite: syncing one
// would unlink the local clients its settings no longer list.
func withoutManagedInbounds(tx *gorm.DB, ids []int) ([]int, error) {
	if len(ids) == 0 {
		return ids, nil
	}
	managed, err := managedInboundIDs(tx)
	return slices.DeleteFunc(ids, func(id int) bool { return managed[int64(id)] }), err
}

// adoptedInboundIDs lists every row bound to an incarnation, fenced peers included:
// their settings hold the only list of credentials that may serve.
func adoptedInboundIDs(db *gorm.DB) (map[int]bool, error) {
	var ids []int
	if err := db.Raw("SELECT local_inbound_id FROM replica_inbound WHERE local_inbound_id IS NOT NULL").Scan(&ids).Error; err != nil {
		return nil, err
	}
	adopted := make(map[int]bool, len(ids))
	for _, id := range ids {
		adopted[id] = true
	}
	return adopted, nil
}

// releaseDeletedInbounds unbinds a deleted incarnation once every withdrawal is confirmed, handing
// its row back to the local admin. It reads first: this runs every few seconds on every panel.
func releaseDeletedInbounds(db *gorm.DB) error {
	settled := `i.deleted=true AND i.local_inbound_id IS NOT NULL AND i.runtime_status='denied' AND i.applied_generation=i.generation
	 AND NOT EXISTS(SELECT 1 FROM replica_link l WHERE l.authority_id=i.authority_id AND l.target_id=i.target_id AND l.inbound_id=i.inbound_id
	 AND NOT ` + withdrawnLinkSQL(db) + `)`
	var due bool
	if err := db.Raw("SELECT EXISTS(SELECT 1 FROM replica_inbound i WHERE " + settled + ")").Scan(&due).Error; err != nil || !due {
		return err
	}
	return db.Exec("UPDATE replica_inbound AS i SET local_inbound_id=NULL WHERE " + settled).Error
}

// unbindLocalInbound forgets a deleted row, whose id SQLite may hand to an unrelated inbound.
func unbindLocalInbound(tx *gorm.DB, id int) error {
	return tx.Exec("UPDATE replica_inbound SET local_inbound_id=NULL WHERE local_inbound_id=?", id).Error
}

// guardManagedInbound refuses a legacy write to an adopted inbound.
func guardManagedInbound(ids ...int64) error {
	return guardManagedInboundTx(database.GetDB(), ids...)
}

// guardManagedInboundTx repeats the check under the write lock: a peer can enroll between
// a writer's first guard and its transaction.
func guardManagedInboundTx(tx *gorm.DB, ids ...int64) error {
	inbounds, err := managedInboundIDs(tx)
	if err != nil {
		return err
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
		return err
	}
	for _, email := range emails {
		if managed[strings.ToLower(strings.TrimSpace(email))] {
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
	return managedInboundIDs(database.GetDB())
}

func int64s(ids []int) []int64 {
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		out = append(out, int64(id))
	}
	return out
}

// managedEmailQuery lists the adopted client emails for a legacy job that must skip them
// instead of refusing a whole batch. It never yields NULL, which would empty a NOT IN.
func managedEmailQuery(db *gorm.DB) *gorm.DB {
	emailExpr := "json_extract(l.status,'$.email')"
	if database.IsPostgresDB(db) {
		emailExpr = "(l.status::jsonb->>'email')"
	}
	return db.Raw(`SELECT DISTINCT lower(` + emailExpr + `) FROM replica_link l
	 JOIN replica_fence f ON f.authority_id=l.authority_id AND f.target_id=l.target_id
	 WHERE coalesce(` + emailExpr + `,'')<>'' AND ` + enrolledFence + ` AND NOT ` + withdrawnLinkSQL(db))
}

func guardReset(id int) error {
	if id > 0 {
		return guardManagedInbound(int64(id))
	}
	ids, emails, err := managedLifecycleSet(database.GetDB())
	if err != nil {
		return err
	}
	if len(ids) > 0 || len(emails) > 0 {
		return ErrManagedByLifecycle
	}
	return nil
}

func guardManagedAccount(id int, emails []string) error {
	var children []string
	if err := database.GetDB().Model(&model.ClientRecord{}).Where("account_id=?", id).Pluck("email", &children).Error; err != nil {
		return err
	}
	return guardManagedClient(append(children, emails...))
}

func guardInboundPayload(ib *model.Inbound, oldEmail string) error {
	var body struct {
		Clients []struct {
			Email string `json:"email"`
		} `json:"clients"`
	}
	emails := []string{oldEmail}
	if json.Unmarshal([]byte(ib.Settings), &body) == nil {
		for _, c := range body.Clients {
			emails = append(emails, c.Email)
		}
	}
	return guardManagedClient(emails, int64(ib.Id))
}

func guardManagedPayloads(payloads []ClientCreatePayload) error {
	var requestedEmails []string
	var requestedIDs []int64
	for _, p := range payloads {
		requestedEmails = append(requestedEmails, p.Client.Email)
		requestedIDs = append(requestedIDs, int64s(p.InboundIds)...)
	}
	return guardManagedClient(requestedEmails, requestedIDs...)
}
