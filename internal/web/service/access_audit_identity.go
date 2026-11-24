package service

import (
	"sort"
	"strings"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/gorm"
)

// resolveCanonicalAuditIdentity maps a raw client email to its logical account
// name when bound to client_accounts, or returns the original email unchanged.
func resolveCanonicalAuditIdentity(email string) string {
	return resolveCanonicalAuditIdentityTx(database.GetDB(), email)
}

func resolveCanonicalAuditIdentityTx(tx *gorm.DB, email string) string {
	email = strings.TrimSpace(email)
	if tx == nil || email == "" {
		return email
	}
	var row struct {
		Name string
	}
	err := tx.Table("clients").
		Select("client_accounts.name AS name").
		Joins("JOIN client_accounts ON client_accounts.id = clients.account_id").
		Where("clients.email = ? AND clients.account_id IS NOT NULL", email).
		Limit(1).
		Scan(&row).Error
	if err == nil && row.Name != "" {
		return row.Name
	}
	err = tx.Table("clients").
		Select("client_accounts.name AS name").
		Joins("JOIN client_accounts ON client_accounts.id = clients.account_id").
		Where("LOWER(clients.email) = LOWER(?) AND clients.account_id IS NOT NULL", email).
		Limit(1).
		Scan(&row).Error
	if err == nil && row.Name != "" {
		return row.Name
	}
	return email
}

// auditIdentityMap caches raw-email <-> logical-account resolution for batch queries.
type auditIdentityMap struct {
	accountNames     map[string]struct{}
	canonByLower     map[string]string
	canonicalByEmail map[string]string
	canonicalByLower map[string]string
	membersByCanon   map[string][]string
}

func loadAuditIdentityMap(tx *gorm.DB) (*auditIdentityMap, error) {
	m := &auditIdentityMap{
		accountNames:     make(map[string]struct{}),
		canonByLower:     make(map[string]string),
		canonicalByEmail: make(map[string]string),
		canonicalByLower: make(map[string]string),
		membersByCanon:   make(map[string][]string),
	}
	if tx == nil {
		return m, nil
	}
	var accNames []string
	if err := tx.Model(&model.ClientAccount{}).Pluck("name", &accNames).Error; err != nil {
		return nil, err
	}
	for _, name := range accNames {
		if name == "" {
			continue
		}
		m.accountNames[name] = struct{}{}
		m.canonByLower[strings.ToLower(name)] = name
	}

	var rows []struct {
		Email       string
		AccountName string
	}
	if err := tx.Table("clients").
		Select("clients.email AS email, client_accounts.name AS account_name").
		Joins("JOIN client_accounts ON client_accounts.id = clients.account_id").
		Where("clients.account_id IS NOT NULL").
		Scan(&rows).Error; err != nil {
		return nil, err
	}
	seenByCanon := make(map[string]map[string]struct{})
	for _, r := range rows {
		if r.Email == "" || r.AccountName == "" {
			continue
		}
		m.accountNames[r.AccountName] = struct{}{}
		m.canonByLower[strings.ToLower(r.AccountName)] = r.AccountName
		m.canonicalByEmail[r.Email] = r.AccountName
		m.canonicalByLower[strings.ToLower(r.Email)] = r.AccountName
		if seenByCanon[r.AccountName] == nil {
			seenByCanon[r.AccountName] = make(map[string]struct{})
		}
		if _, dup := seenByCanon[r.AccountName][r.Email]; !dup {
			seenByCanon[r.AccountName][r.Email] = struct{}{}
			m.membersByCanon[r.AccountName] = append(m.membersByCanon[r.AccountName], r.Email)
		}
	}
	for canon := range m.membersByCanon {
		sort.Strings(m.membersByCanon[canon])
	}
	return m, nil
}

// resolve maps a raw audit email (from dailies/IPs) to its owning account name or itself.
func (m *auditIdentityMap) resolve(email string) string {
	email = strings.TrimSpace(email)
	if m == nil || email == "" {
		return email
	}
	if canon, ok := m.canonicalByEmail[email]; ok {
		return canon
	}
	low := strings.ToLower(email)
	if canon, ok := m.canonicalByLower[low]; ok {
		return canon
	}
	if canon, ok := m.canonByLower[low]; ok {
		return canon
	}
	return email
}

// resolveCanonicalOrRaw keeps canonical account names stable before falling back to raw emails.
func (m *auditIdentityMap) resolveCanonicalOrRaw(identity string) string {
	identity = strings.TrimSpace(identity)
	if m == nil || identity == "" {
		return identity
	}
	if _, ok := m.accountNames[identity]; ok {
		return identity
	}
	if canon, ok := m.canonByLower[strings.ToLower(identity)]; ok {
		return canon
	}
	return m.resolve(identity)
}

func (m *auditIdentityMap) isBoundToOtherAccount(rawEmail, canon string) bool {
	if m == nil || rawEmail == "" {
		return false
	}
	if owner, ok := m.canonicalByEmail[rawEmail]; ok {
		return owner != canon
	}
	if owner, ok := m.canonicalByLower[strings.ToLower(rawEmail)]; ok {
		return owner != canon
	}
	return false
}

func (m *auditIdentityMap) members(canon string) []string {
	if m == nil || canon == "" {
		return nil
	}
	return m.membersByCanon[canon]
}

// queryEmailsForCanonical returns raw daily/IP emails belonging to an already-canonical identity.
func (m *auditIdentityMap) queryEmailsForCanonical(canon string) []string {
	canon = strings.TrimSpace(canon)
	if canon == "" {
		return nil
	}
	seen := make(map[string]struct{})
	out := make([]string, 0, len(m.members(canon))+1)
	add := func(v string) {
		if v == "" {
			return
		}
		if _, dup := seen[v]; dup {
			return
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	for _, member := range m.members(canon) {
		add(member)
	}
	// Include canonical name for pre-split history only when it is not bound as another account's child.
	if !m.isBoundToOtherAccount(canon, canon) {
		add(canon)
	}
	sort.Strings(out)
	return out
}

// alertEmailsForCanonical returns alert table emails belonging to an already-canonical identity.
func (m *auditIdentityMap) alertEmailsForCanonical(canon string) []string {
	canon = strings.TrimSpace(canon)
	if canon == "" {
		return nil
	}
	seen := make(map[string]struct{})
	out := make([]string, 0, len(m.members(canon))+1)
	add := func(v string) {
		if v == "" {
			return
		}
		if _, dup := seen[v]; dup {
			return
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	add(canon)
	for _, member := range m.members(canon) {
		// Skip a member whose email collides with another account's canonical name.
		if m.resolveCanonicalOrRaw(member) == canon {
			add(member)
		}
	}
	sort.Strings(out)
	return out
}

func (m *auditIdentityMap) isTrustedCanonical(cfg AuditConfig, canon string, rawEmails ...string) bool {
	if isTrustedClient(cfg, canon) {
		return true
	}
	for _, raw := range rawEmails {
		if raw != "" && isTrustedClient(cfg, raw) {
			return true
		}
	}
	for _, member := range m.members(canon) {
		if isTrustedClient(cfg, member) {
			return true
		}
	}
	return false
}

// dedupeCanonicalAuditAlerts normalizes alert emails to canonical identities and merges duplicates.
func dedupeCanonicalAuditAlerts(alerts []model.AccessAuditAlert, idMap *auditIdentityMap) []model.AccessAuditAlert {
	if len(alerts) == 0 {
		return alerts
	}
	normalized := make([]model.AccessAuditAlert, len(alerts))
	for i, a := range alerts {
		a.Email = idMap.resolveCanonicalOrRaw(a.Email)
		normalized[i] = a
	}
	normalized = dedupeLegacySharingAlerts(normalized)
	byKey := make(map[auditAlertKey]int, len(normalized))
	out := make([]model.AccessAuditAlert, 0, len(normalized))
	for _, a := range normalized {
		k := keyOfAlert(a)
		if idx, dup := byKey[k]; dup {
			cur := &out[idx]
			if a.Severity > cur.Severity {
				cur.Severity = a.Severity
			}
			if a.AlertType == AuditAlertAccountSharing {
				cur.HitCount = max(cur.HitCount, a.HitCount)
			} else {
				cur.HitCount += a.HitCount
			}
			cur.CreatedAt = max(cur.CreatedAt, a.CreatedAt)
			cur.Acked = cur.Acked && a.Acked
			continue
		}
		byKey[k] = len(out)
		out = append(out, a)
	}
	return out
}

func sortedStringKeys(set map[string]struct{}) []string {
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
