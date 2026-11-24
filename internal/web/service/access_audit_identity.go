package service

import (
	"sort"
	"strings"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/gorm"
)

// auditAccountPrefix marks persisted alert and TrustedClients entries scoped to a
// logical ClientAccount so they cannot collide with another account's raw child email.
const auditAccountPrefix = "account:"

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

func parseAuditAccountPrefix(v string) (name string, ok bool) {
	v = strings.TrimSpace(v)
	if len(v) > len(auditAccountPrefix) && strings.EqualFold(v[:len(auditAccountPrefix)], auditAccountPrefix) {
		name = strings.TrimSpace(v[len(auditAccountPrefix):])
		if name != "" {
			return name, true
		}
	}
	return "", false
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

func (m *auditIdentityMap) hasAccount(canon string) bool {
	if m == nil || canon == "" {
		return false
	}
	if _, ok := m.accountNames[canon]; ok {
		return true
	}
	_, ok := m.canonByLower[strings.ToLower(canon)]
	return ok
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

// resolveQueryIdentity resolves a user-supplied query (canonical account name or raw email).
func (m *auditIdentityMap) resolveQueryIdentity(identity string) string {
	identity = strings.TrimSpace(identity)
	if m == nil || identity == "" {
		return identity
	}
	if accName, ok := parseAuditAccountPrefix(identity); ok {
		if canon, exists := m.canonByLower[strings.ToLower(accName)]; exists {
			return canon
		}
		return accName
	}
	if _, ok := m.accountNames[identity]; ok {
		return identity
	}
	if canon, ok := m.canonByLower[strings.ToLower(identity)]; ok {
		return canon
	}
	return m.resolve(identity)
}

// resolvePersistedAlertEmail maps a persisted access_audit_alerts.email back to its
// canonical identity; explicit "account:" rows stay account-scoped and raw rows follow child binding.
func (m *auditIdentityMap) resolvePersistedAlertEmail(stored string) string {
	stored = strings.TrimSpace(stored)
	if m == nil || stored == "" {
		return stored
	}
	if accName, ok := parseAuditAccountPrefix(stored); ok {
		if canon, exists := m.canonByLower[strings.ToLower(accName)]; exists {
			return canon
		}
		return accName
	}
	return m.resolve(stored)
}

// alertStorageEmail returns the persisted access_audit_alerts.email key for canon.
func (m *auditIdentityMap) alertStorageEmail(canon string) string {
	if m.hasAccount(canon) {
		return auditAccountPrefix + canon
	}
	return canon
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

// alertStorageEmailsForCanonical returns all persisted alert email keys belonging to canon.
func (m *auditIdentityMap) alertStorageEmailsForCanonical(canon string) []string {
	canon = strings.TrimSpace(canon)
	if canon == "" {
		return nil
	}
	raw := m.queryEmailsForCanonical(canon)
	seen := make(map[string]struct{}, len(raw)+1)
	out := make([]string, 0, len(raw)+1)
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
	if m.hasAccount(canon) {
		add(auditAccountPrefix + canon)
	}
	for _, e := range raw {
		add(e)
	}
	sort.Strings(out)
	return out
}

func (m *auditIdentityMap) resolveTrustedEntry(entry string) (canon string, ok bool) {
	entry = strings.TrimSpace(entry)
	if entry == "" {
		return "", false
	}
	if accName, isAcc := parseAuditAccountPrefix(entry); isAcc {
		if m != nil {
			if c, exists := m.canonByLower[strings.ToLower(accName)]; exists {
				return c, true
			}
		}
		return "", false
	}
	if m == nil {
		return entry, true
	}
	// Bare entries follow raw-email ownership first so one entry never trusts two accounts.
	return m.resolve(entry), true
}

func (m *auditIdentityMap) isTrustedCanonical(cfg AuditConfig, canon string) bool {
	canon = strings.TrimSpace(canon)
	if canon == "" {
		return false
	}
	for _, entry := range cfg.TrustedClients {
		target, ok := m.resolveTrustedEntry(entry)
		if ok && strings.EqualFold(target, canon) {
			return true
		}
	}
	return false
}

// dedupeCanonicalAuditAlerts normalizes persisted alert emails to display names without double-counting.
func dedupeCanonicalAuditAlerts(alerts []model.AccessAuditAlert, idMap *auditIdentityMap) []model.AccessAuditAlert {
	if len(alerts) == 0 {
		return alerts
	}
	type taggedAlert struct {
		alert     model.AccessAuditAlert
		canonical bool
	}
	tagged := make([]taggedAlert, len(alerts))
	normalized := make([]model.AccessAuditAlert, len(alerts))
	for i, a := range alerts {
		_, isCanon := parseAuditAccountPrefix(a.Email)
		a.Email = idMap.resolvePersistedAlertEmail(a.Email)
		tagged[i] = taggedAlert{alert: a, canonical: isCanon}
		normalized[i] = a
	}

	// Track whether each day/client has a current concurrent-subnets alert to hide legacy duplicates.
	hasCurrentConcurrent := make(map[auditPair]struct{})
	for _, a := range normalized {
		if a.AlertType == AuditAlertAccountSharing && a.RuleName == auditRuleConcurrentSubnets && a.Target == auditTargetConcurrentSubnets {
			hasCurrentConcurrent[auditPair{date: a.Date, email: a.Email}] = struct{}{}
		}
	}

	byKey := make(map[auditAlertKey]int, len(tagged))
	isCanonOut := make([]bool, 0, len(tagged))
	out := make([]model.AccessAuditAlert, 0, len(tagged))
	for _, item := range tagged {
		a := item.alert
		if a.AlertType == AuditAlertAccountSharing && a.RuleName == auditRuleConcurrentSubnets && a.Target == auditTargetLegacyConcurrentSubnets {
			if _, dup := hasCurrentConcurrent[auditPair{date: a.Date, email: a.Email}]; dup {
				continue
			}
		}
		k := keyOfAlert(a)
		if idx, dup := byKey[k]; dup {
			// An authoritative "account:" row already sums all children; ignore coexisting raw rows.
			if isCanonOut[idx] && !item.canonical {
				continue
			}
			if !isCanonOut[idx] && item.canonical {
				out[idx] = a
				isCanonOut[idx] = true
				continue
			}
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
		isCanonOut = append(isCanonOut, item.canonical)
	}
	return out
}

func lowerStrings(items []string) []string {
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, s := range items {
		low := strings.ToLower(strings.TrimSpace(s))
		if low == "" {
			continue
		}
		if _, dup := seen[low]; dup {
			continue
		}
		seen[low] = struct{}{}
		out = append(out, low)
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
