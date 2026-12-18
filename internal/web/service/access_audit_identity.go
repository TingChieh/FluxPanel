package service

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/gorm"
)

// auditAccountIDPrefix scopes persisted alert and TrustedClients keys to a stable
// ClientAccount ID; "/" is forbidden in client emails so raw emails never collide.
const auditAccountIDPrefix = "account/"

// auditRawIdentityPrefix scopes API identity keys and queries explicitly to
// an unbound raw email; "/" is forbidden in client emails so raw emails never collide.
const auditRawIdentityPrefix = "raw/"

// ErrAuditAlertNotFound reports that the requested alert ID no longer exists.
var ErrAuditAlertNotFound = errors.New("audit alert not found; please reload alerts")

// ErrAuditIdentityAmbiguous reports a name query matching several accounts.
var ErrAuditIdentityAmbiguous = errors.New("audit identity is ambiguous")

type auditIdentityKey struct {
	accountID int
	rawLower  string
}

func (k auditIdentityKey) isAccount() bool {
	return k.accountID > 0
}

func (k auditIdentityKey) stableIdentity() string {
	if k.isAccount() {
		return formatAuditAccountKey(k.accountID)
	}
	if k.rawLower != "" {
		return formatAuditRawKey(k.rawLower)
	}
	return ""
}

// auditIdentityFold must stay the unicode_fold() SQL partitions group by.
func auditIdentityFold(s string) string {
	return database.FoldIdentity(s)
}

func formatAuditAccountKey(accountID int) string {
	return auditAccountIDPrefix + strconv.Itoa(accountID)
}

func formatAuditRawKey(rawLower string) string {
	return auditRawIdentityPrefix + rawLower
}

func parseAuditRawIdentity(v string) (string, bool) {
	v = strings.TrimSpace(v)
	if len(v) <= len(auditRawIdentityPrefix) || !strings.EqualFold(v[:len(auditRawIdentityPrefix)], auditRawIdentityPrefix) {
		return "", false
	}
	raw := strings.TrimSpace(v[len(auditRawIdentityPrefix):])
	if raw == "" {
		return "", false
	}
	return raw, true
}

func parseAuditAccountID(v string) (int, bool) {
	v = strings.TrimSpace(v)
	if len(v) <= len(auditAccountIDPrefix) || !strings.EqualFold(v[:len(auditAccountIDPrefix)], auditAccountIDPrefix) {
		return 0, false
	}
	rawID := v[len(auditAccountIDPrefix):]
	id, err := strconv.Atoi(rawID)
	if err != nil || id <= 0 || strconv.Itoa(id) != rawID {
		return 0, false
	}
	return id, true
}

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
	idMap, err := loadAuditIdentityMap(tx)
	if err != nil {
		return email
	}
	_, display := idMap.resolveRawKey(email)
	return display
}

// ambiguousAuditAccountID marks a folded child email shared by several accounts.
const ambiguousAuditAccountID = -1

// auditIdentityMap caches raw-email <-> stable ClientAccount ID resolution.
type auditIdentityMap struct {
	accountNameByID    map[int]string
	accountIDsByKey    map[string][]int
	accountIDByEmail   map[string]int
	accountIDByLowMail map[string]int
	membersByAccountID map[int][]string
	trustCandidates    map[string]int
}

func loadAuditIdentityMap(tx *gorm.DB) (*auditIdentityMap, error) {
	return loadAuditIdentities(tx, false)
}

func loadAuditIdentities(tx *gorm.DB, includeTrustCandidates bool) (*auditIdentityMap, error) {
	m := &auditIdentityMap{
		accountNameByID:    make(map[int]string),
		accountIDsByKey:    make(map[string][]int),
		accountIDByEmail:   make(map[string]int),
		accountIDByLowMail: make(map[string]int),
		membersByAccountID: make(map[int][]string),
	}
	if includeTrustCandidates {
		m.trustCandidates = make(map[string]int)
	}
	if tx == nil {
		return m, nil
	}
	var accounts []struct {
		Id   int
		Name string
	}
	if err := tx.Model(&model.ClientAccount{}).Select("id", "name").Order("id ASC").Scan(&accounts).Error; err != nil {
		return nil, err
	}
	for _, acc := range accounts {
		if acc.Id <= 0 || acc.Name == "" {
			continue
		}
		m.accountNameByID[acc.Id] = acc.Name
		key := accountNameKey(acc.Name)
		m.accountIDsByKey[key] = append(m.accountIDsByKey[key], acc.Id)
		if includeTrustCandidates {
			m.addTrustCandidate(acc.Name, acc.Id)
		}
	}

	var rows []struct {
		Email     string
		AccountID int
	}
	clients := tx.Table("clients")
	if includeTrustCandidates {
		clients = clients.Select("clients.email AS email, COALESCE(client_accounts.id, 0) AS account_id").
			Joins("LEFT JOIN client_accounts ON client_accounts.id = clients.account_id")
	} else {
		clients = clients.Select("clients.email AS email, clients.account_id AS account_id").
			Joins("JOIN client_accounts ON client_accounts.id = clients.account_id").
			Where("clients.account_id IS NOT NULL")
	}
	if err := clients.Scan(&rows).Error; err != nil {
		return nil, err
	}
	seenByAcc := make(map[int]map[string]struct{})
	for _, r := range rows {
		if r.Email == "" {
			continue
		}
		if includeTrustCandidates {
			m.addTrustCandidate(r.Email, r.AccountID)
		}
		if _, exists := m.accountNameByID[r.AccountID]; !exists {
			continue
		}
		m.accountIDByEmail[r.Email] = r.AccountID
		folded := auditIdentityFold(r.Email)
		if prev, seen := m.accountIDByLowMail[folded]; seen && prev != r.AccountID {
			m.accountIDByLowMail[folded] = ambiguousAuditAccountID
		} else {
			m.accountIDByLowMail[folded] = r.AccountID
		}
		if seenByAcc[r.AccountID] == nil {
			seenByAcc[r.AccountID] = make(map[string]struct{})
		}
		if _, dup := seenByAcc[r.AccountID][r.Email]; !dup {
			seenByAcc[r.AccountID][r.Email] = struct{}{}
			m.membersByAccountID[r.AccountID] = append(m.membersByAccountID[r.AccountID], r.Email)
		}
	}
	for accID := range m.membersByAccountID {
		sort.Strings(m.membersByAccountID[accID])
	}
	return m, nil
}

// resolveRawKey maps a raw audit email (dailies/IPs/raw alerts) to its bound account or itself.
func (m *auditIdentityMap) resolveRawKey(email string) (auditIdentityKey, string) {
	email = strings.TrimSpace(email)
	if email == "" {
		return auditIdentityKey{}, ""
	}
	if m != nil {
		if accID, ok := m.accountIDByEmail[email]; ok {
			return auditIdentityKey{accountID: accID}, m.accountNameByID[accID]
		}
		if accID, ok := m.accountIDByLowMail[auditIdentityFold(email)]; ok && accID != ambiguousAuditAccountID {
			return auditIdentityKey{accountID: accID}, m.accountNameByID[accID]
		}
	}
	return auditIdentityKey{rawLower: auditIdentityFold(email)}, email
}

// resolveQueryKey resolves a user-supplied query (account/<id>, raw/<email>, account name, or raw email).
// A name shared by several accounts' canonical key fails closed instead of picking one.
func (m *auditIdentityMap) resolveQueryKey(identity string) (auditIdentityKey, string, error) {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return auditIdentityKey{}, "", nil
	}
	if accID, ok := parseAuditAccountID(identity); ok {
		if m != nil {
			if name, exists := m.accountNameByID[accID]; exists {
				return auditIdentityKey{accountID: accID}, name, nil
			}
		}
		return auditIdentityKey{accountID: accID}, identity, nil
	}
	if raw, ok := parseAuditRawIdentity(identity); ok {
		return auditIdentityKey{rawLower: auditIdentityFold(raw)}, raw, nil
	}
	if m != nil {
		switch ids := m.accountIDsByKey[accountNameKey(identity)]; len(ids) {
		case 0:
		case 1:
			return auditIdentityKey{accountID: ids[0]}, m.accountNameByID[ids[0]], nil
		default:
			return auditIdentityKey{}, "", fmt.Errorf("%w: matches %s; query by account/<id>", ErrAuditIdentityAmbiguous, formatAccountIDList(ids))
		}
	}
	key, display := m.resolveRawKey(identity)
	return key, display, nil
}

// resolvePersistedAlertKey maps access_audit_alerts.email back to its canonical identity key.
func (m *auditIdentityMap) resolvePersistedAlertKey(stored string) (auditIdentityKey, string, bool) {
	stored = strings.TrimSpace(stored)
	if stored == "" {
		return auditIdentityKey{}, "", false
	}
	if accID, ok := parseAuditAccountID(stored); ok {
		if m != nil {
			if name, exists := m.accountNameByID[accID]; exists {
				return auditIdentityKey{accountID: accID}, name, true
			}
		}
		return auditIdentityKey{accountID: accID}, stored, true
	}
	key, display := m.resolveRawKey(stored)
	return key, display, false
}

// alertStorageEmail returns the persisted access_audit_alerts.email / TrustedClients key.
func (m *auditIdentityMap) alertStorageEmail(key auditIdentityKey, fallbackRaw string) string {
	if key.isAccount() {
		return formatAuditAccountKey(key.accountID)
	}
	return strings.TrimSpace(fallbackRaw)
}

func (m *auditIdentityMap) membersForKey(key auditIdentityKey) []string {
	if m == nil || !key.isAccount() {
		return nil
	}
	return m.membersByAccountID[key.accountID]
}

func (m *auditIdentityMap) addTrustCandidate(value string, id int) {
	folded := auditIdentityFold(value)
	if folded == "" {
		return
	}
	if previous, exists := m.trustCandidates[folded]; exists && previous != id {
		// A conflict stays ambiguous regardless of row order.
		id = -1
	}
	m.trustCandidates[folded] = id
}

func (m *auditIdentityMap) trustedAccountCandidate(folded string, legacyEntry bool) (id int, ambiguous bool) {
	if id, ambiguous = m.trustEntryAccount(folded); ambiguous {
		return 0, true
	}
	// Older builds used "account:" as a name prefix, but it is valid in
	// literal client emails. Never interpret the suffix as a trust grant,
	// and fail closed for legacy "account:" entries or collisions with an
	// existing account name unless both interpretations name the same account.
	if suffix, legacyPrefix := strings.CutPrefix(folded, "account:"); legacyPrefix {
		suffix = strings.TrimSpace(suffix)
		hasSuffixAccount := len(m.accountIDsByKey[accountNameKey(suffix)]) > 0
		if (legacyEntry || hasSuffixAccount) && (id == 0 || !hasSuffixAccount || m.trustCandidates[suffix] != id) {
			return 0, true
		}
	}
	return id, false
}

// trustEntryAccount matches emails by lowercase spelling and account names by
// accountNameKey, as audit lookup does; both must agree on one account.
func (m *auditIdentityMap) trustEntryAccount(folded string) (id int, ambiguous bool) {
	literalID, literal := m.trustCandidates[folded]
	nameIDs := m.accountIDsByKey[accountNameKey(folded)]
	switch {
	case literalID < 0 || len(nameIDs) > 1:
		return 0, true
	case len(nameIDs) == 0:
		return literalID, false
	case literal && literalID != nameIDs[0]:
		return 0, true
	}
	return nameIDs[0], false
}

func (m *auditIdentityMap) isTrustedKey(cfg AuditConfig, key auditIdentityKey) bool {
	return m.matchesAuditClient(cfg.TrustedClients, cfg.trustedClientRawMatches, key)
}

func (m *auditIdentityMap) isAdminTestKey(cfg AuditConfig, key auditIdentityKey) bool {
	return m.matchesAuditClient(cfg.AdminTestClients, cfg.adminTestRawMatches, key)
}

func (m *auditIdentityMap) matchesAuditClient(entries []string, rawMatches map[string]bool, key auditIdentityKey) bool {
	if !key.isAccount() && key.rawLower == "" {
		return false
	}
	for _, entry := range entries {
		if id, stable := parseAuditAccountID(entry); stable {
			if key.accountID == id {
				if m == nil {
					return false
				}
				_, exists := m.accountNameByID[id]
				return exists
			}
		} else if !key.isAccount() {
			folded := auditIdentityFold(entry)
			if folded == key.rawLower && rawMatches[folded] {
				return true
			}
		}
	}
	return false
}

func sortAuditAlerts(alerts []model.AccessAuditAlert) {
	sort.Slice(alerts, func(i, j int) bool {
		ai, aj := alerts[i], alerts[j]
		if ai.Acked != aj.Acked {
			return !ai.Acked
		}
		if ai.Severity != aj.Severity {
			return ai.Severity > aj.Severity
		}
		if ai.CreatedAt != aj.CreatedAt {
			return ai.CreatedAt > aj.CreatedAt
		}
		return ai.Id < aj.Id
	})
}

type canonicalAlertGroupKey struct {
	date      string
	identity  auditIdentityKey
	alertType string
	ruleName  string
	target    string
}

type canonicalDateKey struct {
	date     string
	identity auditIdentityKey
}

type dedupedAuditAlert struct {
	alert    model.AccessAuditAlert
	identity auditIdentityKey
}

func sortDedupedAuditAlerts(items []dedupedAuditAlert) {
	sort.Slice(items, func(i, j int) bool {
		ai, aj := items[i].alert, items[j].alert
		if ai.Acked != aj.Acked {
			return !ai.Acked
		}
		if ai.Severity != aj.Severity {
			return ai.Severity > aj.Severity
		}
		if ai.CreatedAt != aj.CreatedAt {
			return ai.CreatedAt > aj.CreatedAt
		}
		return ai.Id < aj.Id
	})
}

func dedupeCanonicalAuditAlertsWithKeys(alerts []model.AccessAuditAlert, idMap *auditIdentityMap) []dedupedAuditAlert {
	if len(alerts) == 0 {
		return nil
	}
	type taggedAlert struct {
		alert     model.AccessAuditAlert
		identity  auditIdentityKey
		canonical bool
	}
	tagged := make([]taggedAlert, len(alerts))
	hasCurrentConcurrent := make(map[canonicalDateKey]struct{})
	for i, a := range alerts {
		key, display, isCanon := idMap.resolvePersistedAlertKey(a.Email)
		a.Email = display
		a.Identity = key.stableIdentity()
		tagged[i] = taggedAlert{alert: a, identity: key, canonical: isCanon}
		if a.AlertType == AuditAlertAccountSharing && a.RuleName == auditRuleConcurrentSubnets && a.Target == auditTargetConcurrentSubnets {
			hasCurrentConcurrent[canonicalDateKey{date: a.Date, identity: key}] = struct{}{}
		}
	}

	byKey := make(map[canonicalAlertGroupKey]int, len(tagged))
	outRank := make([]int, 0, len(tagged))
	out := make([]dedupedAuditAlert, 0, len(tagged))
	for _, item := range tagged {
		a := item.alert
		groupTarget := a.Target
		legacyConcurrent := false
		if a.AlertType == AuditAlertAccountSharing && a.RuleName == auditRuleConcurrentSubnets && a.Target == auditTargetLegacyConcurrentSubnets {
			if _, dup := hasCurrentConcurrent[canonicalDateKey{date: a.Date, identity: item.identity}]; dup {
				legacyConcurrent = true
				groupTarget = auditTargetConcurrentSubnets
			}
		}
		// Rank determines which persisted row represents the group's metadata/counts:
		// canonical account/<id> > raw email, then current target > legacy concurrent target.
		rank := 0
		if item.canonical {
			rank += 2
		}
		if !legacyConcurrent {
			rank++
		}
		k := canonicalAlertGroupKey{
			date:      a.Date,
			identity:  item.identity,
			alertType: a.AlertType,
			ruleName:  a.RuleName,
			target:    groupTarget,
		}
		if idx, dup := byKey[k]; dup {
			cur := &out[idx].alert
			switch {
			case outRank[idx] > rank:
				// Keep the higher-precedence row's identity/counts without double-counting,
				// but never let a canonical ack hide an unacknowledged child row (for example,
				// a newly bound client's pre-binding alert).
				cur.Target = groupTarget
				if a.Severity > cur.Severity {
					cur.Severity = a.Severity
				}
				cur.CreatedAt = max(cur.CreatedAt, a.CreatedAt)
				cur.Acked = cur.Acked && a.Acked
			case outRank[idx] < rank:
				merged := a
				merged.Target = groupTarget
				if cur.Severity > merged.Severity {
					merged.Severity = cur.Severity
				}
				merged.CreatedAt = max(merged.CreatedAt, cur.CreatedAt)
				merged.Acked = merged.Acked && cur.Acked
				out[idx] = dedupedAuditAlert{alert: merged, identity: item.identity}
				outRank[idx] = rank
			default:
				cur.Target = groupTarget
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
			}
			continue
		}
		byKey[k] = len(out)
		out = append(out, dedupedAuditAlert{alert: a, identity: item.identity})
		outRank = append(outRank, rank)
	}
	sortDedupedAuditAlerts(out)
	return out
}

// dedupeCanonicalAuditAlerts normalizes persisted alert emails to display names without double-counting.
func dedupeCanonicalAuditAlerts(alerts []model.AccessAuditAlert, idMap *auditIdentityMap) []model.AccessAuditAlert {
	if len(alerts) == 0 {
		return alerts
	}
	items := dedupeCanonicalAuditAlertsWithKeys(alerts, idMap)
	out := make([]model.AccessAuditAlert, len(items))
	for i, item := range items {
		out[i] = item.alert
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
