package service

import (
	"fmt"
	"slices"

	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/gorm"
)

const (
	auditAlertsTable    = "access_audit_alerts"
	auditDailiesTable   = "access_audit_dailies"
	auditClientIPsTable = "access_audit_client_ips"
)

const auditAlertRowOrder = "acked ASC, severity DESC, created_at DESC, id ASC"

// Walks the email index one distinct value per step (loose index scan). Only ASCII
// spellings can be folded in SQL, so anything else is returned for the Go fold.
const auditSpellingScanSQL = `WITH RECURSIVE spelling(email) AS (
	SELECT MIN(email) FROM %[1]s
	UNION ALL
	SELECT (SELECT MIN(email) FROM %[1]s WHERE email > spelling.email) FROM spelling WHERE spelling.email IS NOT NULL
)
SELECT email FROM spelling WHERE email IS NOT NULL AND (lower(trim(email)) IN ? OR email GLOB '*[^ -~]*')`

// foldedSpellingsForKey lists every auditIdentityFold value whose stored email can
// resolve to key, so rows outside it never need to leave SQLite.
func (m *auditIdentityMap) foldedSpellingsForKey(key auditIdentityKey) []string {
	switch {
	case key.isAccount():
		folds := []string{formatAuditAccountKey(key.accountID)}
		for _, member := range m.membersForKey(key) {
			folds = append(folds, auditIdentityFold(member))
		}
		return folds
	case key.rawLower != "":
		return []string{key.rawLower}
	}
	return nil
}

// auditEmailSpellings returns the stored emails in table that fold into folds.
func auditEmailSpellings(db *gorm.DB, table string, folds []string) ([]string, error) {
	if len(folds) == 0 {
		return nil, nil
	}
	var candidates []string
	if err := db.Raw(fmt.Sprintf(auditSpellingScanSQL, table), folds).Find(&candidates).Error; err != nil {
		return nil, err
	}
	want := make(map[string]struct{}, len(folds))
	for _, f := range folds {
		want[f] = struct{}{}
	}
	return filterAuditRows(candidates, func(email string) bool {
		_, ok := want[auditIdentityFold(email)]
		return ok
	}), nil
}

// auditAlertScope narrows an alert read; a nil identity means every identity.
type auditAlertScope struct {
	startDate, endDate string
	identity           *auditIdentityKey
	emails             []string
}

func (sc auditAlertScope) apply(q *gorm.DB) *gorm.DB {
	if sc.startDate != "" {
		q = q.Where("date >= ? AND date <= ?", sc.startDate, sc.endDate)
	}
	if sc.identity != nil {
		q = q.Where("email IN ?", sc.emails)
	}
	return q
}

// auditAlertGroupBound is a SQL-side superset of canonical alert groups (identity
// is resolved in Go); its aggregates rank no worse than any group inside it.
type auditAlertGroupBound struct {
	Date        string
	AlertType   string
	RuleName    string
	GroupTarget string
	Acked       bool
	Severity    int
	CreatedAt   int64
	Id          uint
}

func (b auditAlertGroupBound) key() [4]string {
	return [4]string{b.Date, b.AlertType, b.RuleName, b.GroupTarget}
}

func (b auditAlertGroupBound) isConcurrentSubnets() bool {
	return b.AlertType == AuditAlertAccountSharing && b.RuleName == auditRuleConcurrentSubnets && b.GroupTarget == auditTargetConcurrentSubnets
}

func auditAlertRanksBefore(a model.AccessAuditAlert, b auditAlertGroupBound) bool {
	if a.Acked != b.Acked {
		return !a.Acked
	}
	if a.Severity != b.Severity {
		return a.Severity > b.Severity
	}
	if a.CreatedAt != b.CreatedAt {
		return a.CreatedAt > b.CreatedAt
	}
	return a.Id < b.Id
}

// loadMergedAuditAlerts returns the first limit canonical alert groups in scope.
// It pages SQL groups by their best possible rank and stops once later pages cannot outrank what it has.
func loadMergedAuditAlerts(db *gorm.DB, idMap *auditIdentityMap, scope auditAlertScope, onlyUnacked bool, limit int) ([]model.AccessAuditAlert, error) {
	if scope.identity != nil && len(scope.emails) == 0 {
		return []model.AccessAuditAlert{}, nil
	}
	var (
		merged    []model.AccessAuditAlert
		processed = make(map[[4]string]struct{})
		after     *auditAlertGroupBound
	)
	for {
		page, err := loadAuditAlertGroupBounds(db, scope, onlyUnacked, after, limit+1)
		if err != nil {
			return nil, err
		}
		var next *auditAlertGroupBound
		if len(page) > limit {
			next = &page[limit]
			page = page[:limit]
		}
		var fresh []auditAlertGroupBound
		for _, g := range page {
			if _, seen := processed[g.key()]; !seen {
				processed[g.key()] = struct{}{}
				fresh = append(fresh, g)
			}
		}
		groups, err := loadAuditAlertGroups(db, idMap, scope, fresh)
		if err != nil {
			return nil, err
		}
		if onlyUnacked {
			groups = filterAuditRows(groups, func(a model.AccessAuditAlert) bool { return !a.Acked })
		}
		merged = append(merged, groups...)
		sortAuditAlerts(merged)
		if next == nil {
			break
		}
		settled := 0
		for settled < len(merged) && auditAlertRanksBefore(merged[settled], *next) {
			settled++
		}
		if settled >= limit {
			break
		}
		after = &page[len(page)-1]
	}
	if len(merged) > limit {
		merged = merged[:limit]
	}
	if merged == nil {
		return []model.AccessAuditAlert{}, nil
	}
	return slices.Clip(merged), nil
}

func loadAuditAlertGroupBounds(db *gorm.DB, scope auditAlertScope, onlyUnacked bool, after *auditAlertGroupBound, n int) ([]auditAlertGroupBound, error) {
	q := scope.apply(db.Table(auditAlertsTable)).
		Select("date, alert_type, rule_name, CASE WHEN alert_type = ? AND rule_name = ? AND target = ? THEN ? ELSE target END AS group_target, "+
			"MIN(acked) AS acked, MAX(severity) AS severity, MAX(created_at) AS created_at, MIN(id) AS id",
			AuditAlertAccountSharing, auditRuleConcurrentSubnets, auditTargetLegacyConcurrentSubnets, auditTargetConcurrentSubnets).
		Group("date, alert_type, rule_name, group_target")
	if onlyUnacked {
		q = q.Having("MIN(acked) = ?", false)
	}
	if after != nil {
		q = q.Having("(MIN(acked), -MAX(severity), -MAX(created_at), MIN(id)) > (?, ?, ?, ?)",
			after.Acked, -after.Severity, -after.CreatedAt, after.Id)
	}
	var page []auditAlertGroupBound
	err := q.Order("MIN(acked) ASC, MAX(severity) DESC, MAX(created_at) DESC, MIN(id) ASC").Limit(n).Find(&page).Error
	return page, err
}

// loadAuditAlertGroups reads every row of the given SQL groups and merges them per identity.
func loadAuditAlertGroups(db *gorm.DB, idMap *auditIdentityMap, scope auditAlertScope, groups []auditAlertGroupBound) ([]model.AccessAuditAlert, error) {
	if len(groups) == 0 {
		return nil, nil
	}
	tuples := make([][]any, 0, len(groups))
	for _, g := range groups {
		tuples = append(tuples, []any{g.Date, g.AlertType, g.RuleName, g.GroupTarget})
		if g.isConcurrentSubnets() {
			tuples = append(tuples, []any{g.Date, g.AlertType, g.RuleName, auditTargetLegacyConcurrentSubnets})
		}
	}
	var rows []model.AccessAuditAlert
	if err := scope.apply(db.Model(&model.AccessAuditAlert{})).
		Where("(date, alert_type, rule_name, target) IN ?", tuples).
		Order(auditAlertRowOrder).Find(&rows).Error; err != nil {
		return nil, err
	}
	if scope.identity != nil {
		rows = filterAuditRows(rows, func(a model.AccessAuditAlert) bool {
			k, _, _ := idMap.resolvePersistedAlertKey(a.Email)
			return k == *scope.identity
		})
	}
	return dedupeCanonicalAuditAlerts(rows, idMap), nil
}
