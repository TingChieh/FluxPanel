package service

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/gorm"
)

const (
	auditAlertsTable    = "access_audit_alerts"
	auditDailiesTable   = "access_audit_dailies"
	auditClientIPsTable = "access_audit_client_ips"
)

const auditAlertRowOrder = "acked ASC, severity DESC, created_at DESC, id ASC"

// Walks the email index along the case variants of each fold, extending a prefix only
// while some stored email starts with it; spaces may pad the start (pos 0) or end (pos n).
const auditSpellingWalkSQL = `WITH RECURSIVE
allowed(fold, pos, ch) AS (SELECT value->>0, value->>1, value->>2 FROM json_each(?)),
target(fold, n) AS (SELECT value->>0, value->>1 FROM json_each(?)),
space(ch) AS (SELECT value FROM json_each(?)),
walk(fold, n, pos, prefix) AS (
	SELECT fold, n, 0, '' FROM target
	UNION
	SELECT w.fold, w.n, w.pos + 1, w.prefix || a.ch FROM walk w JOIN allowed a ON a.fold = w.fold AND a.pos = w.pos + 1
	WHERE EXISTS (SELECT 1 FROM %[1]s WHERE email >= w.prefix || a.ch AND email < w.prefix || a.ch || x'ff')
	UNION
	SELECT w.fold, w.n, w.pos, w.prefix || s.ch FROM walk w JOIN space s ON w.pos = 0 OR w.pos = w.n
	WHERE EXISTS (SELECT 1 FROM %[1]s WHERE email >= w.prefix || s.ch AND email < w.prefix || s.ch || x'ff')
)
SELECT DISTINCT t.email FROM walk w JOIN %[1]s t ON t.email = w.prefix WHERE w.pos = w.n`

// Invalid UTF-8 folds to U+FFFD, which no case-variant prefix can reach.
const auditSpellingScanAllSQL = `WITH RECURSIVE spelling(email) AS (
	SELECT MIN(email) FROM %[1]s
	UNION ALL
	SELECT (SELECT MIN(email) FROM %[1]s WHERE email > spelling.email) FROM spelling WHERE spelling.email IS NOT NULL
)
SELECT email FROM spelling WHERE email IS NOT NULL`

type auditCaseTable struct {
	lowerFrom map[rune][]rune
	spaces    []string
}

var auditCaseRunes = sync.OnceValue(func() auditCaseTable {
	t := auditCaseTable{lowerFrom: make(map[rune][]rune)}
	for _, cr := range unicode.CaseRanges {
		for r := rune(cr.Lo); r <= rune(cr.Hi); r++ {
			if l := unicode.ToLower(r); l != r {
				t.lowerFrom[l] = append(t.lowerFrom[l], r)
			}
		}
	}
	for _, rg := range unicode.White_Space.R16 {
		for r := rune(rg.Lo); r <= rune(rg.Hi); r += rune(rg.Stride) {
			if unicode.IsSpace(r) {
				t.spaces = append(t.spaces, string(r))
			}
		}
	}
	for _, rg := range unicode.White_Space.R32 {
		for r := rune(rg.Lo); r <= rune(rg.Hi); r += rune(rg.Stride) {
			if unicode.IsSpace(r) {
				t.spaces = append(t.spaces, string(r))
			}
		}
	}
	return t
})

// runesLoweringTo lists every rune r with unicode.ToLower(r) == c.
func (t auditCaseTable) runesLoweringTo(c rune) []rune {
	out := slices.Clone(t.lowerFrom[c])
	if unicode.ToLower(c) == c {
		out = append(out, c)
	}
	return out
}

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
	want := make(map[string]struct{}, len(folds))
	cases := auditCaseRunes()
	var allowed, targets [][]any
	scanAll := false
	for i, f := range folds {
		if f == "" {
			continue
		}
		if _, dup := want[f]; dup {
			continue
		}
		want[f] = struct{}{}
		if strings.ContainsRune(f, utf8.RuneError) {
			scanAll = true
			continue
		}
		runes := []rune(f)
		targets = append(targets, []any{i, len(runes)})
		for pos, c := range runes {
			for _, r := range cases.runesLoweringTo(c) {
				allowed = append(allowed, []any{i, pos + 1, string(r)})
			}
		}
	}
	if len(want) == 0 {
		return nil, nil
	}
	var candidates []string
	var err error
	switch {
	case database.IsPostgresDB(db):
		err = db.Raw(fmt.Sprintf("SELECT DISTINCT email FROM %s WHERE unicode_fold(email) IN ?", table), slices.Collect(maps.Keys(want))).Find(&candidates).Error
	case scanAll:
		err = db.Raw(fmt.Sprintf(auditSpellingScanAllSQL, table)).Find(&candidates).Error
	default:
		err = db.Raw(fmt.Sprintf(auditSpellingWalkSQL, table), auditJSON(allowed), auditJSON(targets), auditJSON(cases.spaces)).Find(&candidates).Error
	}
	if err != nil {
		return nil, err
	}
	return filterAuditRows(candidates, func(email string) bool {
		_, ok := want[auditIdentityFold(email)]
		return ok
	}), nil
}

func auditJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// identityPartitions maps each fold an account can resolve from onto one key per set of
// accounts linked by shared member folds; every other fold is its own partition.
func (m *auditIdentityMap) identityPartitions() map[string]string {
	parent := make(map[string]string)
	var find func(string) string
	find = func(x string) string {
		p, ok := parent[x]
		if !ok || p == x {
			parent[x] = x
			return x
		}
		root := find(p)
		parent[x] = root
		return root
	}
	for accID, members := range m.membersByAccountID {
		root := find(formatAuditAccountKey(accID))
		for _, member := range members {
			if r := find(auditIdentityFold(member)); r != root {
				parent[max(r, root)] = min(r, root)
				root = min(r, root)
			}
		}
	}
	out := make(map[string]string, len(parent))
	for fold := range parent {
		if r := find(fold); r != fold {
			out[fold] = r
		}
	}
	return out
}

// auditAlertScope narrows an alert read; a nil identity means every identity.
type auditAlertScope struct {
	startDate, endDate string
	identity           *auditIdentityKey
	emails             []string
}

// auditAlertGroupBound is a SQL-side superset of canonical alert groups: the partition
// never splits an identity, so its aggregates rank no worse than any group inside it.
type auditAlertGroupBound struct {
	Date         string
	AlertType    string
	RuleName     string
	GroupTarget  string
	IdentityPart string
	Acked        bool
	Severity     int
	CreatedAt    int64
	Id           uint
	RowIDs       string
}

func (b auditAlertGroupBound) key() [5]string {
	return [5]string{b.Date, b.AlertType, b.RuleName, b.GroupTarget, b.IdentityPart}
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
		merged     []model.AccessAuditAlert
		processed  = make(map[[5]string]struct{})
		after      *auditAlertGroupBound
		partitions = auditJSON(idMap.identityPartitions())
	)
	for {
		page, err := loadAuditAlertGroupBounds(db, scope, partitions, onlyUnacked, after, limit+1)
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

const auditAlertGroupBoundsSQL = `WITH part(fold, pkey) AS MATERIALIZED (SELECT key, value FROM json_each(?))
SELECT date, alert_type, rule_name, group_target, identity_part,
	MIN(acked) AS acked, MAX(severity) AS severity, MAX(created_at) AS created_at, MIN(id) AS id,
	json_group_array(id) AS row_ids
FROM (
	SELECT a.id, a.date, a.alert_type, a.rule_name, a.email, a.acked, a.severity, a.created_at,
		CASE WHEN a.alert_type = ? AND a.rule_name = ? AND a.target = ? THEN ? ELSE a.target END AS group_target,
		COALESCE((SELECT pkey FROM part WHERE part.fold = unicode_fold(a.email)), unicode_fold(a.email)) AS identity_part
	FROM access_audit_alerts a
	WHERE %s
) AS sub
GROUP BY date, alert_type, rule_name, group_target, identity_part
%s
ORDER BY MIN(acked) ASC, MAX(severity) DESC, MAX(created_at) DESC, MIN(id) ASC
LIMIT ?`

const auditAlertGroupBoundsPostgresSQL = `WITH part(fold, pkey) AS MATERIALIZED (SELECT key, value FROM jsonb_each_text(?::jsonb))
SELECT date, alert_type, rule_name, group_target, identity_part,
	BOOL_AND(acked) AS acked, MAX(severity) AS severity, MAX(created_at) AS created_at, MIN(id) AS id,
	json_agg(id)::text AS row_ids
FROM (
	SELECT a.id, a.date, a.alert_type, a.rule_name, a.email, a.acked, a.severity, a.created_at,
		CASE WHEN a.alert_type = ? AND a.rule_name = ? AND a.target = ? THEN ? ELSE a.target END AS group_target,
		COALESCE((SELECT pkey FROM part WHERE part.fold = unicode_fold(a.email)), unicode_fold(a.email)) AS identity_part
	FROM access_audit_alerts a
	WHERE %s
) AS sub
GROUP BY date, alert_type, rule_name, group_target, identity_part
%s
ORDER BY BOOL_AND(acked) ASC, MAX(severity) DESC, MAX(created_at) DESC, MIN(id) ASC
LIMIT ?`

func loadAuditAlertGroupBounds(db *gorm.DB, scope auditAlertScope, partitions string, onlyUnacked bool, after *auditAlertGroupBound, n int) ([]auditAlertGroupBound, error) {
	isPG := database.IsPostgresDB(db)
	where := []string{"1 = 1"}
	args := []any{partitions, AuditAlertAccountSharing, auditRuleConcurrentSubnets, auditTargetLegacyConcurrentSubnets, auditTargetConcurrentSubnets}
	if scope.startDate != "" {
		where = append(where, "a.date >= ? AND a.date <= ?")
		args = append(args, scope.startDate, scope.endDate)
	}
	if scope.identity != nil {
		where = append(where, "a.email IN ?")
		args = append(args, scope.emails)
	}
	var having []string
	if onlyUnacked {
		if isPG {
			having = append(having, "NOT BOOL_AND(acked)")
		} else {
			having = append(having, "MIN(acked) = 0")
		}
	}
	if after != nil {
		if isPG {
			having = append(having, "(BOOL_AND(acked), -MAX(severity), -MAX(created_at), MIN(id)) > (?, ?, ?, ?)")
		} else {
			having = append(having, "(MIN(acked), -MAX(severity), -MAX(created_at), MIN(id)) > (?, ?, ?, ?)")
		}
		args = append(args, after.Acked, -after.Severity, -after.CreatedAt, after.Id)
	}
	havingSQL := ""
	if len(having) > 0 {
		havingSQL = "HAVING " + strings.Join(having, " AND ")
	}
	args = append(args, n)
	queryTmpl := auditAlertGroupBoundsSQL
	if isPG {
		queryTmpl = auditAlertGroupBoundsPostgresSQL
	}
	var page []auditAlertGroupBound
	err := db.Raw(fmt.Sprintf(queryTmpl, strings.Join(where, " AND "), havingSQL), args...).Find(&page).Error
	return page, err
}

// loadAuditAlertGroups reads the exact row IDs of the given SQL groups and merges them per identity.
func loadAuditAlertGroups(db *gorm.DB, idMap *auditIdentityMap, scope auditAlertScope, groups []auditAlertGroupBound) ([]model.AccessAuditAlert, error) {
	if len(groups) == 0 {
		return nil, nil
	}
	var ids []uint
	for _, g := range groups {
		var groupIDs []uint
		if err := json.Unmarshal([]byte(g.RowIDs), &groupIDs); err != nil {
			return nil, fmt.Errorf("decode alert group row IDs: %w", err)
		}
		ids = append(ids, groupIDs...)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	var rows []model.AccessAuditAlert
	idFilter := "id IN (SELECT value FROM json_each(?))"
	if database.IsPostgresDB(db) {
		idFilter = "id IN (SELECT value::bigint FROM jsonb_array_elements_text(?::jsonb))"
	}
	if err := db.Model(&model.AccessAuditAlert{}).
		Where(idFilter, auditJSON(ids)).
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
