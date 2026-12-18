package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"

	"gorm.io/gorm"
)

const (
	// AuditAllSources selects rows from this panel and every node.
	AuditAllSources = -1
	// AuditLocalSource is the NodeId of rows ingested from this panel's own Xray.
	AuditLocalSource = 0

	auditDateLayout          = "2006-01-02"
	auditNodeSyncSettingKey  = "accessAuditNodeSync"
	auditLocalSourceName     = "local"
	auditImportInsertBatches = 200
	auditNodePullTimeout     = 30 * time.Second
)

// ErrAuditTimezoneMismatch means a node buckets days in another zone, so its
// rows cannot be merged into this panel's days.
var ErrAuditTimezoneMismatch = errors.New("node audit time zone differs from this panel")

type auditPair struct {
	date, email string
}

// AuditNodeSyncStatus is the outcome of the last audit pull from one node.
type AuditNodeSyncStatus struct {
	LastSyncAt int64  `json:"lastSyncAt"`
	LastError  string `json:"lastError"`
}

func utcOffsetNow(loc *time.Location) int {
	_, off := time.Now().In(loc).Zone()
	return off
}

func newAuditExportHeader(loc *time.Location, from, to string) entity.AuditExport {
	return entity.AuditExport{
		TimeLocation: loc.String(),
		UTCOffset:    utcOffsetNow(loc),
		From:         from,
		To:           to,
		Daily:        []entity.AuditExportDaily{},
		IPs:          []entity.AuditExportIP{},
	}
}

func validateAuditWindow(from, to string) error {
	f, err := time.Parse(auditDateLayout, from)
	if err != nil {
		return fmt.Errorf("invalid from date %q", from)
	}
	t, err := time.Parse(auditDateLayout, to)
	if err != nil {
		return fmt.Errorf("invalid to date %q", to)
	}
	if t.Before(f) || t.Sub(f) > 31*24*time.Hour {
		return fmt.Errorf("invalid audit window %s..%s", from, to)
	}
	return nil
}

// ExportLocal returns this panel's own audit aggregates for [from, to] so a
// master can merge them; rows imported from this panel's nodes are excluded.
func (s *AccessAuditService) ExportLocal(from, to string) (entity.AuditExport, error) {
	if err := validateAuditWindow(from, to); err != nil {
		return entity.AuditExport{}, err
	}
	exp := newAuditExportHeader(auditLocation(), from, to)
	db := database.GetDB()
	if db == nil {
		return exp, nil
	}
	var daily []model.AccessAuditDaily
	if err := db.Where("node_id = ? AND date >= ? AND date <= ?", AuditLocalSource, from, to).Find(&daily).Error; err != nil {
		return exp, err
	}
	for _, r := range daily {
		exp.Daily = append(exp.Daily, entity.AuditExportDaily{
			Date: r.Date, Email: r.Email, RootDomain: r.RootDomain, Domain: r.Domain, Port: r.Port,
			Outbound: r.Outbound, HitCount: r.HitCount, FirstSeen: r.FirstSeen, LastSeen: r.LastSeen,
		})
	}
	var ips []model.AccessAuditClientIP
	if err := db.Where("node_id = ? AND date >= ? AND date <= ?", AuditLocalSource, from, to).Find(&ips).Error; err != nil {
		return exp, err
	}
	for _, r := range ips {
		exp.IPs = append(exp.IPs, entity.AuditExportIP{
			Date: r.Date, Email: r.Email, SrcIP: r.SrcIP, Subnet: r.Subnet, HitCount: r.HitCount,
			FirstSeen: r.FirstSeen, LastSeen: r.LastSeen, ActiveHours: r.ActiveHours, ActiveSlots: r.ActiveSlots,
		})
	}
	return exp, nil
}

// ImportNodeExport replaces nodeID's rows for [from, to] with the node's snapshot,
// scores them with this panel's rules and re-derives alerts for affected clients.
func (s *AccessAuditService) ImportNodeExport(nodeID int, from, to string, exp entity.AuditExport) error {
	if nodeID <= 0 {
		return fmt.Errorf("invalid audit source node %d", nodeID)
	}
	if err := validateAuditWindow(from, to); err != nil {
		return err
	}
	loc := auditLocation()
	if exp.TimeLocation != loc.String() || exp.UTCOffset != utcOffsetNow(loc) {
		return fmt.Errorf("%w: node uses %s (UTC%+.1f), this panel %s", ErrAuditTimezoneMismatch,
			exp.TimeLocation, float64(exp.UTCOffset)/3600, loc.String())
	}

	db := database.GetDB()
	if db == nil {
		return errors.New("database is not initialized")
	}
	if err := auditHostCache.refresh(db); err != nil {
		return err
	}
	auditIngestMu.Lock()
	defer auditIngestMu.Unlock()
	cfg := s.GetConfig()
	if !cfg.Enabled {
		return nil
	}
	fleet, err := reconcileAuditFleetLocked(db, cfg)
	if err != nil {
		return err
	}

	return db.Transaction(func(tx *gorm.DB) error {
		pairs := make(map[auditPair]struct{})
		var previousIPs []model.AccessAuditClientIP
		for _, table := range []any{&model.AccessAuditDaily{}, &model.AccessAuditClientIP{}} {
			var old []model.AccessAuditClientIP
			query := tx.Model(table).Where("node_id = ? AND date >= ? AND date <= ?", nodeID, from, to)
			if _, isIP := table.(*model.AccessAuditClientIP); isIP && len(cfg.AdminTestClients) > 0 {
				if err := query.Select("date", "email", "src_ip").Scan(&previousIPs).Error; err != nil {
					return err
				}
				old = previousIPs
			} else if err := query.Distinct("date", "email").Scan(&old).Error; err != nil {
				return err
			}
			for _, p := range old {
				pairs[auditPair{date: p.Date, email: p.Email}] = struct{}{}
			}
			if err := tx.Where("node_id = ? AND date >= ? AND date <= ?", nodeID, from, to).Delete(table).Error; err != nil {
				return err
			}
		}

		daily := make(map[dailyAggKey]*model.AccessAuditDaily)
		for _, d := range exp.Daily {
			domain := strings.ToLower(strings.TrimSpace(d.Domain))
			if d.Date < from || d.Date > to || d.Email == "" || domain == "" {
				continue
			}
			k := dailyAggKey{date: d.Date, email: d.Email, domain: domain, port: d.Port}
			if row, ok := daily[k]; ok {
				row.HitCount += d.HitCount
				row.FirstSeen = min(row.FirstSeen, d.FirstSeen)
				row.LastSeen = max(row.LastSeen, d.LastSeen)
				continue
			}
			root := strings.ToLower(strings.TrimSpace(d.RootDomain))
			if root == "" {
				root = domain
			}
			cat, risk, rule := classifyAuditTarget(domain, root, d.Port, cfg)
			daily[k] = &model.AccessAuditDaily{
				NodeId: nodeID, Date: d.Date, Email: d.Email, RootDomain: root, Domain: domain, Port: d.Port,
				Outbound: d.Outbound, Category: cat, RiskLevel: risk, RuleHit: rule,
				HitCount: d.HitCount, FirstSeen: d.FirstSeen, LastSeen: d.LastSeen,
			}
			pairs[auditPair{date: d.Date, email: d.Email}] = struct{}{}
		}
		dailyRows := make([]model.AccessAuditDaily, 0, len(daily))
		for _, row := range daily {
			dailyRows = append(dailyRows, *row)
		}
		if len(dailyRows) > 0 {
			if err := tx.CreateInBatches(dailyRows, auditImportInsertBatches).Error; err != nil {
				return err
			}
		}

		type ipKey struct{ date, email, srcIP string }
		ips := make(map[ipKey]*model.AccessAuditClientIP)
		for _, ip := range exp.IPs {
			if ip.Date < from || ip.Date > to || ip.Email == "" || ip.SrcIP == "" {
				continue
			}
			k := ipKey{date: ip.Date, email: ip.Email, srcIP: ip.SrcIP}
			incoming := model.AccessAuditClientIP{
				NodeId: nodeID, Date: ip.Date, Email: ip.Email, SrcIP: ip.SrcIP,
				HitCount: ip.HitCount, FirstSeen: ip.FirstSeen, LastSeen: ip.LastSeen,
				ActiveHours: ip.ActiveHours, ActiveSlots: ip.ActiveSlots,
			}
			if row, ok := ips[k]; ok {
				row.ActiveSlots = mergeClientIPRowSlots(*row, incoming, loc)
				row.HitCount += ip.HitCount
				row.ActiveHours |= ip.ActiveHours
				row.FirstSeen = min(row.FirstSeen, ip.FirstSeen)
				row.LastSeen = max(row.LastSeen, ip.LastSeen)
				continue
			}
			subnet := ip.Subnet
			if subnet == "" {
				_, subnet = parseAuditSource(ip.SrcIP)
			}
			incoming.Subnet = subnet
			ips[k] = &incoming
			pairs[auditPair{date: ip.Date, email: ip.Email}] = struct{}{}
		}
		ipRows := make([]model.AccessAuditClientIP, 0, len(ips))
		for _, row := range ips {
			ipRows = append(ipRows, *row)
		}
		if len(ipRows) > 0 {
			if err := tx.CreateInBatches(ipRows, auditImportInsertBatches).Error; err != nil {
				return err
			}
		}

		_, err := refreshAuditAlerts(tx, pairs, cfg, nil, fleet, previousIPs)
		return err
	})
}

func auditSourceNames(tx *gorm.DB) (map[int]string, error) {
	names := map[int]string{AuditLocalSource: auditLocalSourceName}
	var nodes []struct {
		Id   int
		Name string
	}
	if err := tx.Model(&model.Node{}).Select("id", "name").Scan(&nodes).Error; err != nil {
		return nil, err
	}
	for _, n := range nodes {
		names[n.Id] = n.Name
	}
	return names, nil
}

func describeAuditSources(sources map[int]struct{}, names map[int]string) string {
	ids := make([]int, 0, len(sources))
	for id := range sources {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	labels := make([]string, 0, len(ids))
	for _, id := range ids {
		if name, ok := names[id]; ok && name != "" {
			labels = append(labels, name)
		} else {
			labels = append(labels, fmt.Sprintf("node %d", id))
		}
	}
	return strings.Join(labels, ", ")
}

// upsertCanonicalAuditAlert persists an alert while promoting pre-binding or case-variant
// rows in place so existing alert IDs and ack state survive routine refreshes.
func upsertCanonicalAuditAlert(tx *gorm.DB, idMap *auditIdentityMap, key auditIdentityKey, alert *model.AccessAuditAlert, reopenOnGrowth bool) error {
	targets := []string{alert.Target}
	if alert.AlertType == AuditAlertAccountSharing && alert.RuleName == auditRuleConcurrentSubnets {
		targets = []string{auditTargetConcurrentSubnets, auditTargetLegacyConcurrentSubnets}
	}
	var candidates []model.AccessAuditAlert
	if err := tx.Where("date = ? AND alert_type = ? AND rule_name = ? AND target IN ?",
		alert.Date, alert.AlertType, alert.RuleName, targets).
		Find(&candidates).Error; err != nil {
		return err
	}
	var canonRows, legacyRows []model.AccessAuditAlert
	for _, r := range candidates {
		rk, _, isCanon := idMap.resolvePersistedAlertKey(r.Email)
		if rk != key {
			continue
		}
		if (key.isAccount() && isCanon) || (!key.isAccount() && r.Email == alert.Email) {
			canonRows = append(canonRows, r)
		} else {
			legacyRows = append(legacyRows, r)
		}
	}

	if len(canonRows) > 0 {
		sortAuditAlerts(canonRows)
		keeperIdx := 0
		for i, r := range canonRows {
			if r.Target == alert.Target {
				keeperIdx = i
				break
			}
		}
		keeper := canonRows[keeperIdx]
		maxPrevHits := keeper.HitCount
		allAcked := keeper.Acked
		var deleteIDs []uint
		for i, r := range canonRows {
			if i == keeperIdx {
				continue
			}
			deleteIDs = append(deleteIDs, r.Id)
			maxPrevHits = max(maxPrevHits, r.HitCount)
			allAcked = allAcked && r.Acked
		}
		for _, r := range legacyRows {
			deleteIDs = append(deleteIDs, r.Id)
			maxPrevHits = max(maxPrevHits, r.HitCount)
			allAcked = allAcked && r.Acked
		}
		if len(deleteIDs) > 0 {
			if err := tx.Where("id IN ?", deleteIDs).Delete(&model.AccessAuditAlert{}).Error; err != nil {
				return err
			}
		}
		mergedAcked := allAcked && (!reopenOnGrowth || alert.HitCount <= maxPrevHits)
		updates := map[string]any{
			"email":      alert.Email,
			"target":     alert.Target,
			"created_at": alert.CreatedAt,
			"severity":   alert.Severity,
			"hit_count":  alert.HitCount,
			"detail":     alert.Detail,
			"acked":      mergedAcked,
		}
		if alert.SrcIP != "" {
			updates["src_ip"] = alert.SrcIP
		}
		if err := tx.Model(&model.AccessAuditAlert{}).Where("id = ?", keeper.Id).Updates(updates).Error; err != nil {
			return err
		}
		alert.Id = keeper.Id
		alert.Acked = mergedAcked
		return nil
	}

	if len(legacyRows) > 0 {
		sortAuditAlerts(legacyRows)
		keeper := legacyRows[0]
		allAcked := true
		var maxLegacyHits int64
		var deleteIDs []uint
		for i, r := range legacyRows {
			if i > 0 {
				deleteIDs = append(deleteIDs, r.Id)
			}
			if !r.Acked {
				allAcked = false
			}
			maxLegacyHits = max(maxLegacyHits, r.HitCount)
		}
		if len(deleteIDs) > 0 {
			if err := tx.Where("id IN ?", deleteIDs).Delete(&model.AccessAuditAlert{}).Error; err != nil {
				return err
			}
		}
		mergedAcked := allAcked && (!reopenOnGrowth || alert.HitCount <= maxLegacyHits)
		updates := map[string]any{
			"email":      alert.Email,
			"target":     alert.Target,
			"created_at": alert.CreatedAt,
			"severity":   alert.Severity,
			"hit_count":  alert.HitCount,
			"detail":     alert.Detail,
			"acked":      mergedAcked,
		}
		if alert.SrcIP != "" {
			updates["src_ip"] = alert.SrcIP
		}
		if err := tx.Model(&model.AccessAuditAlert{}).Where("id = ?", keeper.Id).Updates(updates).Error; err != nil {
			return err
		}
		alert.Id = keeper.Id
		alert.Acked = mergedAcked
		return nil
	}

	return upsertAuditAlert(tx, *alert, reopenOnGrowth)
}

type canonHintKey struct {
	date     string
	identity auditIdentityKey
	domain   string
	port     int
}

// refreshAuditAlerts derives each logical client/day's alerts from the aggregate tables
// across every source and drops its unacknowledged alerts that no longer hold.
func refreshAuditAlerts(tx *gorm.DB, pairs map[auditPair]struct{}, cfg AuditConfig, srcHints map[dailyAggKey]string, fleet auditFleetIPs, previousIPs []model.AccessAuditClientIP) (map[auditAlertKey]struct{}, error) {
	produced := make(map[auditAlertKey]struct{})
	if len(pairs) == 0 {
		return produced, nil
	}
	idMap, err := loadAuditIdentityMap(tx)
	if err != nil {
		return nil, err
	}
	previous := newAuditOwnSources(nil, previousIPs, cfg, idMap)
	pairsByDate := make(map[string]map[auditIdentityKey]string)
	for p := range pairs {
		key, display := idMap.resolveRawKey(p.email)
		if pairsByDate[p.date] == nil {
			pairsByDate[p.date] = make(map[auditIdentityKey]string)
		}
		if _, exists := pairsByDate[p.date][key]; !exists {
			pairsByDate[p.date][key] = display
		}
	}
	canonHints := make(map[canonHintKey]string, len(srcHints))
	for k, ip := range srcHints {
		if ip == "" {
			continue
		}
		key, _ := idMap.resolveRawKey(k.email)
		canonHints[canonHintKey{date: k.date, identity: key, domain: k.domain, port: k.port}] = ip
	}

	names, err := auditSourceNames(tx)
	if err != nil {
		return nil, err
	}
	for dateStr, keys := range pairsByDate {
		var dateIPRows []model.AccessAuditClientIP
		if err := tx.Where("date = ?", dateStr).Find(&dateIPRows).Error; err != nil {
			return nil, err
		}
		own := newAuditOwnSources(fleet, dateIPRows, cfg, idMap)
		addClientsSharingAdminTestSources(keys, dateIPRows, own, previous, cfg, idMap)

		var dateRiskRows []model.AccessAuditDaily
		if err := tx.Where("date = ? AND risk_level > ? AND rule_hit <> ''", dateStr, AuditRiskNone).
			Find(&dateRiskRows).Error; err != nil {
			return nil, err
		}
		riskByKey := make(map[auditIdentityKey][]model.AccessAuditDaily)
		for _, r := range dateRiskRows {
			rk, _ := idMap.resolveRawKey(r.Email)
			if _, wanted := keys[rk]; wanted {
				riskByKey[rk] = append(riskByKey[rk], r)
			}
		}

		ipsByKey := make(map[auditIdentityKey][]model.AccessAuditClientIP)
		for _, r := range dateIPRows {
			rk, _ := idMap.resolveRawKey(r.Email)
			if _, wanted := keys[rk]; wanted {
				ipsByKey[rk] = append(ipsByKey[rk], r)
			}
		}

		for key, fallbackRaw := range keys {
			storageEmail := idMap.alertStorageEmail(key, fallbackRaw)
			if storageEmail == "" {
				continue
			}
			type targetAgg struct {
				sample  model.AccessAuditDaily
				hits    int64
				last    int64
				sources map[int]struct{}
			}
			type targetKey struct {
				domain string
				port   int
			}
			groups := make(map[targetKey]*targetAgg)
			for _, r := range riskByKey[key] {
				tk := targetKey{domain: r.Domain, port: r.Port}
				g, ok := groups[tk]
				if !ok {
					g = &targetAgg{sample: r, sources: make(map[int]struct{})}
					groups[tk] = g
				}
				g.hits += r.HitCount
				if r.RiskLevel > g.sample.RiskLevel {
					g.sample = r
				}
				g.last = max(g.last, r.LastSeen)
				g.sources[r.NodeId] = struct{}{}
			}
			for tk, g := range groups {
				hk := canonHintKey{date: dateStr, identity: key, domain: tk.domain, port: tk.port}
				alert := newTargetAlert(dateStr, storageEmail, tk.domain, tk.port, g.sample.Category, g.sample.RiskLevel,
					g.sample.RuleHit, g.hits, g.last, canonHints[hk])
				alert.Detail += " via " + describeAuditSources(g.sources, names)
				if err := upsertCanonicalAuditAlert(tx, idMap, key, &alert, false); err != nil {
					return nil, err
				}
				produced[keyOfAlert(alert)] = struct{}{}
			}

			clientIPs := own.clientRows(ipsByKey[key], idMap.isAdminTestKey(cfg, key))
			emitted, err := evaluateAccountSharing(tx, dateStr, key, fallbackRaw, clientIPs, cfg, idMap)
			if err != nil {
				return nil, err
			}
			for _, a := range emitted {
				produced[keyOfAlert(a)] = struct{}{}
			}
		}

		var unacked []model.AccessAuditAlert
		if err := tx.Where("date = ? AND acked = ?", dateStr, false).Find(&unacked).Error; err != nil {
			return nil, err
		}
		var stale []uint
		for _, a := range unacked {
			ak, _, _ := idMap.resolvePersistedAlertKey(a.Email)
			if _, wanted := keys[ak]; !wanted {
				continue
			}
			if _, ok := produced[keyOfAlert(a)]; !ok {
				stale = append(stale, a.Id)
			}
		}
		if len(stale) > 0 {
			if err := tx.Where("id IN ?", stale).Delete(&model.AccessAuditAlert{}).Error; err != nil {
				return nil, err
			}
		}
	}
	return produced, nil
}

// A replacement can retract an admin address. Recheck users of both old
// and new addresses, but score them against the remaining sources only.
func addClientsSharingAdminTestSources(keys map[auditIdentityKey]string, dayRows []model.AccessAuditClientIP, own, previous auditOwnSources, cfg AuditConfig, idMap *auditIdentityMap) {
	touchesAdminTest := false
	for key := range keys {
		if idMap.isAdminTestKey(cfg, key) {
			touchesAdminTest = true
			break
		}
	}
	if !touchesAdminTest {
		return
	}
	for _, r := range dayRows {
		if !own.sharesAdminTestSource(r) && !previous.sharesAdminTestSource(r) {
			continue
		}
		key, display := idMap.resolveRawKey(r.Email)
		if _, queued := keys[key]; !queued {
			keys[key] = display
		}
	}
}

func allAuditPairs(tx *gorm.DB) (map[auditPair]struct{}, error) {
	pairs := make(map[auditPair]struct{})
	for _, table := range []any{&model.AccessAuditDaily{}, &model.AccessAuditClientIP{}} {
		var rows []struct{ Date, Email string }
		if err := tx.Model(table).Distinct("date", "email").Scan(&rows).Error; err != nil {
			return nil, err
		}
		for _, r := range rows {
			pairs[auditPair{date: r.Date, email: r.Email}] = struct{}{}
		}
	}
	return pairs, nil
}

func deleteAlertsExcept(tx *gorm.DB, keep map[auditAlertKey]struct{}) error {
	var all []model.AccessAuditAlert
	if err := tx.Find(&all).Error; err != nil {
		return err
	}
	var stale []uint
	for _, a := range all {
		if _, ok := keep[keyOfAlert(a)]; !ok {
			stale = append(stale, a.Id)
		}
	}
	if len(stale) == 0 {
		return nil
	}
	return tx.Where("id IN ?", stale).Delete(&model.AccessAuditAlert{}).Error
}

func loadAuditNodeSyncStatus(db *gorm.DB) map[int]AuditNodeSyncStatus {
	out := make(map[int]AuditNodeSyncStatus)
	var row model.Setting
	if err := db.Where("`key` = ?", auditNodeSyncSettingKey).First(&row).Error; err != nil {
		return out
	}
	_ = json.Unmarshal([]byte(row.Value), &out)
	return out
}

// RecordNodeSyncResult remembers the outcome of the latest audit pull from nodeID.
func (s *AccessAuditService) RecordNodeSyncResult(nodeID int, syncErr error) error {
	db := database.GetDB()
	if db == nil {
		return errors.New("database is not initialized")
	}
	auditIngestMu.Lock()
	defer auditIngestMu.Unlock()
	statuses := loadAuditNodeSyncStatus(db)
	st := statuses[nodeID]
	if syncErr != nil {
		st.LastError = syncErr.Error()
	} else {
		st.LastSyncAt = time.Now().Unix()
		st.LastError = ""
	}
	statuses[nodeID] = st
	raw, err := json.Marshal(statuses)
	if err != nil {
		return err
	}
	return upsertSettingKV(db, auditNodeSyncSettingKey, string(raw))
}

// AuditNodePullResult counts the nodes whose audit snapshot was merged or failed.
type AuditNodePullResult struct {
	Synced int
	Failed int
}

// NodeSyncWindow is the span pulled from nodes: yesterday and today in this
// panel's zone, so a day keeps converging until it is over.
func (s *AccessAuditService) NodeSyncWindow() (from, to string) {
	now := time.Now().In(auditLocation())
	return now.AddDate(0, 0, -1).Format(auditDateLayout), now.Format(auditDateLayout)
}

// PullNodeAudits merges every enabled, online node's audit snapshot for the
// sync window and records each node's outcome.
func (s *AccessAuditService) PullNodeAudits(ctx context.Context) AuditNodePullResult {
	var res AuditNodePullResult
	mgr := runtime.GetManager()
	if mgr == nil || database.GetDB() == nil || !s.GetConfig().Enabled {
		return res
	}
	nodes, err := (&NodeService{}).GetAll()
	if err != nil {
		logger.Warning("access audit: load nodes failed:", err)
		return res
	}
	from, to := s.NodeSyncWindow()
	for _, n := range nodes {
		if !n.Enable || n.Status != "online" {
			continue
		}
		pullErr := s.pullNodeAudit(ctx, mgr, n, from, to)
		if err := s.RecordNodeSyncResult(n.Id, pullErr); err != nil {
			logger.Warning("access audit: record node sync result failed:", err)
		}
		if pullErr != nil {
			res.Failed++
			logger.Warning("access audit: pull from node", n.Name, "failed:", pullErr)
			continue
		}
		res.Synced++
	}
	return res
}

func (s *AccessAuditService) pullNodeAudit(ctx context.Context, mgr *runtime.Manager, n *model.Node, from, to string) error {
	remote, err := mgr.RemoteFor(n)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, auditNodePullTimeout)
	defer cancel()
	exp, err := remote.FetchAuditExport(cctx, from, to)
	if err != nil {
		if strings.Contains(err.Error(), "HTTP 404") {
			return errors.New("the node panel has no audit export; upgrade it to this version")
		}
		return err
	}
	return s.ImportNodeExport(n.Id, from, to, *exp)
}
