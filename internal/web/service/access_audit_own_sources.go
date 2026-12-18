package service

import (
	"context"
	"maps"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/gorm"
)

// AuditOwnSource values on AuditClientIPView mark a source that is not a place
// the client uses, so it stays out of its network and concurrency counts.
const (
	AuditOwnSourceFleet     = "fleet"
	AuditOwnSourceAdminTest = "adminTest"
)

const (
	auditHostLookupTimeout = 2 * time.Second
	auditHostCacheTTL      = 10 * time.Minute
	auditHostRetryTTL      = time.Minute
)

type auditHostLookup interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

var auditHostResolver auditHostLookup = net.DefaultResolver

type auditHostCacheEntry struct {
	ips     []string
	expires time.Time
}

// auditHostCacheMap keeps node host names resolved between audit reads; a failed
// lookup keeps the last answer and retries sooner.
type auditHostCacheMap struct {
	mu         sync.Mutex
	entries    map[string]auditHostCacheEntry
	refreshing chan struct{}
}

var auditHostCache = newAuditHostCache()

func newAuditHostCache() *auditHostCacheMap {
	return &auditHostCacheMap{entries: make(map[string]auditHostCacheEntry)}
}

// Concurrent readers share one bounded batch. No network I/O runs under
// auditIngestMu, even when an ingest or a historical re-evaluation starts it.
func (c *auditHostCacheMap) refresh(db *gorm.DB) error {
	var addresses []string
	if err := db.Model(&model.Node{}).Distinct("address").Pluck("address", &addresses).Error; err != nil {
		return err
	}
	c.mu.Lock()
	if done := c.refreshing; done != nil {
		c.mu.Unlock()
		<-done
		return nil
	}
	pending := make(map[string]struct{})
	now := time.Now()
	for _, address := range addresses {
		host := strings.Trim(strings.TrimSpace(address), "[]")
		if host != "" && net.ParseIP(host) == nil && !now.Before(c.entries[host].expires) {
			pending[host] = struct{}{}
		}
	}
	if len(pending) == 0 {
		c.mu.Unlock()
		return nil
	}
	c.refreshing = make(chan struct{})
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), auditHostLookupTimeout)
	defer cancel()
	jobs := make(chan string, len(pending))
	for host := range pending {
		jobs <- host
	}
	close(jobs)
	var wg sync.WaitGroup
	for range min(8, len(pending)) {
		wg.Go(func() {
			for host := range jobs {
				if ctx.Err() != nil {
					return
				}
				addrs, err := auditHostResolver.LookupIPAddr(ctx, host)
				c.mu.Lock()
				entry := c.entries[host]
				entry.expires = time.Now().Add(auditHostRetryTTL)
				if err == nil && len(addrs) > 0 {
					entry = auditHostCacheEntry{expires: time.Now().Add(auditHostCacheTTL)}
					for _, a := range addrs {
						entry.ips = append(entry.ips, a.IP.String())
					}
				}
				c.entries[host] = entry
				c.mu.Unlock()
			}
		})
	}
	wg.Wait()
	c.mu.Lock()
	close(c.refreshing)
	c.refreshing = nil
	c.mu.Unlock()
	return nil
}

// panelPublicIPs is the last public IPv4/IPv6 pair a status lookup found for this
// panel; nodes see the panel's relayed traffic arrive from it.
var panelPublicIPs atomic.Pointer[[2]string]

// auditFleetIPs holds this panel's and its nodes' addresses: traffic from them is
// a relay or an admin test, never a place a client uses.
type auditFleetIPs map[string]struct{}

func cachedAuditFleetIPs(db *gorm.DB) (auditFleetIPs, error) {
	fleet := make(auditFleetIPs)
	if own := panelPublicIPs.Load(); own != nil {
		for _, ip := range own {
			fleet.add(ip)
		}
	}
	var addresses []string
	if err := db.Model(&model.Node{}).Pluck("address", &addresses).Error; err != nil {
		return nil, err
	}
	auditHostCache.mu.Lock()
	defer auditHostCache.mu.Unlock()
	for _, address := range addresses {
		host := strings.Trim(strings.TrimSpace(address), "[]")
		switch {
		case host == "":
		case net.ParseIP(host) != nil:
			fleet.add(host)
		default:
			for _, ip := range auditHostCache.entries[host].ips {
				fleet.add(ip)
			}
		}
	}
	return fleet, nil
}

const auditFleetSettingKey = "accessAuditFleetIPs"

func (s *AccessAuditService) currentAuditFleet(db *gorm.DB) (auditFleetIPs, error) {
	if err := auditHostCache.refresh(db); err != nil {
		return nil, err
	}
	auditIngestMu.Lock()
	defer auditIngestMu.Unlock()
	return reconcileAuditFleetLocked(db, s.GetConfig())
}

// Keep the last scored addresses with the alerts so a late lookup, a node edit
// or a restart rechecks both newly excluded and newly counted addresses.
func reconcileAuditFleetLocked(db *gorm.DB, cfg AuditConfig) (auditFleetIPs, error) {
	fleet, err := cachedAuditFleetIPs(db)
	if err != nil {
		return nil, err
	}
	var last model.Setting
	if err := db.Where("`key` = ?", auditFleetSettingKey).Limit(1).Find(&last).Error; err != nil {
		return nil, err
	}
	current := strings.Join(sortedStringKeys(fleet), ",")
	if last.Value == current {
		return fleet, nil
	}
	changed := maps.Clone(fleet)
	for ip := range strings.SplitSeq(last.Value, ",") {
		if ip == "" {
			continue
		}
		if _, ok := fleet[ip]; ok {
			delete(changed, ip)
		} else {
			changed[ip] = struct{}{}
		}
	}
	err = db.Transaction(func(tx *gorm.DB) error {
		var affected []struct{ Date, Email string }
		if err := tx.Model(&model.AccessAuditClientIP{}).Distinct("date", "email").Where("src_ip IN ?", sortedStringKeys(changed)).Scan(&affected).Error; err != nil {
			return err
		}
		pairs := make(map[auditPair]struct{}, len(affected))
		for _, row := range affected {
			pairs[auditPair{date: row.Date, email: row.Email}] = struct{}{}
		}
		if _, err := refreshAuditAlerts(tx, pairs, cfg, nil, fleet, nil); err != nil {
			return err
		}
		return upsertSettingKV(tx, auditFleetSettingKey, current)
	})
	return fleet, err
}

func (f auditFleetIPs) add(raw string) {
	if ip := net.ParseIP(strings.TrimSpace(raw)); ip != nil {
		f[ip.String()] = struct{}{}
	}
}

func (f auditFleetIPs) has(srcIP string) bool {
	ip := net.ParseIP(strings.TrimSpace(srcIP))
	if ip == nil {
		return false
	}
	_, ok := f[ip.String()]
	return ok
}

// auditAdminTestSourceKey widens IPv6 to the /64, inside which one device rotates
// its temporary addresses; IPv4 stays exact because carrier NAT is shared.
func auditAdminTestSourceKey(srcIP string) string {
	ip := net.ParseIP(strings.TrimSpace(srcIP))
	if ip == nil {
		return ""
	}
	if v4 := ip.To4(); v4 != nil {
		return v4.String()
	}
	return ip.Mask(net.CIDRMask(64, 128)).String() + "/64"
}

// auditOwnSources tells a client's own source IPs from fleet addresses and from
// addresses an admin test client used on the same day.
type auditOwnSources struct {
	fleet           auditFleetIPs
	adminTestByDate map[string]map[string]struct{}
}

func newAuditOwnSources(fleet auditFleetIPs, dayRows []model.AccessAuditClientIP, cfg AuditConfig, idMap *auditIdentityMap) auditOwnSources {
	own := auditOwnSources{fleet: fleet, adminTestByDate: make(map[string]map[string]struct{})}
	if len(cfg.AdminTestClients) == 0 {
		return own
	}
	adminTest := make(map[auditIdentityKey]bool)
	for _, r := range dayRows {
		key, _ := idMap.resolveRawKey(r.Email)
		isAdminTest, seen := adminTest[key]
		if !seen {
			isAdminTest = idMap.isAdminTestKey(cfg, key)
			adminTest[key] = isAdminTest
		}
		sourceKey := auditAdminTestSourceKey(r.SrcIP)
		if !isAdminTest || sourceKey == "" {
			continue
		}
		if own.adminTestByDate[r.Date] == nil {
			own.adminTestByDate[r.Date] = make(map[string]struct{})
		}
		own.adminTestByDate[r.Date][sourceKey] = struct{}{}
	}
	return own
}

// reason is why srcIP on date is not one of the client's places, or "" when it is.
func (o auditOwnSources) reason(date, srcIP string, adminTest bool) string {
	if o.fleet.has(srcIP) {
		return AuditOwnSourceFleet
	}
	if adminTest {
		return ""
	}
	if _, ok := o.adminTestByDate[date][auditAdminTestSourceKey(srcIP)]; ok {
		return AuditOwnSourceAdminTest
	}
	return ""
}

func (o auditOwnSources) clientRows(rows []model.AccessAuditClientIP, adminTest bool) []model.AccessAuditClientIP {
	return filterAuditRows(rows, func(r model.AccessAuditClientIP) bool {
		return o.reason(r.Date, r.SrcIP, adminTest) == ""
	})
}

func (o auditOwnSources) sharesAdminTestSource(r model.AccessAuditClientIP) bool {
	_, ok := o.adminTestByDate[r.Date][auditAdminTestSourceKey(r.SrcIP)]
	return ok
}

// Admin addresses apply across nodes. Resolve only their indexed email spellings,
// then check the actual identity again for case collisions between accounts.
func loadAuditOwnSourcesForRange(db *gorm.DB, fleet auditFleetIPs, startDate, endDate string, cfg AuditConfig, idMap *auditIdentityMap) (auditOwnSources, error) {
	var folds []string
	for _, entry := range cfg.AdminTestClients {
		key := auditIdentityKey{rawLower: auditIdentityFold(entry)}
		if id, ok := parseAuditAccountID(entry); ok {
			key = auditIdentityKey{accountID: id}
		}
		if idMap.isAdminTestKey(cfg, key) {
			folds = append(folds, idMap.foldedSpellingsForKey(key)...)
		}
	}
	emails, err := auditEmailSpellings(db, auditClientIPsTable, folds)
	if err != nil {
		return auditOwnSources{}, err
	}
	var rows []model.AccessAuditClientIP
	if len(emails) > 0 {
		if err := db.Select("date", "email", "src_ip").Where("email IN ? AND date >= ? AND date <= ?", emails, startDate, endDate).Find(&rows).Error; err != nil {
			return auditOwnSources{}, err
		}
	}
	return newAuditOwnSources(fleet, rows, cfg, idMap), nil
}
