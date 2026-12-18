package service

import (
	"context"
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
	AuditOwnSourceFleet         = "fleet"
	AuditOwnSourceTrustedClient = "trustedClient"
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
	mu      sync.Mutex
	entries map[string]auditHostCacheEntry
}

var auditHostCache = newAuditHostCache()

func newAuditHostCache() *auditHostCacheMap {
	return &auditHostCacheMap{entries: make(map[string]auditHostCacheEntry)}
}

func (c *auditHostCacheMap) resolve(host string) []string {
	now := time.Now()
	c.mu.Lock()
	cached, ok := c.entries[host]
	c.mu.Unlock()
	if ok && now.Before(cached.expires) {
		return cached.ips
	}

	ctx, cancel := context.WithTimeout(context.Background(), auditHostLookupTimeout)
	defer cancel()
	addrs, err := auditHostResolver.LookupIPAddr(ctx, host)
	entry := auditHostCacheEntry{ips: cached.ips, expires: now.Add(auditHostRetryTTL)}
	if err == nil {
		entry = auditHostCacheEntry{expires: now.Add(auditHostCacheTTL)}
		for _, a := range addrs {
			entry.ips = append(entry.ips, a.IP.String())
		}
	}
	c.mu.Lock()
	c.entries[host] = entry
	c.mu.Unlock()
	return entry.ips
}

// panelPublicIPs is the last public IPv4/IPv6 pair a status lookup found for this
// panel; nodes see the panel's relayed traffic arrive from it.
var panelPublicIPs atomic.Pointer[[2]string]

// auditFleetIPs holds this panel's and its nodes' addresses: traffic from them is
// a relay or an admin test, never a place a client uses.
type auditFleetIPs map[string]struct{}

func loadAuditFleetIPs(db *gorm.DB) (auditFleetIPs, error) {
	fleet := make(auditFleetIPs)
	if own := panelPublicIPs.Load(); own != nil {
		for _, ip := range own {
			fleet.add(ip)
		}
	}
	if db == nil {
		return fleet, nil
	}
	var addresses []string
	if err := db.Model(&model.Node{}).Pluck("address", &addresses).Error; err != nil {
		return nil, err
	}
	for _, address := range addresses {
		host := strings.Trim(strings.TrimSpace(address), "[]")
		switch {
		case host == "":
		case net.ParseIP(host) != nil:
			fleet.add(host)
		default:
			for _, ip := range auditHostCache.resolve(host) {
				fleet.add(ip)
			}
		}
	}
	return fleet, nil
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

// auditTrustedSourceKey widens IPv6 to the /64, inside which one device rotates
// its temporary addresses; IPv4 stays exact because carrier NAT is shared.
func auditTrustedSourceKey(srcIP string) string {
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
// addresses a trusted client (the admin) used on the same day.
type auditOwnSources struct {
	fleet         auditFleetIPs
	trustedByDate map[string]map[string]struct{}
}

func newAuditOwnSources(fleet auditFleetIPs, dayRows []model.AccessAuditClientIP, cfg AuditConfig, idMap *auditIdentityMap) auditOwnSources {
	own := auditOwnSources{fleet: fleet, trustedByDate: make(map[string]map[string]struct{})}
	if len(cfg.TrustedClients) == 0 {
		return own
	}
	trusted := make(map[auditIdentityKey]bool)
	for _, r := range dayRows {
		key, _ := idMap.resolveRawKey(r.Email)
		isTrusted, seen := trusted[key]
		if !seen {
			isTrusted = idMap.isTrustedKey(cfg, key)
			trusted[key] = isTrusted
		}
		sourceKey := auditTrustedSourceKey(r.SrcIP)
		if !isTrusted || sourceKey == "" {
			continue
		}
		if own.trustedByDate[r.Date] == nil {
			own.trustedByDate[r.Date] = make(map[string]struct{})
		}
		own.trustedByDate[r.Date][sourceKey] = struct{}{}
	}
	return own
}

// reason is why srcIP on date is not one of the client's places, or "" when it is.
func (o auditOwnSources) reason(date, srcIP string, clientTrusted bool) string {
	if o.fleet.has(srcIP) {
		return AuditOwnSourceFleet
	}
	if clientTrusted {
		return ""
	}
	if _, ok := o.trustedByDate[date][auditTrustedSourceKey(srcIP)]; ok {
		return AuditOwnSourceTrustedClient
	}
	return ""
}

func (o auditOwnSources) clientRows(rows []model.AccessAuditClientIP, clientTrusted bool) []model.AccessAuditClientIP {
	return filterAuditRows(rows, func(r model.AccessAuditClientIP) bool {
		return o.reason(r.Date, r.SrcIP, clientTrusted) == ""
	})
}

func (o auditOwnSources) sharesTrustedSource(r model.AccessAuditClientIP) bool {
	_, ok := o.trustedByDate[r.Date][auditTrustedSourceKey(r.SrcIP)]
	return ok
}

// loadAuditOwnSourcesForRange reads every client's rows in the range, since a
// trusted client's addresses decide which of another client's sources count.
func loadAuditOwnSourcesForRange(db *gorm.DB, fleet auditFleetIPs, startDate, endDate string, cfg AuditConfig, idMap *auditIdentityMap) (auditOwnSources, error) {
	var rows []model.AccessAuditClientIP
	if len(cfg.TrustedClients) > 0 {
		if err := db.Where("date >= ? AND date <= ?", startDate, endDate).Find(&rows).Error; err != nil {
			return auditOwnSources{}, err
		}
	}
	return newAuditOwnSources(fleet, rows, cfg, idMap), nil
}
