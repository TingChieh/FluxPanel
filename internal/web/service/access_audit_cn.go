package service

import (
	"maps"
	"net/netip"
	"slices"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/logger"
)

// One proxied China app retries over a few sites; global mode proxies them all.
// Site variety separates the two where raw hit counts cannot.
const (
	auditGlobalModeMinCNSites  = 20
	auditGlobalModeMinCNShare  = 20 // percent of the day's hits
	auditCNGeodataCategory     = "cn"
	auditCNGeositeDatabaseName = "geosite.dat"
	auditCNGeoipDatabaseName   = "geoip.dat"
)

// auditCNTargets returns the destinations in rows that geosite:cn or geoip:cn covers.
// A missing database only costs the marks, never the audit read.
func auditCNTargets(rows []model.AccessAuditDaily) map[string]struct{} {
	seen := make(map[string]struct{})
	for _, r := range rows {
		seen[r.Domain] = struct{}{}
	}
	targets := slices.Collect(maps.Keys(seen))
	hits := make(map[string]struct{})
	if len(targets) == 0 {
		return hits
	}
	for _, name := range [...]string{auditCNGeositeDatabaseName, auditCNGeoipDatabaseName} {
		matched, err := assetStore().Match(name, auditCNGeodataCategory, targets)
		if err != nil {
			logger.Warningf("audit: China targets are not marked from %s: %v", name, err)
			continue
		}
		maps.Copy(hits, matched)
	}
	return hits
}

type auditCNDay struct {
	hits   int64
	cnHits int64
	sites  map[string]struct{}
}

// auditCNUsage tracks one client's China traffic per day.
type auditCNUsage struct {
	days map[string]*auditCNDay
}

func newAuditCNUsage() auditCNUsage {
	return auditCNUsage{days: make(map[string]*auditCNDay)}
}

func (u auditCNUsage) add(r model.AccessAuditDaily, cnTargets map[string]struct{}) {
	day, ok := u.days[r.Date]
	if !ok {
		day = &auditCNDay{sites: make(map[string]struct{})}
		u.days[r.Date] = day
	}
	day.hits += r.HitCount
	if _, isCN := cnTargets[r.Domain]; !isCN {
		return
	}
	day.cnHits += r.HitCount
	if _, err := netip.ParseAddr(r.Domain); err != nil {
		day.sites[r.RootDomain] = struct{}{}
	}
}

// globalModeDates lists the days whose traffic looks like a client in global mode.
func (u auditCNUsage) globalModeDates() []string {
	dates := []string{}
	for date, day := range u.days {
		if len(day.sites) >= auditGlobalModeMinCNSites && day.cnHits*100 >= day.hits*auditGlobalModeMinCNShare {
			dates = append(dates, date)
		}
	}
	slices.Sort(dates)
	return dates
}
