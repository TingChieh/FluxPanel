package service

import (
	"context"
	"database/sql"
	"maps"
	"math/big"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
)

const (
	// landingExportMaxAge bounds how far back one export scans the hourly ledger.
	landingExportMaxAge = 7 * 24 * time.Hour
	// nodeLandingSplitWindow is how long an hour keeps following the node's shares; older
	// hours keep their last split, so a node offline longer is never back-filled.
	nodeLandingSplitWindow = 48 * time.Hour
	nodeLandingPullTimeout = 20 * time.Second
)

// ExportLandingTraffic returns this panel's own per-landing client traffic from sinceHour
// on, flushed and pending alike, for a master splitting the node traffic it booked.
func (s *TrafficAnalyticsService) ExportLandingTraffic(sinceHour int64) (entity.TrafficLandingExport, error) {
	exp := entity.TrafficLandingExport{SinceHour: sinceHour, Rows: []entity.TrafficLandingExportRow{}}
	if sinceHour <= 0 || sinceHour < time.Now().Add(-landingExportMaxAge).Unix() {
		return exp, ErrInvalidTrafficQuery
	}
	type rowKey struct {
		hour           int64
		email, landing string
	}
	merged := map[rowKey]TrafficDelta{}
	err := WithTrafficLedgerReadLock(func() error {
		var rows []model.TrafficHourly
		if err := database.GetDB().Where("node_id = 0 AND email <> '' AND hour_bucket >= ?", sinceHour).Find(&rows).Error; err != nil {
			return err
		}
		for _, r := range rows {
			k := rowKey{r.HourBucket, r.Email, r.LandingTag}
			d := merged[k]
			merged[k] = TrafficDelta{Up: d.Up + r.Up, Down: d.Down + r.Down}
		}
		for k, p := range SnapshotPendingTraffic() {
			if k.NodeId != 0 || k.Email == "" || k.HourBucket < sinceHour {
				continue
			}
			mk := rowKey{k.HourBucket, k.Email, k.LandingTag}
			d := merged[mk]
			merged[mk] = TrafficDelta{Up: d.Up + p.Up, Down: d.Down + p.Down}
		}
		return nil
	})
	if err != nil {
		return exp, err
	}
	for k, d := range merged {
		exp.Rows = append(exp.Rows, entity.TrafficLandingExportRow{HourBucket: k.hour, Email: k.email, LandingTag: k.landing, Up: d.Up, Down: d.Down})
	}
	return exp, nil
}

// ApplyNodeLandingSplit re-splits the master's whole total for each (hour, client) the node
// reported by the node's landing shares, so a repeat changes nothing and new bytes join in.
func (s *TrafficAnalyticsService) ApplyNodeLandingSplit(nodeID int, exp entity.TrafficLandingExport) error {
	type hourClient struct {
		hour  int64
		email string
	}
	shares := map[hourClient]map[string]TrafficDelta{}
	for _, r := range exp.Rows {
		if r.Email == "" || r.HourBucket < exp.SinceHour || (r.Up <= 0 && r.Down <= 0) {
			continue
		}
		k := hourClient{r.HourBucket, r.Email}
		if shares[k] == nil {
			shares[k] = map[string]TrafficDelta{}
		}
		d := shares[k][r.LandingTag]
		shares[k][r.LandingTag] = TrafficDelta{Up: d.Up + max(r.Up, 0), Down: d.Down + max(r.Down, 0)}
	}
	return submitTrafficWriteBackground(func() error {
		trafficLedgerReadMu.Lock()
		defer trafficLedgerReadMu.Unlock()
		return database.GetDB().Transaction(func(tx *gorm.DB) error {
			var rows []model.TrafficHourly
			if err := tx.Where("node_id = ? AND email <> '' AND hour_bucket >= ?", nodeID, exp.SinceHour).Find(&rows).Error; err != nil {
				return err
			}
			totals := map[hourClient]TrafficDelta{}
			current := map[hourClient]map[string]TrafficDelta{}
			ids := map[hourClient][]uint{}
			for _, r := range rows {
				k := hourClient{r.HourBucket, r.Email}
				if shares[k] == nil {
					continue
				}
				d := totals[k]
				totals[k] = TrafficDelta{Up: d.Up + r.Up, Down: d.Down + r.Down}
				if current[k] == nil {
					current[k] = map[string]TrafficDelta{}
				}
				c := current[k][r.LandingTag]
				current[k][r.LandingTag] = TrafficDelta{Up: c.Up + r.Up, Down: c.Down + r.Down}
				ids[k] = append(ids[k], r.Id)
			}
			for k, total := range totals {
				split := splitByShares(total, shares[k])
				maps.DeleteFunc(split, func(_ string, d TrafficDelta) bool { return d.Up == 0 && d.Down == 0 })
				// Every pull re-splits the whole window; an unchanged hour keeps its rows.
				if maps.Equal(split, current[k]) {
					continue
				}
				if err := tx.Where("id IN ?", ids[k]).Delete(&model.TrafficHourly{}).Error; err != nil {
					return err
				}
				for landing, d := range split {
					row := model.TrafficHourly{HourBucket: k.hour, NodeId: nodeID, Email: k.email, LandingTag: landing, Up: d.Up, Down: d.Down}
					if err := tx.Create(&row).Error; err != nil {
						return err
					}
				}
			}
			return nil
		})
	})
}

// splitByShares divides total across the landings in proportion to shares, separately
// for up and down; rounding remainders and unshared bytes stay unattributed ("").
func splitByShares(total TrafficDelta, shares map[string]TrafficDelta) map[string]TrafficDelta {
	var shareUp, shareDown int64
	for _, d := range shares {
		shareUp += d.Up
		shareDown += d.Down
	}
	out := map[string]TrafficDelta{}
	restUp, restDown := total.Up, total.Down
	for landing, d := range shares {
		if landing == "" {
			continue
		}
		up := proportion(total.Up, d.Up, shareUp)
		down := proportion(total.Down, d.Down, shareDown)
		out[landing] = TrafficDelta{Up: up, Down: down}
		restUp -= up
		restDown -= down
	}
	out[""] = TrafficDelta{Up: restUp, Down: restDown}
	return out
}

// proportion is floor(total*part/whole) without overflowing int64 on large byte counts.
func proportion(total, part, whole int64) int64 {
	if whole <= 0 || part <= 0 || total <= 0 {
		return 0
	}
	return new(big.Int).Div(new(big.Int).Mul(big.NewInt(total), big.NewInt(part)), big.NewInt(whole)).Int64()
}

// PullNodeLandingSplits re-splits every node hour in the window from the node's current shares,
// so an exit the node reports late still corrects an hour that was already split.
func (s *TrafficAnalyticsService) PullNodeLandingSplits(ctx context.Context) {
	mgr := runtime.GetManager()
	db := database.GetDB()
	if mgr == nil || db == nil {
		return
	}
	nodes, err := (&NodeService{}).GetAll()
	if err != nil {
		logger.Warning("landing split: load nodes failed:", err)
		return
	}
	floor := time.Now().Add(-nodeLandingSplitWindow).UTC().Truncate(time.Hour).Unix()
	for _, n := range nodes {
		if !n.Enable || n.Status != "online" {
			continue
		}
		var since sql.NullInt64
		if err := db.Model(&model.TrafficHourly{}).
			Where("node_id = ? AND email <> '' AND hour_bucket >= ?", n.Id, floor).
			Select("MIN(hour_bucket)").Scan(&since).Error; err != nil || !since.Valid {
			continue
		}
		if err := s.pullNodeLandingSplit(ctx, mgr, n, since.Int64); err != nil {
			if strings.Contains(err.Error(), "HTTP 404") {
				logger.Debug("landing split: node", n.Name, "has no landing export yet")
				continue
			}
			logger.Warning("landing split: pull from node", n.Name, "failed:", err)
		}
	}
}

func (s *TrafficAnalyticsService) pullNodeLandingSplit(ctx context.Context, mgr *runtime.Manager, n *model.Node, sinceHour int64) error {
	remote, err := mgr.RemoteFor(n)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, nodeLandingPullTimeout)
	defer cancel()
	exp, err := remote.FetchLandingExport(cctx, sinceHour)
	if err != nil {
		return err
	}
	return s.ApplyNodeLandingSplit(n.Id, *exp)
}
