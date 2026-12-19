package service

import (
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

type nodeRenewalOwner uint8

const (
	// renewalRefused: an account. The node's period is not adopted.
	renewalRefused nodeRenewalOwner = iota
	renewalByNode
	// renewalStopped: a manual stop rolls its period, as a local one does, and stays off.
	renewalStopped
	// renewalByLocal: a mixed client rolls through the local writer, even if the node
	// reports first, or its local settings and runtime would stay behind.
	renewalByLocal
)

// opened reports whether this call opened the local window; a truncated catch-up does not.
func (s *InboundService) prepareNodeRenewal(tx *gorm.DB, batch *trafficMutationBatch, row *xray.ClientTraffic, now int64) (owner nodeRenewalOwner, opened bool, err error) {
	var rec model.ClientRecord
	err = tx.Where("email = ?", row.Email).First(&rec).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return renewalByNode, false, nil
	}
	if err != nil || rec.AccountID != nil {
		return renewalRefused, false, err
	}
	var local int64
	if err := tx.Table("client_inbounds ci").Joins("JOIN inbounds i ON i.id=ci.inbound_id").Where("ci.client_id=? AND i.node_id IS NULL", rec.Id).Count(&local).Error; err != nil {
		return renewalRefused, false, err
	}
	if local > 0 {
		if row.ExpiryTime < now {
			var count int64
			_, count, err = s.renewLocalPeriods(tx, batch, []*xray.ClientTraffic{row}, now)
			opened = count > 0
		}
		return renewalByLocal, opened, err
	}
	if !rec.Enable && !rec.AutoDisabled {
		return renewalStopped, false, nil
	}
	return renewalByNode, false, nil
}

// liftRenewedClientInbounds writes an adopted period into every inbound of the client, so a
// sibling node's reconcile and the subscriptions stop serving the closed one.
func liftRenewedClientInbounds(tx *gorm.DB, row *xray.ClientTraffic) error {
	var ids []int
	if err := tx.Table("client_inbounds ci").Joins("JOIN clients c ON c.id = ci.client_id").
		Where("c.email = ?", row.Email).Pluck("ci.inbound_id", &ids).Error; err != nil {
		return err
	}
	lift := map[string]*xray.ClientTraffic{row.Email: row}
	for _, id := range ids {
		var ib model.Inbound
		if err := tx.Where("id = ?", id).First(&ib).Error; err != nil {
			return err
		}
		lifted, changed := liftClientLifecycleInSettings(ib.Settings, lift)
		if !changed {
			continue
		}
		stored, err := model.EncryptInboundSettings(lifted)
		if err != nil {
			return err
		}
		if err := tx.Model(&model.Inbound{}).Where("id = ?", id).Update("settings", stored).Error; err != nil {
			return err
		}
	}
	InvalidateSubData()
	return nil
}

func deployedClientPeriods(inbounds []*model.Inbound) map[string]*xray.ClientTraffic {
	out := map[string]*xray.ClientTraffic{}
	for _, ib := range inbounds {
		for i := range ib.ClientStats {
			row := &ib.ClientStats[i]
			if row.ExpiryTime > 0 && (row.Reset > 0 || row.ResetDay > 0 || row.ResetWeekday > 0) {
				out[row.Email] = row
			}
		}
	}
	return out
}

func sameRenewalPlan(c model.Client, row *xray.ClientTraffic) bool {
	return c.Reset == row.Reset && c.ResetDay == row.ResetDay && c.ResetWeekday == row.ResetWeekday && c.ResetMax == row.ResetMax
}

// A full inbound replaces every sibling. Keep each node's own period until
// its renewal transaction has advanced both the deadline and the counters.
func protectRenewalPush(tx *gorm.DB, ib *model.Inbound, deployed map[string]*xray.ClientTraffic) error {
	if len(deployed) == 0 {
		return nil
	}
	clients, err := ParseInboundSettingsClients(ib.Settings)
	if err != nil {
		return nil
	}
	now := time.Now().UnixMilli()
	overrides := make(map[string]*xray.ClientTraffic)
	location := sync.OnceValue(renewalLocation)
	for _, c := range clients {
		node := deployed[c.Email]
		if node == nil || !sameRenewalPlan(c, node) || c.ExpiryTime <= 0 || min(node.ExpiryTime, c.ExpiryTime) > now {
			continue
		}
		var master xray.ClientTraffic
		var rec model.ClientRecord
		err := tx.Where("email = ?", c.Email).First(&master).Error
		if err == nil {
			err = tx.Where("email = ?", c.Email).First(&rec).Error
		}
		if errors.Is(err, gorm.ErrRecordNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if rec.AccountID != nil {
			continue
		}
		held := func() (bool, error) {
			holds, err := renewalHolds(tx, []xray.ClientTraffic{master}, now)
			return holds[c.Email], err
		}
		keep := *node
		switch {
		case node.ExpiryTime > master.ExpiryTime && node.ResetCount > master.ResetCount && validRenewal(&master) &&
			(master.ResetMax == 0 || node.ResetCount <= master.ResetMax):
			// A new node may have counted from zero. Its live deadline cannot override
			// a stop when the master's remaining allowance runs out during catch-up.
			if !rec.Enable && rec.AutoDisabled && node.ExpiryTime > now && !renewsPastNow(&master, now, location()) {
				continue
			}
			keep.Enable = node.Enable && (rec.Enable || rec.AutoDisabled)
		case node.ExpiryTime < master.ExpiryTime && node.ResetCount < master.ResetCount && validRenewal(node):
			// A lagging node rolls its own period, unless the master stopped the client in its
			// newer one: that stop goes out with the newer period, which the node keeps through.
			if !master.Enable || !rec.Enable {
				ok, err := held()
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
			}
		case node.ExpiryTime == master.ExpiryTime && c.ExpiryTime < master.ExpiryTime:
			// Settings written before an adopted renewal reached this inbound.
			keep = master
		case node.ExpiryTime == master.ExpiryTime && !rec.Enable && rec.AutoDisabled:
			ok, err := held()
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		default:
			continue
		}
		overrides[c.Email] = &keep
	}
	ib.Settings, _ = liftClientLifecycleInSettings(ib.Settings, overrides)
	return nil
}

// A master push cannot roll this panel's periods: it may carry one already renewed
// past, or the master's next one before this writer reset the counters for it.
func (s *InboundService) keepRenewedClientPeriods(tx *gorm.DB, ib *model.Inbound) error {
	clients, err := ParseInboundSettingsClients(ib.Settings)
	if err != nil {
		return nil
	}
	now := time.Now().UnixMilli()
	pushed := map[string]model.Client{}
	var emails []string
	for _, c := range clients {
		if c.ExpiryTime > 0 && (c.Reset > 0 || c.ResetDay > 0 || c.ResetWeekday > 0) {
			emails = append(emails, c.Email)
			pushed[c.Email] = c
		}
	}
	loc := renewalLocation()
	keep := map[string]*xray.ClientTraffic{}
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		var rows []xray.ClientTraffic
		if err := tx.Where("email IN ?", batch).Find(&rows).Error; err != nil {
			return err
		}
		for i := range rows {
			row := &rows[i]
			c := pushed[row.Email]
			if !sameRenewalPlan(c, row) || !c.Enable && s.MasterRenewalBlocks[c.Email] {
				continue
			}
			switch {
			case c.ExpiryTime <= now && row.ResetCount > 0 && row.ExpiryTime > c.ExpiryTime &&
				renewedFrom(row, c.ExpiryTime, loc, !s.MasterRenewalHolds[c.Email]):
				// An older master cannot tell its stale expiry disable from a stop; a newer one
				// lists the placeholders, and its other stops hold without re-renewing here.
				if s.MasterRenewalHolds != nil && !s.MasterRenewalHolds[c.Email] {
					row.Enable = c.Enable
				}
			case c.ExpiryTime > now && row.ExpiryTime <= now && validRenewal(row) && renewedExpiry(row, now, loc) == c.ExpiryTime:
				row.Enable = c.Enable
			default:
				continue
			}
			keep[row.Email] = row
		}
	}
	ib.Settings, _ = liftClientLifecycleInSettings(ib.Settings, keep)
	return nil
}

// markPushedStops records which of a master push's stopped clients a renewal here may lift:
// only an automatic stop of the period this panel is in, never one of a period still ahead.
func (s *InboundService) markPushedStops(tx *gorm.DB, pushed, saved string) error {
	sent, err := ParseInboundSettingsClients(pushed)
	if err != nil {
		return nil
	}
	stored, err := ParseInboundSettingsClients(saved)
	if err != nil {
		return nil
	}
	kept := make(map[string]model.Client, len(stored))
	for _, c := range stored {
		kept[c.Email] = c
	}
	var stops []model.Client
	var emails []string
	var blocked, unblocked []string
	for _, c := range sent {
		k, ok := kept[c.Email]
		if !ok {
			continue
		}
		if !c.Enable && !k.Enable && s.MasterRenewalBlocks[c.Email] {
			blocked = append(blocked, c.Email)
			continue
		}
		unblocked = append(unblocked, c.Email)
		if !k.Enable && (c.Reset > 0 || c.ResetDay > 0 || c.ResetWeekday > 0) {
			stops = append(stops, c)
			emails = append(emails, c.Email)
		}
	}
	for _, batch := range chunkStrings(blocked, sqlInChunk) {
		if err := tx.Model(&model.ClientRecord{}).Where("email IN ? AND account_id IS NULL", batch).
			UpdateColumns(map[string]any{"auto_disabled": false, "master_renewal_blocked": true}).Error; err != nil {
			return err
		}
	}
	for _, batch := range chunkStrings(unblocked, sqlInChunk) {
		if err := tx.Model(&model.ClientRecord{}).Where("email IN ? AND master_renewal_blocked", batch).
			UpdateColumn("master_renewal_blocked", false).Error; err != nil {
			return err
		}
	}
	spent := map[string]bool{}
	if s.MasterRenewalHolds == nil {
		for _, batch := range chunkStrings(emails, sqlInChunk) {
			var page []string
			if err := tx.Model(&xray.ClientTraffic{}).Where("email IN ? AND total > 0 AND up + down >= total", batch).
				Pluck("email", &page).Error; err != nil {
				return err
			}
			for _, e := range page {
				spent[e] = true
			}
		}
	}
	var auto, deliberate []string
	for _, c := range stops {
		samePeriod := kept[c.Email].ExpiryTime == c.ExpiryTime
		lifted := s.MasterRenewalHolds[c.Email] || samePeriod && s.MasterAutoStops[c.Email]
		if s.MasterRenewalHolds == nil {
			// An older master names neither: judge as renewal did before, in the pushed period.
			lifted = samePeriod && (spent[c.Email] || c.ExpiryTime > 0 && c.UpdatedAt >= c.ExpiryTime/1000*1000)
		}
		if lifted {
			auto = append(auto, c.Email)
		} else {
			deliberate = append(deliberate, c.Email)
		}
	}
	for value, emails := range map[bool][]string{true: auto, false: deliberate} {
		for _, batch := range chunkStrings(emails, sqlInChunk) {
			if err := tx.Model(&model.ClientRecord{}).Where("email IN ? AND account_id IS NULL", batch).
				UpdateColumn("auto_disabled", value).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

func renewedExpiry(row *xray.ClientTraffic, now int64, loc *time.Location) int64 {
	expiry, _ := catchUpClientRenewal(row, now+1, loc)
	return expiry
}

// renewedFrom reports whether row's deadline follows from closed by its own renewals.
// Aligned also requires closed to sit on a day or weekday boundary, which no mid-cycle date does.
func renewedFrom(row *xray.ClientTraffic, closed int64, loc *time.Location, aligned bool) bool {
	expiry := canonicalRenewalExpiry(closed, row.Reset, row.ResetDay, row.ResetWeekday, loc)
	if aligned && (row.ResetDay > 0 || row.ResetWeekday > 0) &&
		nextClientRenewal(expiry-1, row.Reset, row.ResetDay, row.ResetWeekday, loc) != expiry {
		return false
	}
	for range min(row.ResetCount, maxRenewedFromSteps) {
		next := nextClientRenewal(expiry, row.Reset, row.ResetDay, row.ResetWeekday, loc)
		if next <= expiry || next > row.ExpiryTime {
			return false
		}
		if expiry = next; expiry == row.ExpiryTime {
			return true
		}
	}
	return false
}

const maxRenewedFromSteps = 10000

// The node advances its own expiry, count and counters in one transaction.
// Zero cursors count its first new-period snapshot even after a long outage.
func startRenewalWindow(tx *gorm.DB, emails []string, mutations *trafficMutationBatch, source int) error {
	if len(emails) == 0 {
		return nil
	}
	if err := adjustGroupBaselinesForRemovedTraffic(tx, emails); err != nil {
		return err
	}
	if err := clearGlobalTraffic(tx, emails...); err != nil {
		return err
	}
	pairs, err := hostingNodeEmails(tx, emails)
	if err != nil {
		return err
	}
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		if err := tx.Where("email IN ?", batch).Delete(&model.NodeClientTraffic{}).Error; err != nil {
			return err
		}
		// Any older queued reset is superseded. Replaying it could wipe the fresh period.
		if err := tx.Where("email IN ?", batch).Delete(&model.NodePendingReset{}).Error; err != nil {
			return err
		}
		if err := tx.Model(&model.ClientRecord{}).Where("email IN ? AND auto_disabled = ?", batch, true).UpdateColumn("auto_disabled", false).Error; err != nil {
			return err
		}
	}
	var rows []model.NodeClientTraffic
	for _, pair := range pairs {
		if pair.NodeId == source {
			continue
		}
		mutations.addNode(pair.NodeId)
		rows = append(rows, model.NodeClientTraffic{NodeId: pair.NodeId, Email: pair.Email})
	}
	if len(rows) == 0 {
		return nil
	}
	return tx.CreateInBatches(rows, 200).Error
}

func validRenewal(t *xray.ClientTraffic) bool {
	return t.ExpiryTime > 0 && t.Reset >= 0 && t.ResetCount >= 0 && (t.ResetMax == 0 || t.ResetMax > t.ResetCount) &&
		(t.Reset > 0 || t.ResetDay > 0 || t.ResetWeekday > 0) &&
		validateClientRenewal(model.Client{Reset: t.Reset, ResetDay: t.ResetDay, ResetWeekday: t.ResetWeekday}) == nil
}

// Never extend access on the master while waiting. After a missed sync window
// retire the local listing too, without sending the expired lifecycle to the node.
const renewalSyncWait = 2 * time.Minute

// renewalHolds picks the expired rows whose stop waits on a node's own renewal: node-only,
// no account, no manual stop, a schedule that reaches past now, and quota left everywhere.
func renewalHolds(tx *gorm.DB, rows []xray.ClientTraffic, now int64) (map[string]bool, error) {
	var candidates []string
	for i := range rows {
		r := &rows[i]
		if r.ExpiryTime <= now && validRenewal(r) && (r.Total <= 0 || r.Up+r.Down < r.Total) {
			candidates = append(candidates, r.Email)
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	held := make(map[string]bool)
	for _, batch := range chunkStrings(candidates, sqlInChunk) {
		var eligible []string
		err := tx.Raw(`SELECT c.email FROM clients c JOIN client_traffics t ON t.email=c.email
 JOIN client_inbounds ci ON ci.client_id=c.id JOIN inbounds i ON i.id=ci.inbound_id
 WHERE c.email IN ? AND c.account_id IS NULL AND (c.enable OR c.auto_disabled)
 AND NOT EXISTS (SELECT 1 FROM client_global_traffics g WHERE g.email=t.email AND t.total>0 AND g.updated_at>=? AND g.up+g.down>=t.total)
 GROUP BY c.email HAVING COUNT(*)=COUNT(i.node_id)`, batch, globalTrafficFreshSince(tx.NowFunc())).Scan(&eligible).Error
		if err != nil {
			return nil, err
		}
		for _, e := range eligible {
			held[e] = true
		}
	}
	loc := renewalLocation()
	for i := range rows {
		r := &rows[i]
		if held[r.Email] && !renewsPastNow(r, now, loc) {
			delete(held, r.Email)
		}
	}
	return held, nil
}

// renewsPastNow reports whether row's own schedule, within its prepaid cap, has a period
// that reaches past now: only such a client can come back through a renewal.
func renewsPastNow(row *xray.ClientTraffic, now int64, loc *time.Location) bool {
	return validRenewal(row) && (row.ExpiryTime > now || renewedExpiry(row, now, loc) > now)
}

func renewalLocation() *time.Location {
	loc, err := (&SettingService{}).GetTimeLocation()
	if err != nil || loc == nil {
		return time.UTC
	}
	return loc
}

// RenewalHeldEmails distinguishes placeholders, liftable automatic stops and stops
// that must not roll forward even when the node has no history of the client's plan.
func RenewalHeldEmails(ib *model.Inbound) (held, autoStopped, blocked []string, err error) {
	clients, err := ParseInboundSettingsClients(ib.Settings)
	if err != nil || len(clients) == 0 {
		return []string{}, []string{}, []string{}, nil
	}
	emails := make([]string, 0, len(clients))
	for _, c := range clients {
		emails = append(emails, c.Email)
	}
	db := database.GetDB()
	var rows []xray.ClientTraffic
	standalone := map[string]bool{}
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		var page []xray.ClientTraffic
		if err := db.Where("email IN ?", batch).Find(&page).Error; err != nil {
			return nil, nil, nil, err
		}
		rows = append(rows, page...)
		var stopped []struct {
			Email      string
			Standalone bool
		}
		err := db.Model(&model.ClientRecord{}).Select("email, account_id IS NULL AS standalone").
			Where("email IN ? AND enable = ? AND (auto_disabled OR account_id IS NOT NULL)", batch, false).
			Scan(&stopped).Error
		if err != nil {
			return nil, nil, nil, err
		}
		for _, stop := range stopped {
			standalone[stop.Email] = stop.Standalone
		}
	}
	now := time.Now().UnixMilli()
	holds, err := renewalHolds(db, rows, now)
	if err != nil {
		return nil, nil, nil, err
	}
	// A node renewal lifts a listed stop, so list only what the master would renew too.
	auto := map[string]bool{}
	if len(standalone) > 0 {
		loc := renewalLocation()
		for i := range rows {
			r := &rows[i]
			if standalone[r.Email] && renewsPastNow(r, now, loc) {
				auto[r.Email] = true
			}
		}
	}
	held, autoStopped = make([]string, 0, len(holds)), make([]string, 0, len(auto))
	blocked = []string{}
	for _, c := range clients {
		if holds[c.Email] {
			held = append(held, c.Email)
		}
		if auto[c.Email] {
			autoStopped = append(autoStopped, c.Email)
		} else if _, stopped := standalone[c.Email]; stopped && !c.Enable && (c.Reset > 0 || c.ResetDay > 0 || c.ResetWeekday > 0) {
			blocked = append(blocked, c.Email)
		}
	}
	return held, autoStopped, blocked, nil
}

func init() {
	runtime.SetRenewalHoldsProvider(RenewalHeldEmails)
}

// ParseRenewalHolds reads one of a master's email lists; one that does not parse counts as absent.
func ParseRenewalHolds(raw string) map[string]bool {
	var emails []string
	if json.Unmarshal([]byte(raw), &emails) != nil {
		return nil
	}
	held := make(map[string]bool, len(emails))
	for _, e := range emails {
		held[e] = true
	}
	return held
}
