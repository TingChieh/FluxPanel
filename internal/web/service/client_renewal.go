package service

import (
	"errors"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

type nodeRenewalOwner uint8

const (
	// renewalRefused: an account or a manual stop. The node's period is not adopted.
	renewalRefused nodeRenewalOwner = iota
	renewalByNode
	// renewalByLocal: a mixed client rolls through the local writer, even if the node
	// reports first, or its local settings and runtime would stay behind.
	renewalByLocal
)

func (s *InboundService) prepareNodeRenewal(tx *gorm.DB, batch *trafficMutationBatch, row *xray.ClientTraffic, now int64) (nodeRenewalOwner, error) {
	var rec model.ClientRecord
	err := tx.Where("email = ?", row.Email).First(&rec).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return renewalByNode, nil
	}
	if err != nil {
		return renewalRefused, err
	}
	if rec.AccountID != nil || (!rec.Enable && !rec.AutoDisabled) {
		return renewalRefused, nil
	}
	var local int64
	if err := tx.Table("client_inbounds ci").Joins("JOIN inbounds i ON i.id=ci.inbound_id").Where("ci.client_id=? AND i.node_id IS NULL", rec.Id).Count(&local).Error; err != nil {
		return renewalRefused, err
	}
	if local == 0 {
		return renewalByNode, nil
	}
	if row.ExpiryTime < now {
		_, _, err = s.renewLocalPeriods(tx, batch, []*xray.ClientTraffic{row}, now)
	}
	return renewalByLocal, err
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
	for _, c := range clients {
		node := deployed[c.Email]
		if node == nil || !sameRenewalPlan(c, node) || c.ExpiryTime <= 0 || min(node.ExpiryTime, c.ExpiryTime) > now {
			continue
		}
		var master xray.ClientTraffic
		err := tx.Where("email = ?", c.Email).First(&master).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		var rec model.ClientRecord
		if err := tx.Where("email = ?", c.Email).First(&rec).Error; err != nil {
			return err
		}
		if rec.AccountID != nil {
			continue
		}
		switch {
		case node.ExpiryTime > master.ExpiryTime && node.ResetCount > master.ResetCount && validRenewal(&master):
		case node.ExpiryTime < master.ExpiryTime && node.ResetCount < master.ResetCount && validRenewal(node):
		case node.ExpiryTime == master.ExpiryTime && validRenewal(&master) && rec.AutoDisabled && (master.Total <= 0 || master.Up+master.Down < master.Total):
		default:
			continue
		}
		keep := *node
		keep.Enable = node.Enable && (rec.Enable || rec.AutoDisabled)
		overrides[c.Email] = &keep
	}
	ib.Settings, _ = liftClientLifecycleInSettings(ib.Settings, overrides)
	return nil
}

// A master push cannot roll this panel's periods: it may carry one already renewed
// past, or the master's next one before this writer reset the counters for it.
func keepRenewedClientPeriods(tx *gorm.DB, ib *model.Inbound) error {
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
	loc, err := (&SettingService{}).GetTimeLocation()
	if err != nil || loc == nil {
		loc = time.UTC
	}
	keep := map[string]*xray.ClientTraffic{}
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		var rows []xray.ClientTraffic
		if err := tx.Where("email IN ?", batch).Find(&rows).Error; err != nil {
			return err
		}
		for i := range rows {
			row := &rows[i]
			c := pushed[row.Email]
			if !sameRenewalPlan(c, row) {
				continue
			}
			switch {
			case c.ExpiryTime <= now && row.ResetCount > 0 && row.ExpiryTime > c.ExpiryTime:
				// Its enable belonged to the closed period; this panel's own still holds.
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

func renewedExpiry(row *xray.ClientTraffic, now int64, loc *time.Location) int64 {
	expiry, _ := catchUpClientRenewal(row, now+1, loc)
	return expiry
}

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

func pendingRemoteExpiries(tx *gorm.DB, rows []xray.ClientTraffic, now int64) (map[string]bool, error) {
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
	pending := make(map[string]bool)
	for _, batch := range chunkStrings(candidates, sqlInChunk) {
		var eligible []string
		err := tx.Raw(`SELECT c.email FROM clients c JOIN client_traffics t ON t.email=c.email
 JOIN client_inbounds ci ON ci.client_id=c.id JOIN inbounds i ON i.id=ci.inbound_id
 WHERE c.email IN ? AND c.account_id IS NULL AND c.enable
 AND NOT EXISTS (SELECT 1 FROM client_global_traffics g WHERE g.email=t.email AND t.total>0 AND g.updated_at>=? AND g.up+g.down>=t.total)
 GROUP BY c.email HAVING COUNT(*)=COUNT(i.node_id)`, batch, globalTrafficFreshSince(tx.NowFunc())).Scan(&eligible).Error
		if err != nil {
			return nil, err
		}
		for _, e := range eligible {
			pending[e] = true
		}
	}
	loc, err := (&SettingService{}).GetTimeLocation()
	if err != nil || loc == nil {
		loc = time.UTC
	}
	for i := range rows {
		r := &rows[i]
		if pending[r.Email] && renewedExpiry(r, now, loc) <= now {
			delete(pending, r.Email)
		}
	}
	return pending, nil
}
