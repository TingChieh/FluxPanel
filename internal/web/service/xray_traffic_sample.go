package service

import (
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/service/outbound"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// XrayTrafficSample is one poll of the core. The poller keeps it until it is booked, so it
// carries its own hour and routing: both may have moved on by the time a retry succeeds.
type XrayTrafficSample struct {
	ID             string
	CollectedAt    time.Time
	Traffics       []*xray.Traffic
	Clients        []*xray.ClientTraffic
	ClientInbounds []*xray.ClientInboundTraffic

	landings *xray.LandingResolver
	quotas   map[string]sampleQuota
	// Only the traffic writer touches these: what the last attempt stored, and
	// whether the in-memory ledger already has it.
	storedClients []*xray.ClientTraffic
	historyOnly   []*xray.ClientTraffic
	ledgerBooked  bool
}

// BeginXrayTrafficSample binds quota windows before the core advances its counters.
// A failed snapshot leaves the whole interval available for the next poll.
func BeginXrayTrafficSample(landings *xray.LandingResolver) (*XrayTrafficSample, error) {
	rows, err := sampleClientRows(database.GetDB()).
		Select("ct.email, ct.id, coalesce(c.id, 0), ct.quota_revision").Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	quotas := make(map[string]sampleQuota)
	for rows.Next() {
		var email string
		var q sampleQuota
		if err := rows.Scan(&email, &q.TrafficID, &q.ClientID, &q.QuotaRevision); err != nil {
			return nil, err
		}
		quotas[email] = q
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &XrayTrafficSample{
		ID:          uuid.NewString(),
		CollectedAt: time.Now(),
		landings:    landings,
		quotas:      quotas,
	}, nil
}

// AddXrayTrafficSample books every part of one sample or none of it. The poller repeats the
// same sample until this succeeds; the receipt keeps a repeat from counting twice.
func (s *InboundService) AddXrayTrafficSample(sample *XrayTrafficSample) (needRestart bool, clientsDisabled bool, err error) {
	if sample.ID == "" {
		return false, false, errors.New("xray traffic sample has no ID")
	}
	if len(sample.Clients) > 0 && sample.quotas == nil {
		return false, false, errors.New("xray traffic sample has no quota snapshot")
	}
	return s.addTraffic(sample, func(tx *gorm.DB) error {
		claimed, err := claimTrafficSample(tx, sample.ID)
		if err != nil || !claimed {
			return err
		}
		if err := s.accountLocalTraffic(tx, sample); err != nil {
			return err
		}
		return (&outbound.OutboundService{}).AddTrafficTx(tx, sample.Traffics)
	})
}

// A recreated client can retain the old traffic row, and a reset keeps both IDs.
type sampleQuota struct {
	TrafficID     int
	ClientID      int
	QuotaRevision int64
}

// A client can share its traffic row across local and remote inbounds.
// The row's inbound_id alone does not identify the owner of the local bytes.
func sampleClientRows(tx *gorm.DB) *gorm.DB {
	return tx.Table("client_traffics AS ct").Joins("LEFT JOIN clients AS c ON c.email = ct.email")
}

func (sample *XrayTrafficSample) currentClients(tx *gorm.DB, deltas map[string]*xray.ClientTraffic) ([]*xray.ClientTraffic, error) {
	type row struct {
		xray.ClientTraffic
		ClientID int
	}
	sample.historyOnly = nil
	emails := make([]string, 0, len(deltas))
	for email, delta := range deltas {
		if delta.Up == 0 && delta.Down == 0 {
			continue
		}
		if _, ok := sample.quotas[email]; sample.quotas == nil || ok {
			emails = append(emails, email)
		}
	}
	var current []*xray.ClientTraffic
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		var rows []row
		if err := sampleClientRows(tx).Where("ct.email IN ?", batch).Select("ct.*, coalesce(c.id, 0) AS client_id").Order("ct.id").Scan(&rows).Error; err != nil {
			return nil, err
		}
		for i := range rows {
			r := &rows[i]
			if sample.quotas != nil {
				q := sample.quotas[r.Email]
				if q.TrafficID != r.Id || q.ClientID != r.ClientID {
					continue
				}
				if q.QuotaRevision != r.QuotaRevision {
					// Same client, earlier quota window. Keep the historical usage only.
					sample.historyOnly = append(sample.historyOnly, deltas[r.Email])
					continue
				}
			}
			current = append(current, &r.ClientTraffic)
		}
	}
	return current, nil
}

// claimTrafficSample moves the receipt to sampleID and reports false when it was already there.
func claimTrafficSample(tx *gorm.DB, sampleID string) (bool, error) {
	result := tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "id"}},
		DoUpdates: clause.AssignmentColumns([]string{"sample_id"}),
		Where: clause.Where{Exprs: []clause.Expression{
			clause.Neq{Column: clause.Column{Table: clause.CurrentTable, Name: "sample_id"}, Value: sampleID},
		}},
	}).Create(&model.XrayTrafficReceipt{ID: 1, SampleID: sampleID})
	return result.RowsAffected > 0, result.Error
}

// BookedClients excludes stale deltas from live updates and external quota reports.
func (sample *XrayTrafficSample) BookedClients() []*xray.ClientTraffic {
	return sample.storedClients
}

// bookLedger runs after the commit and outlives a lost commit response: the retry finds the
// receipt, accounts nothing, and books here what the first attempt stored.
func (sample *XrayTrafficSample) bookLedger() {
	if sample.ledgerBooked {
		return
	}
	clients := append(sample.storedClients, sample.historyOnly...)
	recordLocalTrafficLedger(sample.CollectedAt, sample.Traffics, clients, sample.ClientInbounds, sample.landings)
	sample.ledgerBooked = true
}
