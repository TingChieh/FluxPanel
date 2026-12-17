package service

import (
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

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
	// Only the traffic writer touches these: what the last attempt stored, and
	// whether the in-memory ledger already has it.
	storedClients []*xray.ClientTraffic
	ledgerBooked  bool
}

// NewXrayTrafficSample stamps one poll with its identity; landings is the routing of the
// core it was read from.
func NewXrayTrafficSample(traffics []*xray.Traffic, clients []*xray.ClientTraffic, clientInbounds []*xray.ClientInboundTraffic, landings *xray.LandingResolver) *XrayTrafficSample {
	return &XrayTrafficSample{
		ID:             uuid.NewString(),
		CollectedAt:    time.Now(),
		Traffics:       traffics,
		Clients:        clients,
		ClientInbounds: clientInbounds,
		landings:       landings,
	}
}

// AddXrayTrafficSample books every part of one sample or none of it. The poller repeats the
// same sample until this succeeds; the receipt keeps a repeat from counting twice.
func (s *InboundService) AddXrayTrafficSample(sample *XrayTrafficSample) (needRestart bool, clientsDisabled bool, err error) {
	if sample.ID == "" {
		return false, false, errors.New("xray traffic sample has no ID")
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

// bookLedger runs after the commit and outlives a lost commit response: the retry finds the
// receipt, accounts nothing, and books here what the first attempt stored.
func (sample *XrayTrafficSample) bookLedger() {
	if sample.ledgerBooked {
		return
	}
	recordLocalTrafficLedger(sample.CollectedAt, sample.Traffics, sample.storedClients, sample.ClientInbounds, sample.landings)
	sample.ledgerBooked = true
}
