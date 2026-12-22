package service

import (
	"errors"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm/clause"
)

const coreNameInsertBatch = 200

// LoadInboundNameHistory restores what decoding access-log lines from before this process
// needs. It must run before anything reads the log, even if the core then fails to start.
func (s *SettingService) LoadInboundNameHistory() error {
	since, err := s.storedInboundNamesSince()
	if err == nil {
		xray.SetInboundNamesSince(since)
	} else if database.IsNotFound(err) {
		err = nil
	}
	return errors.Join(err, syncInboundNames())
}

func (s *SettingService) storedInboundNamesSince() (time.Time, error) {
	setting, err := s.getSetting(inboundNamesSinceKey)
	if err != nil {
		return time.Time{}, err
	}
	return time.Parse(time.RFC3339Nano, setting.Value)
}

// SaveNewInboundNames stores the names issued to the running core since the last save.
func SaveNewInboundNames() error {
	if !xray.InboundNamesUnsaved() {
		return nil
	}
	return syncInboundNames()
}

// syncInboundNames merges the stored names with the ones in memory, in both directions: an
// imported database lacks the names this host already logged.
func syncInboundNames() error {
	db := database.GetDB()
	if db == nil {
		return errors.New("database is not initialized")
	}
	var rows []model.CoreClientName
	if err := db.Find(&rows).Error; err != nil {
		return err
	}
	stored := make(map[model.CoreClientName]struct{}, len(rows))
	for _, row := range rows {
		stored[row] = struct{}{}
		xray.InboundIdentity(row.Email, row.InboundTag)
	}
	return xray.SaveInboundNames(func(issued []xray.PanelIdentity) error {
		var missing []model.CoreClientName
		for _, id := range issued {
			row := model.CoreClientName{Email: id.Email, InboundTag: id.InboundTag}
			if _, ok := stored[row]; !ok {
				missing = append(missing, row)
			}
		}
		if len(missing) == 0 {
			return nil
		}
		return db.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(missing, coreNameInsertBatch).Error
	})
}
