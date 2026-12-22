package service

import (
	"errors"
	"sync/atomic"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const coreNameInsertBatch = 200

// nameHistoryDB is the database whose name history was last loaded and merged. An import
// replaces the handle, so the new database counts as unsynced until that succeeds again.
var nameHistoryDB atomic.Pointer[gorm.DB]

func inboundNameHistoryLoaded() bool {
	db := database.GetDB()
	return db != nil && nameHistoryDB.Load() == db
}

// LoadInboundNameHistory restores what decoding access-log lines from before this process
// needs, and stores the names this process issued that the database lacks.
func (s *SettingService) LoadInboundNameHistory() error {
	db := database.GetDB()
	if db == nil {
		return errors.New("database is not initialized")
	}
	since, err := s.storedInboundNamesSince()
	if err == nil {
		xray.SetInboundNamesSince(since)
	} else if database.IsNotFound(err) {
		err = nil
	}
	if err := errors.Join(err, mergeInboundNames(db)); err != nil {
		return err
	}
	nameHistoryDB.Store(db)
	return nil
}

func (s *SettingService) storedInboundNamesSince() (time.Time, error) {
	setting, err := s.getSetting(inboundNamesSinceKey)
	if err != nil {
		return time.Time{}, err
	}
	return time.Parse(time.RFC3339Nano, setting.Value)
}

// SaveNewInboundNames stores the names issued to the running core since the last save, or
// all of them when the database was replaced and not yet synced.
func SaveNewInboundNames() error {
	if inboundNameHistoryLoaded() && !xray.InboundNamesUnsaved() {
		return nil
	}
	return (&SettingService{}).LoadInboundNameHistory()
}

// mergeInboundNames merges the stored names with the ones in memory, in both directions: an
// imported database lacks the names this host already logged.
func mergeInboundNames(db *gorm.DB) error {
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
