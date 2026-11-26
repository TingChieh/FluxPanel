package database

import (
	"path/filepath"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

// The history tables as shipped before the landing dimension, unique per (bucket, node, email).
type preLandingTrafficHourly struct {
	Id         uint   `gorm:"primaryKey;autoIncrement"`
	HourBucket int64  `gorm:"not null;uniqueIndex:idx_traffic_hourly_key,priority:1"`
	NodeId     int    `gorm:"not null;default:0;uniqueIndex:idx_traffic_hourly_key,priority:2"`
	Email      string `gorm:"size:255;not null;default:'';uniqueIndex:idx_traffic_hourly_key,priority:3"`
	Up         int64  `gorm:"not null;default:0"`
	Down       int64  `gorm:"not null;default:0"`
}

func (preLandingTrafficHourly) TableName() string { return "traffic_hourlies" }

type preLandingTrafficDaily struct {
	Id     uint   `gorm:"primaryKey;autoIncrement"`
	Date   string `gorm:"size:10;not null;uniqueIndex:idx_traffic_daily_key,priority:1"`
	NodeId int    `gorm:"not null;default:0;uniqueIndex:idx_traffic_daily_key,priority:2"`
	Email  string `gorm:"size:255;not null;default:'';uniqueIndex:idx_traffic_daily_key,priority:3"`
	Up     int64  `gorm:"not null;default:0"`
	Down   int64  `gorm:"not null;default:0"`
}

func (preLandingTrafficDaily) TableName() string { return "traffic_dailies" }

// An upgraded panel must record one row per landing for the same client hour; the old
// unique key would reject the second landing and the flush would fail every poll.
func TestTrafficHistoryUpgradeKeysRowsByLanding(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "x-ui.db")
	legacy, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{})
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	if err := legacy.AutoMigrate(&preLandingTrafficHourly{}, &preLandingTrafficDaily{}); err != nil {
		t.Fatalf("create legacy history tables: %v", err)
	}
	if err := legacy.Create(&preLandingTrafficHourly{HourBucket: 3600, Email: "alice", Up: 5, Down: 7}).Error; err != nil {
		t.Fatal(err)
	}
	if err := legacy.Create(&preLandingTrafficDaily{Date: "2026-01-01", Email: "alice", Up: 1, Down: 2}).Error; err != nil {
		t.Fatal(err)
	}
	sqlDB, err := legacy.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}

	if err := InitDB(dbPath); err != nil {
		t.Fatalf("InitDB over pre-landing history: %v", err)
	}
	t.Cleanup(func() { _ = CloseDB() })

	var kept model.TrafficHourly
	if err := GetDB().Where("hour_bucket = ? AND email = ?", 3600, "alice").First(&kept).Error; err != nil {
		t.Fatalf("pre-upgrade hourly row lost: %v", err)
	}
	if kept.LandingTag != "" || kept.Up != 5 || kept.Down != 7 {
		t.Fatalf("pre-upgrade hourly row = %+v, want unattributed with 5/7 bytes", kept)
	}
	if err := GetDB().Create(&model.TrafficHourly{HourBucket: 3600, Email: "alice", LandingTag: "to-exit-a", Up: 1}).Error; err != nil {
		t.Fatalf("second landing for the same client hour rejected: %v", err)
	}
	if err := GetDB().Create(&model.TrafficHourly{HourBucket: 3600, Email: "alice", LandingTag: "to-exit-a", Up: 1}).Error; err == nil {
		t.Fatal("a duplicate (hour, node, email, landing) row was accepted")
	}
	if err := GetDB().Create(&model.TrafficDaily{Date: "2026-01-01", Email: "alice", LandingTag: "to-exit-a", Up: 1}).Error; err != nil {
		t.Fatalf("second landing for the same client day rejected: %v", err)
	}
	if err := GetDB().Create(&model.TrafficDaily{Date: "2026-01-01", Email: "alice", LandingTag: "to-exit-a", Up: 1}).Error; err == nil {
		t.Fatal("a duplicate (date, node, email, landing) row was accepted")
	}
}
