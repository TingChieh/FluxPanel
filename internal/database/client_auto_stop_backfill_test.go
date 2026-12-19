package database

import (
	"testing"

	"github.com/TingChieh/FluxPanel/internal/config"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// Stops made before auto_disabled covered every lifecycle stop were told apart by their
// stamp; unmarked, a renewal would leave them off for good.
func TestClientAutoStopBackfillMarksLifecycleStops(t *testing.T) {
	t.Setenv("XUI_DB_FOLDER", t.TempDir())
	if err := InitDB(config.GetDBPath()); err != nil {
		t.Fatalf("init db: %v", err)
	}
	t.Cleanup(func() { _ = CloseDB() })
	if err := db.Where("seeder_name = ?", "ClientAutoStopBackfill").Delete(&model.HistoryOfSeeders{}).Error; err != nil {
		t.Fatalf("clear seeder history: %v", err)
	}
	const expiry = int64(1_700_000_000_000)
	account := 1
	for _, tc := range []struct {
		email     string
		enable    bool
		account   *int
		updatedAt int64
		up        int64
	}{
		{"expired", false, nil, expiry + 400, 0},
		{"spent", false, nil, expiry - 60_000, 1000},
		{"stopped", false, nil, expiry - 60_000, 0},
		{"live", true, nil, expiry + 60_000, 0},
		{"child", false, &account, expiry + 60_000, 0},
	} {
		rec := model.ClientRecord{Email: tc.email, Enable: tc.enable, AccountID: tc.account}
		if err := db.Create(&rec).Error; err != nil {
			t.Fatalf("create %s: %v", tc.email, err)
		}
		if err := db.Model(&rec).UpdateColumns(map[string]any{"enable": tc.enable, "updated_at": tc.updatedAt}).Error; err != nil {
			t.Fatalf("stamp %s: %v", tc.email, err)
		}
		row := xray.ClientTraffic{Email: tc.email, Enable: tc.enable, ExpiryTime: expiry + 999, Total: 1000, Up: tc.up}
		if err := db.Create(&row).Error; err != nil {
			t.Fatalf("traffic %s: %v", tc.email, err)
		}
	}

	if err := runSeeders(false); err != nil {
		t.Fatalf("runSeeders: %v", err)
	}

	want := map[string]bool{"expired": true, "spent": true, "stopped": false, "live": false, "child": false}
	for email, auto := range want {
		var got model.ClientRecord
		if err := db.Where("email = ?", email).First(&got).Error; err != nil {
			t.Fatalf("reload %s: %v", email, err)
		}
		if got.AutoDisabled != auto {
			t.Errorf("%s auto_disabled = %v, want %v", email, got.AutoDisabled, auto)
		}
	}
}

// A fresh install has no pre-mark stops: its later manual ones must survive every restart.
func TestClientAutoStopBackfillSkipsFreshInstall(t *testing.T) {
	t.Setenv("XUI_DB_FOLDER", t.TempDir())
	path := config.GetDBPath()
	if err := InitDB(path); err != nil {
		t.Fatalf("first boot: %v", err)
	}
	var recorded int64
	if err := db.Model(&model.HistoryOfSeeders{}).Where("seeder_name = ?", "ClientAutoStopBackfill").Count(&recorded).Error; err != nil || recorded != 1 {
		t.Fatalf("fresh install recorded the backfill %d times (err %v), want once", recorded, err)
	}
	if err := db.Create(&model.User{Username: "admin", Password: "hashed"}).Error; err != nil {
		t.Fatalf("create user: %v", err)
	}
	const expiry = int64(1_700_000_000_000)
	for _, tc := range []struct {
		email string
		up    int64
	}{{"revoked", 0}, {"spent", 1000}} {
		rec := model.ClientRecord{Email: tc.email}
		if err := db.Create(&rec).Error; err != nil {
			t.Fatalf("create %s: %v", tc.email, err)
		}
		if err := db.Model(&rec).UpdateColumns(map[string]any{"enable": false, "auto_disabled": false, "updated_at": expiry + 60_000}).Error; err != nil {
			t.Fatalf("stop %s: %v", tc.email, err)
		}
		if err := db.Create(&xray.ClientTraffic{Email: tc.email, ExpiryTime: expiry, Total: 1000, Up: tc.up}).Error; err != nil {
			t.Fatalf("traffic %s: %v", tc.email, err)
		}
	}
	if err := CloseDB(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := InitDB(path); err != nil {
		t.Fatalf("second boot: %v", err)
	}
	t.Cleanup(func() { _ = CloseDB() })
	for _, email := range []string{"revoked", "spent"} {
		var got model.ClientRecord
		if err := db.Where("email = ?", email).First(&got).Error; err != nil {
			t.Fatalf("reload %s: %v", email, err)
		}
		if got.AutoDisabled {
			t.Errorf("restart marked the manual stop of %s automatic", email)
		}
	}
}
