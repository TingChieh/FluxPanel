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
