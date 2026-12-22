package service

import (
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

func storedCoreName(t *testing.T, email, tag string) bool {
	t.Helper()
	var count int64
	if err := database.GetDB().Model(&model.CoreClientName{}).
		Where("email = ? AND inbound_tag = ?", email, tag).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	return count == 1
}

// After a restart the core is not given a disabled or deleted client, and may not start at
// all; the lines it logged before must still be attributed to the panel email.
func TestLoadInboundNameHistoryDecodesLinesFromBeforeTheRestart(t *testing.T) {
	setupSettingTestDB(t)
	t.Cleanup(func() { xray.SetInboundNamesSince(time.Time{}) })
	xray.SetInboundNamesSince(time.Time{})
	s := &SettingService{}
	if err := s.saveSetting(inboundNamesSinceKey, "2024-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	if err := database.GetDB().Create(&model.CoreClientName{Email: "gone/user", InboundTag: "in-history"}).Error; err != nil {
		t.Fatal(err)
	}
	line := "2024/01/05 15:04:05.123456 from 1.2.3.4:555 accepted tcp:example.com:443 [in-history >> direct] email: gone/user/in-history"
	if err := s.LoadInboundNameHistory(); err != nil {
		t.Fatal(err)
	}
	if got := parseAccessLogFields(line).Email; got != "gone/user" {
		t.Fatalf("a line logged before the restart decoded to %q, want %q", got, "gone/user")
	}
}

// Every name must be on disk before the core can log it, including after a database import
// replaced the table while this process kept the names in memory.
func TestCoreStartStoresIssuedNamesInAReplacedDatabase(t *testing.T) {
	setupSettingTestDB(t)
	t.Cleanup(func() { xray.SetInboundNamesSince(time.Time{}) })
	s := &SettingService{}
	xray.InboundIdentity("imported-over", "in-start")
	for range 2 {
		if err := database.GetDB().Where("1 = 1").Delete(&model.CoreClientName{}).Error; err != nil {
			t.Fatal(err)
		}
		if err := s.StartCoreWithInboundNamesSince(time.Now(), func() error {
			if !storedCoreName(t, "imported-over", "in-start") {
				t.Error("the core started before its client name was stored")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// A client added to the running core and deleted again is in no later config, so the
// periodic save is the only record of its name; a failed save must be retried.
func TestSaveNewInboundNamesRetriesAfterAFailure(t *testing.T) {
	setupSettingTestDB(t)
	db := database.GetDB()
	if err := SaveNewInboundNames(); err != nil {
		t.Fatal(err)
	}
	xray.InboundIdentity("hot-added", "in-hot")
	if err := db.Exec("CREATE TRIGGER refuse_names BEFORE INSERT ON core_client_names BEGIN SELECT RAISE(ABORT, 'disk full'); END").Error; err != nil {
		t.Fatal(err)
	}
	if err := SaveNewInboundNames(); err == nil {
		t.Fatal("a refused insert reported success")
	}
	if err := db.Exec("DROP TRIGGER refuse_names").Error; err != nil {
		t.Fatal(err)
	}
	if err := SaveNewInboundNames(); err != nil {
		t.Fatal(err)
	}
	if !storedCoreName(t, "hot-added", "in-hot") {
		t.Fatal("the name was lost after a failed save")
	}
}
