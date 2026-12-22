package service

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/config"
	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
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

// A line filed under its raw core name is never read again, so an ingest that cannot load the
// stored names must fail and leave the line for the next one.
func TestIngestWaitsForTheStoredNames(t *testing.T) {
	initAuditTestDB(t)
	t.Cleanup(func() { xray.SetInboundNamesSince(time.Time{}) })
	s := &SettingService{}
	if err := s.saveSetting(inboundNamesSinceKey, "2024-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	db := database.GetDB()
	if err := db.Create(&model.CoreClientName{Email: "waiting", InboundTag: "in-gate"}).Error; err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(t.TempDir(), "access.log")
	line := "2026/11/19 15:04:05.000000 from tcp:198.51.100.1:50001 accepted tcp:example.com:443 [in-gate >> proxy] email: waiting/in-gate\n"
	if err := os.WriteFile(logPath, []byte(line), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("ALTER TABLE core_client_names RENAME TO core_client_names_away").Error; err != nil {
		t.Fatal(err)
	}
	if err := s.LoadInboundNameHistory(); err == nil {
		t.Fatal("loading from a missing table reported success")
	}
	svc := &AccessAuditService{}
	if _, err := svc.IngestFromPath(logPath); err == nil || !strings.Contains(err.Error(), "core_client_names") {
		t.Fatalf("ingest without the stored names returned %v, want the load failure", err)
	}
	if rows := dailyRowsFor(t, 0); len(rows) != 0 {
		t.Fatalf("ingest without the stored names filed %+v", rows)
	}
	if err := db.Exec("ALTER TABLE core_client_names_away RENAME TO core_client_names").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := svc.IngestFromPath(logPath); err != nil {
		t.Fatal(err)
	}
	if rows := dailyRowsFor(t, 0); len(rows) != 1 || rows[0].Email != "waiting" {
		t.Fatalf("after the names loaded the line was filed as %+v, want one row for waiting", rows)
	}
}

// importWithBrokenTemplate imports a valid database whose Xray config cannot be built, so the
// core start that would store this host's names is never reached.
func importWithBrokenTemplate(t *testing.T, prepare func(db *gorm.DB)) {
	t.Helper()
	setupConflictDB(t)
	t.Setenv("XUI_BIN_FOLDER", t.TempDir())
	t.Cleanup(func() { xray.SetInboundNamesSince(time.Time{}) })
	s := &SettingService{}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.saveSetting("xrayTemplateConfig", "{bad template}"))
	if prepare != nil {
		prepare(database.GetDB())
	}
	must(database.CloseDB())
	upload := filepath.Join(t.TempDir(), "upload.db")
	must(os.Rename(config.GetDBPath(), upload))
	must(database.InitDB(config.GetDBPath()))
	must(s.saveSetting(inboundNamesSinceKey, "2024-01-01T00:00:00Z"))
	xray.InboundIdentity("former", "in-import")
	must(s.LoadInboundNameHistory())
	file, err := os.Open(upload)
	must(err)
	defer file.Close()
	if err := (&ServerService{}).ImportDB(file, true); err == nil || !strings.Contains(err.Error(), "Imported DB but failed to start Xray") {
		t.Fatalf("import returned %v, want the Xray start failure", err)
	}
}

func TestImportStoresThisHostsNamesWhenXrayCannotStart(t *testing.T) {
	importWithBrokenTemplate(t, nil)
	if !storedCoreName(t, "former", "in-import") {
		t.Fatal("the imported database lacks a name this host already logged")
	}
}

func TestImportRetriesStoringThisHostsNames(t *testing.T) {
	importWithBrokenTemplate(t, func(db *gorm.DB) {
		if err := db.Exec("CREATE TRIGGER refuse_names BEFORE INSERT ON core_client_names BEGIN SELECT RAISE(ABORT, 'disk full'); END").Error; err != nil {
			t.Fatal(err)
		}
	})
	if storedCoreName(t, "former", "in-import") {
		t.Fatal("the refused insert stored the name")
	}
	if err := database.GetDB().Exec("DROP TRIGGER refuse_names").Error; err != nil {
		t.Fatal(err)
	}
	if err := SaveNewInboundNames(); err != nil {
		t.Fatal(err)
	}
	if !storedCoreName(t, "former", "in-import") {
		t.Fatal("the periodic save did not retry after the import")
	}
}
