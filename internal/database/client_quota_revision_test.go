package database

import (
	"testing"

	"github.com/TingChieh/FluxPanel/internal/xray"
)

func TestClientQuotaRevisionMigrationPreservesUsage(t *testing.T) {
	initMigrateDB(t)
	tx := GetDB().Begin()
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	t.Cleanup(func() { tx.Rollback() })
	if tx.Migrator().HasColumn(&xray.ClientTraffic{}, "quota_revision") {
		if err := tx.Exec("ALTER TABLE client_traffics DROP COLUMN quota_revision").Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Exec("INSERT INTO client_traffics (email, up, down) VALUES ('legacy', 19, 7)").Error; err != nil {
		t.Fatal(err)
	}
	if err := migrateClientQuotaRevision(tx); err != nil {
		t.Fatal(err)
	}
	var count int64
	if err := tx.Table("client_traffics").Where("email='legacy' AND up=19 AND down=7 AND quota_revision=0").Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("legacy usage not preserved: count=%d err=%v", count, err)
	}
	if err := tx.Exec("UPDATE client_traffics SET quota_revision=1 WHERE email='legacy'").Error; err != nil {
		t.Fatal(err)
	}
	if err := migrateClientQuotaRevision(tx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Table("client_traffics").Where("email='legacy' AND quota_revision=1").Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("revision lost on second migration: count=%d err=%v", count, err)
	}
}
