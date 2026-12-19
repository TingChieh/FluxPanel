package database

import (
	"database/sql"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"

	"github.com/TingChieh/FluxPanel/internal/database/model"
)

func TestMigrateClientAccountsIdempotentAndPreservesLegacyClients(t *testing.T) {
	dbDir := t.TempDir()
	dbPath := filepath.Join(dbDir, "legacy.db")

	raw, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		t.Fatalf("open legacy sqlite: %v", err)
	}
	for _, stmt := range []string{
		"CREATE TABLE clients (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT NOT NULL UNIQUE, sub_id TEXT, uuid TEXT, password TEXT, enable NUMERIC DEFAULT true)",
		"INSERT INTO clients (email, sub_id, uuid, password, enable) VALUES ('legacy-user', 'sub-legacy', '11111111-2222-4333-8444-555555555555', 'pwd-legacy', 1)",
	} {
		if _, err := raw.Exec(stmt); err != nil {
			_ = raw.Close()
			t.Fatalf("seed legacy clients table: %v", err)
		}
	}
	_ = raw.Close()

	t.Setenv("XUI_DB_FOLDER", dbDir)
	t.Setenv("XUI_DB_TYPE", "sqlite")

	for pass := 1; pass <= 2; pass++ {
		if err := InitDB(dbPath); err != nil {
			t.Fatalf("InitDB pass %d: %v", pass, err)
		}
		g := GetDB()
		migrator := g.Migrator()
		if !migrator.HasTable(&model.ClientAccount{}) {
			t.Fatalf("pass %d: client_accounts table missing", pass)
		}
		if !migrator.HasColumn(&model.ClientRecord{}, "account_id") {
			t.Fatalf("pass %d: clients.account_id column missing", pass)
		}
		if !migrator.HasColumn(&model.ClientRecord{}, "landing_tag") {
			t.Fatalf("pass %d: clients.landing_tag column missing", pass)
		}
		if !migrator.HasColumn(&model.ClientRecord{}, "auto_disabled") {
			t.Fatalf("pass %d: clients.auto_disabled column missing", pass)
		}
		if !migrator.HasColumn(&model.ClientRecord{}, "master_renewal_blocked") {
			t.Fatalf("pass %d: clients.master_renewal_blocked column missing", pass)
		}
		if !migrator.HasIndex(&model.ClientRecord{}, "idx_clients_account_id") {
			t.Fatalf("pass %d: idx_clients_account_id missing", pass)
		}
		if !migrator.HasIndex(&model.ClientRecord{}, "idx_clients_landing_tag") {
			t.Fatalf("pass %d: idx_clients_landing_tag missing", pass)
		}

		var rec model.ClientRecord
		if err := g.Where("email = ?", "legacy-user").First(&rec).Error; err != nil {
			t.Fatalf("pass %d: legacy client lost: %v", pass, err)
		}
		if rec.AccountID != nil || rec.LandingTag != "" || rec.AutoDisabled || rec.MasterRenewalBlocked || rec.Password != "pwd-legacy" {
			t.Fatalf("pass %d: legacy client altered: %+v", pass, rec)
		}
		CloseDB()
	}
}
