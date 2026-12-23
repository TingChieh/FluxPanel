package database

import (
	"errors"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/testpg"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

func TestInitDBPostgresEmptyDSNRejects(t *testing.T) {
	t.Setenv("XUI_DB_TYPE", "postgres")
	t.Setenv("XUI_DB_DSN", "")
	err := InitDB("")
	if err == nil || !strings.Contains(err.Error(), "XUI_DB_DSN") {
		t.Fatalf("InitDB with empty postgres DSN = %v, want missing XUI_DB_DSN error", err)
	}
}

func TestInitDBUnknownDBTypeRejects(t *testing.T) {
	t.Setenv("XUI_DB_TYPE", "postgre")
	t.Setenv("XUI_DB_DSN", "")
	err := InitDB("")
	if err == nil || !strings.Contains(err.Error(), "unsupported XUI_DB_TYPE") {
		t.Fatalf("InitDB with unknown XUI_DB_TYPE = %v, want unsupported XUI_DB_TYPE error", err)
	}
}

func TestInitDBPostgresLifecycleAndSettled(t *testing.T) {
	testpg.IsolateTest(t)
	if err := InitDB(""); err != nil {
		t.Fatalf("InitDB(postgres): %v", err)
	}
	t.Cleanup(func() { _ = CloseDB() })

	if Dialect() != DialectPostgres || !IsPostgres() || !IsPostgresDB(GetDB()) {
		t.Fatalf("dialect=%q IsPostgres=%v, want postgres", Dialect(), IsPostgres())
	}
	if err := BackupSQLite(t.TempDir() + "/should-fail.db"); err == nil {
		t.Fatal("BackupSQLite succeeded on PostgreSQL, want error")
	}
	if !postgresModelSettled(&model.Host{}) || !postgresModelSettled(&xray.ClientTraffic{}) {
		t.Fatal("postgresModelSettled returned false right after InitDB")
	}

	// Dropping a required unique constraint must mark the model unsettled, and a
	// partial unique index (WHERE enable) must not satisfy the full uniqueness check.
	if err := db.Exec(`ALTER TABLE client_traffics DROP CONSTRAINT IF EXISTS uni_client_traffics_email`).Error; err != nil {
		t.Fatalf("drop unique constraint: %v", err)
	}
	if err := db.Exec(`CREATE UNIQUE INDEX idx_partial_email_probe ON client_traffics (email) WHERE enable`).Error; err != nil {
		t.Fatalf("create partial unique index: %v", err)
	}
	if postgresModelSettled(&xray.ClientTraffic{}) {
		t.Fatal("postgresModelSettled(&xray.ClientTraffic{}) = true with only a partial unique index")
	}
	if err := db.Exec(`DROP INDEX idx_partial_email_probe`).Error; err != nil {
		t.Fatalf("drop partial unique index: %v", err)
	}
	if err := InitDB(""); err != nil {
		t.Fatalf("reopen InitDB to restore unique constraint: %v", err)
	}
	if !postgresModelSettled(&xray.ClientTraffic{}) {
		t.Fatal("postgresModelSettled(&xray.ClientTraffic{}) = false after reopen")
	}

	// Replacing a named UNIQUE index with a partial index of the same name must be auto-repaired on InitDB.
	if err := db.Exec(`DROP INDEX IF EXISTS idx_audit_alert_key`).Error; err != nil {
		t.Fatalf("drop idx_audit_alert_key: %v", err)
	}
	if err := db.Exec(`CREATE UNIQUE INDEX idx_audit_alert_key ON access_audit_alerts (date, email, alert_type, rule_name, target) WHERE NOT acked`).Error; err != nil {
		t.Fatalf("create partial idx_audit_alert_key: %v", err)
	}
	if postgresModelSettled(&model.AccessAuditAlert{}) {
		t.Fatal("postgresModelSettled(&model.AccessAuditAlert{}) = true with partial idx_audit_alert_key")
	}
	if err := InitDB(""); err != nil {
		t.Fatalf("reopen InitDB to repair partial unique index: %v", err)
	}
	if !postgresHasUniqueIndex(db, "idx_audit_alert_key") || !postgresModelSettled(&model.AccessAuditAlert{}) {
		t.Fatal("InitDB did not replace partial idx_audit_alert_key with a full unique index")
	}

	// unicode_fold must preserve 'v' and match Go FoldIdentity across whitespace.
	for _, sample := range []string{"victor", "Vicki", " \t\n\v\f\r\u0085\u00A0\u3000Victor \v", "Älice"} {
		var got string
		if err := db.Raw("SELECT unicode_fold(?)", sample).Scan(&got).Error; err != nil {
			t.Fatalf("unicode_fold(%q): %v", sample, err)
		}
		if want := FoldIdentity(sample); got != want {
			t.Fatalf("unicode_fold(%q) = %q, want %q", sample, got, want)
		}
	}

	// Simulate an older DB with the broken '\v' function and confirm reopen heals and reindexes.
	if err := db.Create(&model.AccessAuditDaily{
		Date: "2026-12-20", Email: "victor", RootDomain: "example.com", Domain: "a.example.com", Port: 443, HitCount: 1,
	}).Error; err != nil {
		t.Fatalf("seed victor audit row: %v", err)
	}
	if err := db.Exec(`CREATE OR REPLACE FUNCTION unicode_fold(s text) RETURNS text
	 LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT pg_catalog.lower(pg_catalog.btrim(s, E' \t\n\v\f\r')); $$;`).Error; err != nil {
		t.Fatalf("install legacy broken unicode_fold: %v", err)
	}
	if err := db.Exec(`REINDEX INDEX idx_audit_dailies_email_fold`).Error; err != nil {
		t.Fatalf("reindex broken index: %v", err)
	}
	if err := InitDB(""); err != nil {
		t.Fatalf("reopen InitDB to heal unicode_fold: %v", err)
	}
	var foundEmail string
	if err := db.Raw(`SELECT email FROM access_audit_dailies WHERE unicode_fold(email) = 'victor'`).Scan(&foundEmail).Error; err != nil || foundEmail != "victor" {
		t.Fatalf("lookup victor after unicode_fold heal = %q, err = %v", foundEmail, err)
	}

	// A runtime-failing legacy unicode_fold must not abort the migration transaction (25P02).
	if err := db.Exec(`CREATE OR REPLACE FUNCTION unicode_fold(s text) RETURNS text
	 LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT (1/0)::text; $$;`).Error; err != nil {
		t.Fatalf("install failing unicode_fold: %v", err)
	}
	if err := InitDB(""); err != nil {
		t.Fatalf("reopen InitDB with failing unicode_fold: %v", err)
	}
	var healedFold string
	if err := db.Raw(`SELECT unicode_fold('Victor')`).Scan(&healedFold).Error; err != nil || healedFold != "victor" {
		t.Fatalf("unicode_fold after failing-fn heal = %q, err = %v", healedFold, err)
	}

	var freshCount int
	if err := db.Raw("SELECT count(*) FROM history_of_seeders WHERE seeder_name='ClientLifecycleV1'").Scan(&freshCount).Error; err != nil || freshCount != 1 {
		t.Fatalf("ClientLifecycleV1 marker count = %d, err = %v", freshCount, err)
	}
	var panelID string
	if err := db.Raw("SELECT panel_id FROM lifecycle_installation").Scan(&panelID).Error; err != nil || len(panelID) != 36 {
		t.Fatalf("panel_id = %q, err = %v", panelID, err)
	}

	// Reopening preserves installation and settled schema.
	if err := InitDB(""); err != nil {
		t.Fatalf("reopen InitDB(postgres): %v", err)
	}
	var panelID2 string
	if err := db.Raw("SELECT panel_id FROM lifecycle_installation").Scan(&panelID2).Error; err != nil || panelID2 != panelID {
		t.Fatalf("panel_id changed %q -> %q: %v", panelID, panelID2, err)
	}

	// Empty-table sequences start at 1, advance past explicit IDs, and never roll backwards on delete+restart.
	firstAcct := &model.ClientAccount{Name: "first-on-empty", Enable: true}
	if err := db.Create(firstAcct).Error; err != nil || firstAcct.Id != 1 {
		t.Fatalf("first insert on empty table got id=%d err=%v, want 1", firstAcct.Id, err)
	}
	if err := db.Create(&model.Setting{Id: 42, Key: "pg_seq_probe", Value: "v"}).Error; err != nil {
		t.Fatalf("insert explicit id: %v", err)
	}
	if err := resyncPostgresSequences(db, allModels()); err != nil {
		t.Fatalf("resyncPostgresSequences: %v", err)
	}
	next := &model.Setting{Key: "pg_seq_next", Value: "v2"}
	if err := db.Create(next).Error; err != nil {
		t.Fatalf("insert auto id after resync: %v", err)
	}
	if next.Id != 43 {
		t.Fatalf("next.Id = %d, want 43", next.Id)
	}
	if err := db.Delete(&model.Setting{}, []int{42, 43}).Error; err != nil {
		t.Fatalf("delete high settings: %v", err)
	}
	if err := InitDB(""); err != nil {
		t.Fatalf("reopen after deleting high IDs: %v", err)
	}
	afterDelete := &model.Setting{Key: "pg_seq_after_del", Value: "v3"}
	if err := db.Create(afterDelete).Error; err != nil {
		t.Fatalf("insert after delete+reopen: %v", err)
	}
	if afterDelete.Id < 44 {
		t.Fatalf("sequence rolled backwards after delete+reopen: got id=%d, want >= 44", afterDelete.Id)
	}
}

func TestReadSnapshotPostgresIsolationAndReadOnly(t *testing.T) {
	testpg.IsolateTest(t)
	if err := InitDB(""); err != nil {
		t.Fatalf("InitDB(postgres): %v", err)
	}
	t.Cleanup(func() { _ = CloseDB() })

	if err := db.Create(&model.Setting{Key: "snap_key", Value: "before"}).Error; err != nil {
		t.Fatalf("seed setting: %v", err)
	}
	err := ReadSnapshot(db, func(tx *gorm.DB) error {
		var v1 string
		if err := tx.Raw("SELECT value FROM settings WHERE key = ?", "snap_key").Scan(&v1).Error; err != nil {
			return err
		}
		if err := db.Model(&model.Setting{}).Where("key = ?", "snap_key").Update("value", "after").Error; err != nil {
			return err
		}
		var v2 string
		if err := tx.Raw("SELECT value FROM settings WHERE key = ?", "snap_key").Scan(&v2).Error; err != nil {
			return err
		}
		if v1 != "before" || v2 != "before" {
			t.Fatalf("snapshot saw concurrent write: v1=%q v2=%q", v1, v2)
		}
		if writeErr := tx.Exec("UPDATE settings SET value = 'nope' WHERE key = ?", "snap_key").Error; writeErr == nil {
			t.Fatal("write succeeded inside ReadSnapshot on PostgreSQL")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ReadSnapshot: %v", err)
	}
}

func TestLifecycleInvariantsPostgres(t *testing.T) {
	testpg.IsolateTest(t)
	if err := InitDB(""); err != nil {
		t.Fatalf("InitDB(postgres): %v", err)
	}
	t.Cleanup(func() { _ = CloseDB() })

	id, err := AllocateLifecycleID(db, "client", 7)
	if err != nil {
		t.Fatalf("AllocateLifecycleID: %v", err)
	}
	if err := RetireLifecycleID(db, id); err != nil {
		t.Fatalf("RetireLifecycleID: %v", err)
	}
	if err := db.Exec("UPDATE lifecycle_identity SET retired=false, row_id=9 WHERE id=?", id).Error; err == nil || !strings.Contains(err.Error(), "retired or rebound lifecycle identity") {
		t.Fatalf("resurrected identity: %v", err)
	}

	c := LifecycleCommand{
		AuthorityID: "M", Epoch: 4, CommandID: "stop-1", ContractID: "p", ClientID: "c",
		Actor: "operator", ExpectedRevision: 5, ExpectedMemberRevision: 7,
		Request: []byte(`{"mask":["enable"],"enable":false}`),
	}
	if saved, err := c.Check(db, 5, 7); err != nil || saved != nil {
		t.Fatalf("fresh check = %s, %v", saved, err)
	}
	ev := LifecycleEvent{AtMS: 100, Before: "{}", After: "{}", Result: `{"changed":false}`}
	if err := c.Append(db, ev); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if saved, err := c.Check(db, 6, 8); err != nil || string(saved) != ev.Result {
		t.Fatalf("retry check = %s, %v", saved, err)
	}
	if err := db.Exec("DELETE FROM lifecycle_event").Error; err == nil || !strings.Contains(err.Error(), "retain lifecycle history") {
		t.Fatalf("deleted lifecycle_event: %v", err)
	}

	// Stop validation rejects booleans, scientific notation, floats, and overflowing numbers.
	if err := db.Exec(`INSERT INTO lifecycle_contract VALUES(
		'a','u','M',1,'master','master','account','account1',1,1,0,0,NULL,0,0,
		'none',0,'UTC',0,100,0,'[]',false,1,0,false)`).Error; err != nil {
		t.Fatalf("insert contract: %v", err)
	}
	if err := db.Exec(`INSERT INTO lifecycle_member VALUES('c',4,'a',1,1,0,'null','[]','[]',false)`).Error; err != nil {
		t.Fatalf("insert member: %v", err)
	}
	for _, bad := range []string{
		`[{"reason":"manual","scope":"member","actor":"admin","since":true}]`,
		`[{"reason":"quota","scope":"member","actor":"job","since":1,"window":9223372036854775808}]`,
		`[{"reason":"manual","scope":"member","actor":"admin","since":1.5}]`,
		`[{"reason":"manual","scope":"member","actor":"admin","since":1e0}]`,
	} {
		if err := db.Exec("UPDATE lifecycle_member SET stops=?", bad).Error; err == nil || !strings.Contains(err.Error(), "invalid lifecycle stop set") {
			t.Fatalf("accepted bad stops %s: %v", bad, err)
		}
	}
	if err := db.Exec("UPDATE lifecycle_member SET stops=?", `[{"reason":"manual","scope":"member","actor":"admin","since":1,"window":null}]`).Error; err != nil {
		t.Fatalf("explicit null window on non-quota stop rejected: %v", err)
	}
	if err := db.Exec("UPDATE lifecycle_contract SET stops=?", `[{"reason":"quota","scope":"parent","actor":"job","since":1,"period":1}]`).Error; err != nil {
		t.Fatalf("valid parent stop rejected: %v", err)
	}

	// Authority rows block reopen by this legacy-writer binary.
	if err := InitDB(""); !errors.Is(err, errLifecycleReader) {
		t.Fatalf("reopen with authority rows = %v, want errLifecycleReader", err)
	}
}
