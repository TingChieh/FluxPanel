package database

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/testpg"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"github.com/mattn/go-sqlite3"
	"gorm.io/driver/postgres"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestMigrationModelsMatchPanelModels(t *testing.T) {
	names := func(models []any) []string {
		out := make([]string, len(models))
		for i, m := range models {
			out[i] = reflect.TypeOf(m).Elem().Name()
		}
		slices.Sort(out)
		return out
	}
	want := names(allModels())
	got := names(migrationModels())
	if !slices.Equal(want, got) {
		t.Fatalf("migrationModels() drift from allModels():\n got:  %v\n want: %v", got, want)
	}
}

func TestMigrateDataAndExportRoundTripPostgres(t *testing.T) {
	pgDSN := testpg.IsolateTest(t)

	dir := t.TempDir()
	srcPath := filepath.Join(dir, "source.db")

	// Reject empty/non-SQLite files and unrelated SQLite files before touching PostgreSQL.
	emptyFile := filepath.Join(dir, "empty.db")
	if err := os.WriteFile(emptyFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := MigrateData(emptyFile, pgDSN); err == nil {
		t.Fatal("MigrateData accepted empty file")
	}
	unrelatedPath := filepath.Join(dir, "unrelated.db")
	uDB, err := gorm.Open(sqlite.Open(unrelatedPath), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	if err := uDB.Exec("CREATE TABLE foo(id INTEGER PRIMARY KEY)").Error; err != nil {
		t.Fatal(err)
	}
	if sdb, err := uDB.DB(); err == nil {
		_ = sdb.Close()
	}
	if err := MigrateData(unrelatedPath, pgDSN); err == nil || !strings.Contains(err.Error(), "required table") {
		t.Fatalf("MigrateData(unrelated sqlite) = %v, want missing required table error", err)
	}

	// Build a populated SQLite database with JSON-serialized fields, false defaults,
	// NULL unique tags, deleted high-ID watermark, ciphertext, and lifecycle pairing rows.
	t.Setenv("XUI_DB_TYPE", "sqlite")
	if err := InitDB(srcPath); err != nil {
		t.Fatalf("InitDB(sqlite): %v", err)
	}
	t.Cleanup(func() { _ = CloseDB() })

	acct := &model.ClientAccount{Name: "team-alpha", Enable: true, TotalGB: 1024}
	if err := db.Create(acct).Error; err != nil {
		t.Fatalf("seed account: %v", err)
	}
	ib := &model.Inbound{
		UserId: 1, Tag: "inbound-443", Protocol: model.VLESS, Port: 443, Enable: true,
		Settings: `enc:v1:k1:opaque-ciphertext-blob`, StreamSettings: `{"network":"tcp"}`,
	}
	if err := db.Create(ib).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	// Insert two rows with SQL NULL tag to confirm NULL preservation (never coerced to "").
	for _, port := range []int{10001, 10002} {
		if err := db.Exec(`INSERT INTO inbounds(user_id, up, down, total, remark, enable, expiry_time, listen, port, protocol, settings, stream_settings, tag, sniffing)
		 VALUES(1, 0, 0, 0, 'null-tag', 1, 0, '', ?, 'vless', '{}', '{}', NULL, '{}')`, port).Error; err != nil {
			t.Fatalf("seed null-tag inbound: %v", err)
		}
	}
	client := &model.ClientRecord{Email: "disabled-user", Enable: false, AccountID: &acct.Id}
	if err := db.Create(client).Error; err != nil {
		t.Fatalf("seed disabled client: %v", err)
	}
	if err := db.Model(client).UpdateColumn("enable", false).Error; err != nil {
		t.Fatalf("force disabled client: %v", err)
	}
	if err := db.Create(&model.ClientInbound{ClientId: client.Id, InboundId: ib.Id}).Error; err != nil {
		t.Fatalf("seed client_inbound: %v", err)
	}
	if err := db.Create(&xray.ClientTraffic{InboundId: ib.Id, Enable: false, Email: "disabled-user", Up: 11, Down: 22}).Error; err != nil {
		t.Fatalf("seed client_traffic: %v", err)
	}
	host := &model.Host{
		GroupId: "grp1", InboundId: ib.Id, Remark: "edge", Address: "edge.example.com",
		ExcludeFromSubTypes: []string{"clash", "json"}, NodeGuids: []string{"node-guid-1"},
	}
	if err := db.Create(host).Error; err != nil {
		t.Fatalf("seed host: %v", err)
	}
	bal := &model.SubBalancer{
		Remark: "bal-1", Strategy: "leastLoad", InboundIds: []int{ib.Id}, MemberWeights: map[int]float64{ib.Id: 2.5}, SortOrder: 1,
	}
	if err := db.Create(bal).Error; err != nil {
		t.Fatalf("seed sub_balancer: %v", err)
	}
	longRuleHit := strings.Repeat("rule-segment-", 25)
	if err := db.Create(&model.AccessAuditDaily{
		Date: "2026-12-20", Email: "disabled-user", RootDomain: "example.com", Domain: "a.example.com", Port: 443, HitCount: 9, RuleHit: longRuleHit,
	}).Error; err != nil {
		t.Fatalf("seed audit daily: %v", err)
	}
	longDetail := strings.Repeat("audit-detail-payload-", 35)
	if err := db.Create(&model.AccessAuditAlert{
		CreatedAt: 1000, Date: "2026-12-20", Email: "disabled-user", AlertType: "sensitive",
		Severity: 2, RuleName: "rule-a", Target: "a.example.com:443", HitCount: 9, Detail: longDetail,
	}).Error; err != nil {
		t.Fatalf("seed long audit alert: %v", err)
	}
	if err := db.Create(&model.TrafficHourly{
		HourBucket: 3600, NodeId: 0, Email: "disabled-user", LandingTag: "direct", Up: 100, Down: 200,
	}).Error; err != nil {
		t.Fatalf("seed traffic hourly: %v", err)
	}
	if err := db.Create(&model.LandingAlias{OutboundTag: "out-a", LandingTag: "land-a", Label: "Exit A"}).Error; err != nil {
		t.Fatalf("seed landing alias: %v", err)
	}
	if err := db.Create(&model.XrayTrafficReceipt{ID: 1, SampleID: "sample-99"}).Error; err != nil {
		t.Fatalf("seed xray receipt: %v", err)
	}
	if err := db.Create(&model.CoreClientName{Email: "disabled-user", InboundTag: "inbound-443"}).Error; err != nil {
		t.Fatalf("seed core client name: %v", err)
	}
	if err := db.Exec(`INSERT INTO master_peer VALUES('B',1,'M',4,NULL,0,true)`).Error; err != nil {
		t.Fatalf("seed master_peer: %v", err)
	}
	// Seed and delete a high-ID api_token so sqlite_sequence watermark exceeds MAX(id).
	tok := &model.ApiToken{Id: 30, Name: "ephemeral-tok", Token: "hash30", Enabled: true, Scope: model.ApiScopeAdmin}
	if err := db.Create(tok).Error; err != nil {
		t.Fatalf("seed token: %v", err)
	}
	if err := db.Delete(tok).Error; err != nil {
		t.Fatalf("delete token: %v", err)
	}
	var srcPanelID string
	if err := db.Raw("SELECT panel_id FROM lifecycle_installation").Scan(&srcPanelID).Error; err != nil {
		t.Fatalf("read panel_id: %v", err)
	}
	if err := CloseDB(); err != nil {
		t.Fatalf("CloseDB(sqlite): %v", err)
	}

	// Simulate an uncheckpointed -wal left behind and confirm MigrateData leaves
	// both the main SQLite file and -wal byte-identical.
	walHold, err := gorm.Open(sqlite.Open(srcPath+"?_journal_mode=WAL&_busy_timeout=10000"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("open wal holder: %v", err)
	}
	walHoldSQL, _ := walHold.DB()
	if err := walHold.Exec("PRAGMA wal_autocheckpoint=0").Error; err != nil {
		t.Fatalf("disable autocheckpoint: %v", err)
	}
	if err := walHold.Create(&model.Setting{Key: "in_wal_only", Value: "from-wal"}).Error; err != nil {
		t.Fatalf("write wal-only setting: %v", err)
	}
	walBefore, err := os.ReadFile(srcPath + "-wal")
	if err != nil || len(walBefore) == 0 {
		t.Fatalf("expected non-empty -wal file before migrate: len=%d err=%v", len(walBefore), err)
	}
	srcBytesBefore, err := os.ReadFile(srcPath)
	if err != nil {
		t.Fatal(err)
	}

	// Migrate SQLite -> PostgreSQL.
	if err := MigrateData(srcPath, pgDSN); err != nil {
		_ = walHoldSQL.Close()
		t.Fatalf("MigrateData: %v", err)
	}

	srcBytesAfter, err := os.ReadFile(srcPath)
	if err != nil {
		_ = walHoldSQL.Close()
		t.Fatal(err)
	}
	walAfter, err := os.ReadFile(srcPath + "-wal")
	_ = walHoldSQL.Close()
	if err != nil || !bytes.Equal(walBefore, walAfter) {
		t.Fatalf("MigrateData mutated or checkpointed -wal file (err=%v, len before=%d after=%d)", err, len(walBefore), len(walAfter))
	}
	if !bytes.Equal(srcBytesBefore, srcBytesAfter) {
		t.Fatal("MigrateData mutated source SQLite file")
	}

	// Non-empty target must be refused without Overwrite, and allowed with Overwrite.
	if err := MigrateData(srcPath, pgDSN); err == nil || !strings.Contains(err.Error(), "--force") {
		t.Fatalf("second MigrateData without Overwrite = %v, want --force guard error", err)
	}
	if err := MigrateDataWithOptions(srcPath, pgDSN, MigrateOptions{Overwrite: true}); err != nil {
		t.Fatalf("MigrateDataWithOptions(Overwrite=true): %v", err)
	}

	// Assert sequences and NULLs directly on PostgreSQL BEFORE InitDB runs.
	rawPG, err := gorm.Open(postgres.Open(pgDSN), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("open raw pg: %v", err)
	}
	rawPGSQL, _ := rawPG.DB()
	var nullTagCount int64
	if err := rawPG.Raw("SELECT COUNT(*) FROM inbounds WHERE tag IS NULL").Scan(&nullTagCount).Error; err != nil || nullTagCount != 2 {
		t.Fatalf("null tag count on pg = %d, err = %v, want 2", nullTagCount, err)
	}
	var rawSettings string
	if err := rawPG.Raw("SELECT settings FROM inbounds WHERE id = ?", ib.Id).Scan(&rawSettings).Error; err != nil || rawSettings != `enc:v1:k1:opaque-ciphertext-blob` {
		t.Fatalf("ciphertext modified during MigrateData: %q (err=%v)", rawSettings, err)
	}
	// Verify api_tokens sequence preserved watermark >= 30 without InitDB's help.
	tokAfter := &model.ApiToken{Name: "after-migrate", Token: "hash-after", Enabled: true, Scope: model.ApiScopeAdmin}
	if err := rawPG.Create(tokAfter).Error; err != nil {
		t.Fatalf("insert api_token directly after MigrateData: %v", err)
	}
	if tokAfter.Id <= 30 {
		t.Fatalf("api_tokens sequence did not preserve watermark: got id=%d, want > 30", tokAfter.Id)
	}
	_ = rawPGSQL.Close()

	// Open the migrated PostgreSQL database through InitDB and verify every migrated record.
	t.Setenv("XUI_DB_TYPE", "postgres")
	t.Setenv("XUI_DB_DSN", pgDSN)
	if err := InitDB(""); err != nil {
		t.Fatalf("InitDB(postgres) after migrate: %v", err)
	}
	if !IsPostgres() {
		t.Fatal("expected postgres dialect after InitDB")
	}
	var gotAlert model.AccessAuditAlert
	if err := db.Where("email = ?", "disabled-user").First(&gotAlert).Error; err != nil || gotAlert.Detail != longDetail {
		t.Fatalf("migrated long audit alert detail len=%d err=%v, want len=%d", len(gotAlert.Detail), err, len(longDetail))
	}
	var gotWalSetting model.Setting
	if err := db.Where("key = ?", "in_wal_only").First(&gotWalSetting).Error; err != nil || gotWalSetting.Value != "from-wal" {
		t.Fatalf("wal-only setting missing after migrate: %+v err=%v", gotWalSetting, err)
	}
	var gotClient model.ClientRecord
	if err := db.Where("email = ?", "disabled-user").First(&gotClient).Error; err != nil {
		t.Fatalf("load client on pg: %v", err)
	}
	if gotClient.Enable {
		t.Fatal("disabled client flipped to Enable=true during MigrateData")
	}
	var gotHost model.Host
	if err := db.First(&gotHost, host.Id).Error; err != nil {
		t.Fatalf("load host on pg: %v", err)
	}
	if !slices.Equal(gotHost.ExcludeFromSubTypes, []string{"clash", "json"}) || !slices.Equal(gotHost.NodeGuids, []string{"node-guid-1"}) {
		t.Fatalf("host json fields = (%v, %v)", gotHost.ExcludeFromSubTypes, gotHost.NodeGuids)
	}
	var gotBal model.SubBalancer
	if err := db.First(&gotBal, bal.Id).Error; err != nil {
		t.Fatalf("load sub_balancer on pg: %v", err)
	}
	if !slices.Equal(gotBal.InboundIds, []int{ib.Id}) || gotBal.MemberWeights[ib.Id] != 2.5 {
		t.Fatalf("sub_balancer json fields = (%v, %v)", gotBal.InboundIds, gotBal.MemberWeights)
	}
	var pgPanelID string
	if err := db.Raw("SELECT panel_id FROM lifecycle_installation").Scan(&pgPanelID).Error; err != nil || pgPanelID != srcPanelID {
		t.Fatalf("pg panel_id = %q, want %q (err=%v)", pgPanelID, srcPanelID, err)
	}
	var peerEnrolled bool
	if err := db.Raw("SELECT enrolled FROM master_peer WHERE target_id='B'").Scan(&peerEnrolled).Error; err != nil || !peerEnrolled {
		t.Fatalf("master_peer enrolled = %v, err = %v", peerEnrolled, err)
	}
	if err := CloseDB(); err != nil {
		t.Fatalf("CloseDB(pg): %v", err)
	}

	// Verify openPostgresWithLockTimeout enforces lock_timeout across the whole connection (including AutoMigrate).
	ltDB, ltSQL, err := openPostgresWithLockTimeout(pgDSN, "30000")
	if err != nil {
		t.Fatalf("openPostgresWithLockTimeout: %v", err)
	}
	var lockTimeout string
	if err := ltDB.Raw("SHOW lock_timeout").Scan(&lockTimeout).Error; err != nil || lockTimeout != "30s" {
		_ = ltSQL.Close()
		t.Fatalf("SHOW lock_timeout = %q, err = %v, want 30s", lockTimeout, err)
	}
	_ = ltSQL.Close()

	// Export PostgreSQL -> SQLite refuses overwriting an existing file and preserves data + NULLs.
	exportedPath := filepath.Join(dir, "exported.db")
	if err := ExportPostgresToSQLite(pgDSN, exportedPath); err != nil {
		t.Fatalf("ExportPostgresToSQLite: %v", err)
	}
	if err := ExportPostgresToSQLite(pgDSN, exportedPath); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("ExportPostgresToSQLite onto existing file = %v, want already exists error", err)
	}
	t.Setenv("XUI_DB_TYPE", "sqlite")
	if err := InitDB(exportedPath); err != nil {
		t.Fatalf("InitDB(exported sqlite): %v", err)
	}
	var expNullTagCount int64
	if err := db.Raw("SELECT COUNT(*) FROM inbounds WHERE tag IS NULL").Scan(&expNullTagCount).Error; err != nil || expNullTagCount != 2 {
		t.Fatalf("exported null tag count = %d, err = %v, want 2", expNullTagCount, err)
	}
	var expHost model.Host
	if err := db.First(&expHost, host.Id).Error; err != nil {
		t.Fatalf("load exported host: %v", err)
	}
	if !slices.Equal(expHost.ExcludeFromSubTypes, []string{"clash", "json"}) {
		t.Fatalf("exported host ExcludeFromSubTypes = %v", expHost.ExcludeFromSubTypes)
	}
	var expClient model.ClientRecord
	if err := db.Where("email = ?", "disabled-user").First(&expClient).Error; err != nil || expClient.Enable {
		t.Fatalf("exported client = %+v, err = %v", expClient, err)
	}
	var expReceipt model.XrayTrafficReceipt
	if err := db.First(&expReceipt, 1).Error; err != nil || expReceipt.SampleID != "sample-99" {
		t.Fatalf("exported receipt = %+v, err = %v", expReceipt, err)
	}
	var expPanelID string
	if err := db.Raw("SELECT panel_id FROM lifecycle_installation").Scan(&expPanelID).Error; err != nil || expPanelID != srcPanelID {
		t.Fatalf("exported panel_id = %q, want %q (err=%v)", expPanelID, srcPanelID, err)
	}
}

func TestIsSQLiteReadOnlyOpenError(t *testing.T) {
	for _, err := range []error{
		sqlite3.Error{Code: sqlite3.ErrBusy},
		sqlite3.Error{Code: sqlite3.ErrLocked},
		errors.New("source sqlite database is busy"),
		errors.New("database is locked"),
	} {
		if isSQLiteReadOnlyOpenError(err) {
			t.Fatalf("isSQLiteReadOnlyOpenError(%v) = true, want false", err)
		}
	}
	for _, err := range []error{
		sqlite3.Error{Code: sqlite3.ErrReadonly},
		sqlite3.Error{Code: sqlite3.ErrCantOpen},
		os.ErrPermission,
		errors.New("attempt to write a readonly database"),
	} {
		if !isSQLiteReadOnlyOpenError(err) {
			t.Fatalf("isSQLiteReadOnlyOpenError(%v) = false, want true", err)
		}
	}
}
