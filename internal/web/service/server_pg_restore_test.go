package service

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/config"
	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/testpg"

	"github.com/jackc/pgx/v5"
)

func writeTestRootCAPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPgConnEnvParsing(t *testing.T) {
	// Ambient PG* variables must be stripped so they cannot redirect pg_dump/pg_restore.
	t.Setenv("PGHOST", "evil.example.invalid")
	t.Setenv("PGSSLMODE", "disable")
	caPath := writeTestRootCAPEM(t)

	env, dbname, schema, err := pgConnEnv("postgres://xui:s3cret@127.0.0.1:5439/paneldb?sslmode=verify-full&sslrootcert=" + caPath + "&search_path=myschema")
	if err != nil {
		t.Fatalf("pgConnEnv(uri): %v", err)
	}
	if dbname != "paneldb" || schema != "myschema" {
		t.Fatalf("dbname=%q schema=%q", dbname, schema)
	}
	joined := strings.Join(env, "\n")
	for _, want := range []string{"PGHOST=127.0.0.1", "PGPORT=5439", "PGDATABASE=paneldb", "PGUSER=xui", "PGPASSWORD=s3cret", "PGSSLMODE=verify-full", "PGSSLROOTCERT=" + caPath} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing %q in env", want)
		}
	}
	if strings.Contains(joined, "evil.example.invalid") {
		t.Fatal("inherited PGHOST leaked into pgConnEnv output")
	}

	// Libpq key=value with single-quoted password containing spaces and escapes.
	kvDSN := "host=127.0.0.1 port=5439 user=xui password='my s3cret pass' dbname=paneldb sslmode=require search_path=custom_schema"
	kvEnv, kvDB, kvSchema, err := pgConnEnv(kvDSN)
	if err != nil {
		t.Fatalf("pgConnEnv(libpq): %v", err)
	}
	if kvDB != "paneldb" || kvSchema != "custom_schema" {
		t.Fatalf("libpq dbname=%q schema=%q", kvDB, kvSchema)
	}
	if !strings.Contains(strings.Join(kvEnv, "\n"), "PGPASSWORD=my s3cret pass") {
		t.Fatal("quoted libpq password with spaces was mangled")
	}

	// All standard sslmodes (including omitted, prefer, and allow) must work on URI and libpq DSNs.
	for _, tc := range []struct {
		name string
		dsn  string
	}{
		{"uri-no-sslmode", "postgres://xui:s3cret@127.0.0.1:5439/paneldb"},
		{"uri-prefer", "postgres://xui:s3cret@127.0.0.1:5439/paneldb?sslmode=prefer"},
		{"uri-allow", "postgres://xui:s3cret@127.0.0.1:5439/paneldb?sslmode=allow"},
		{"uri-disable", "postgres://xui:s3cret@127.0.0.1:5439/paneldb?sslmode=disable"},
		{"uri-require", "postgres://xui:s3cret@127.0.0.1:5439/paneldb?sslmode=require"},
		{"kv-no-sslmode", "host=127.0.0.1 port=5439 user=xui password=s3cret dbname=paneldb"},
		{"kv-prefer", "host=127.0.0.1 port=5439 user=xui password=s3cret dbname=paneldb sslmode=prefer"},
	} {
		if _, dbName, _, err := pgConnEnv(tc.dsn); err != nil || dbName != "paneldb" {
			t.Fatalf("pgConnEnv(%s): dbname=%q err=%v", tc.name, dbName, err)
		}
	}

	// Reject unsupported schemes, missing database, multi-schema search_path, and multi-host DSNs.
	for _, bad := range []string{
		"mysql://x/y",
		"postgres://localhost/",
		"postgres://xui:pass@127.0.0.1:5432/paneldb?search_path=a,b",
		"postgres://xui:pass@host1:5432,host2:5432/paneldb",
	} {
		if _, _, _, err := pgConnEnv(bad); err == nil {
			t.Fatalf("pgConnEnv unexpectedly accepted %q", bad)
		}
	}

	// sanitizePgToolStderr scrubs credentials and bounds output length.
	longErr := "pg_restore: error with s3cret and " + strings.Repeat("x", 800)
	sanitized := sanitizePgToolStderr(longErr, "postgres://xui:s3cret@127.0.0.1:5439/paneldb")
	if strings.Contains(sanitized, "s3cret") || len(sanitized) > 520 {
		t.Fatalf("sanitizePgToolStderr leaked secret or exceeded cap: len=%d val=%q", len(sanitized), sanitized)
	}
}

func TestPgToolVersionAndArchiveValidation(t *testing.T) {
	if err := checkPgMajorCompatibility("pg_restore", 17, 16); err == nil || !strings.Contains(err.Error(), "transaction_timeout") {
		t.Fatalf("expected PG17->PG16 pg_restore error, got %v", err)
	}
	// Newer pg_dump against PG <=16 warns only and remains allowed for backups.
	if err := checkPgMajorCompatibility("pg_dump", 19, 16); err != nil {
		t.Fatalf("expected PG19 pg_dump -> PG16 to be allowed, got %v", err)
	}
	if err := checkPgMajorCompatibility("pg_dump", 16, 18); err == nil {
		t.Fatal("expected PG16 pg_dump -> PG18 incompatibility error")
	}
	if err := checkPgMajorCompatibility("pg_restore", 16, 16); err != nil {
		t.Fatalf("unexpected error for 16->16: %v", err)
	}
	if err := checkPgMajorCompatibility("pg_restore", 18, 18); err != nil {
		t.Fatalf("unexpected error for 18->18: %v", err)
	}
	if err := checkPgRollbackPairCompatibility(18, 16, 16); err == nil {
		t.Fatal("expected rollback pair rejection when pg_dump > pg_restore")
	}
	if err := checkPgRollbackPairCompatibility(16, 16, 17); err == nil {
		t.Fatal("expected rollback pair rejection when pg_dump < serverMajor")
	}
	if err := checkPgRollbackPairCompatibility(16, 16, 16); err != nil {
		t.Fatalf("unexpected rollback pair error for 16/16/16: %v", err)
	}

	// findPgTool prefers a side-by-side binary matching serverMajor over PATH.
	fakeDir := t.TempDir()
	fakeTool := filepath.Join(fakeDir, "pg_restore")
	if err := os.WriteFile(fakeTool, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	origDirs := pgVersionedToolDirs
	pgVersionedToolDirs = func(major int) []string {
		if major == 16 {
			return []string{fakeDir}
		}
		return nil
	}
	t.Cleanup(func() { pgVersionedToolDirs = origDirs })
	gotTool, err := findPgTool("pg_restore", 16)
	if err != nil || gotTool != fakeTool {
		t.Fatalf("findPgTool(16) = (%q, %v), want %q", gotTool, err, fakeTool)
	}

	validTOC := `; Archive created
10; 1259 1 TABLE public users xui
11; 1259 2 TABLE public settings xui
12; 1259 3 TABLE public inbounds xui
13; 1259 4 TABLE public clients xui
14; 1259 5 TABLE public lifecycle_installation xui
20; 0 1 TABLE DATA public users xui
21; 0 2 TABLE DATA public settings xui
22; 0 3 TABLE DATA public inbounds xui
23; 0 4 TABLE DATA public clients xui
24; 0 5 TABLE DATA public lifecycle_installation xui
`
	if err := validatePgRestoreTOC(validTOC, "public"); err != nil {
		t.Fatalf("validatePgRestoreTOC(valid): %v", err)
	}
	if err := validatePgRestoreTOC(validTOC, "other_schema"); err == nil || !strings.Contains(err.Error(), "public") {
		t.Fatalf("expected cross-schema rejection mentioning public, got %v", err)
	}
	if err := validatePgRestoreTOC("10; 1259 1 TABLE public users xui\n", "public"); err == nil {
		t.Fatal("expected missing tables/data TOC rejection")
	}

	// MixedCase and space-containing schema names must validate and report accurately.
	for _, sc := range []string{"MixedCase", "my schema"} {
		toc := strings.ReplaceAll(validTOC, " public ", " "+sc+" ")
		if err := validatePgRestoreTOC(toc, sc); err != nil {
			t.Fatalf("validatePgRestoreTOC(%q): %v", sc, err)
		}
		if err := validatePgRestoreTOC(toc, "public"); err == nil || !strings.Contains(err.Error(), sc) {
			t.Fatalf("validatePgRestoreTOC(%q vs public) = %v, want error mentioning %q", sc, err, sc)
		}
	}
}

func TestPgRestoreReadFailureErrorMessages(t *testing.T) {
	err := pgRestoreReadFailureError("pg_restore: error: unsupported version (1.16) in file header", "16.4")
	if err == nil || !strings.Contains(err.Error(), "PostgreSQL 17") || !strings.Contains(err.Error(), "16.4") {
		t.Fatalf("unexpected error: %v", err)
	}
	err18 := pgRestoreReadFailureError("pg_restore: error: unsupported version (1.17) in file header", "17.2")
	if err18 == nil || !strings.Contains(err18.Error(), "PostgreSQL 18") {
		t.Fatalf("unexpected pg18 error: %v", err18)
	}
}

func TestServerPostgresBackupMigrationAndRestoreRoundTrip(t *testing.T) {
	pgDSN := testpg.IsolateTest(t)
	if _, err := exec.LookPath("pg_dump"); err != nil {
		t.Skip("pg_dump not installed")
	}
	if _, err := exec.LookPath("pg_restore"); err != nil {
		t.Skip("pg_restore not installed")
	}
	if err := database.InitDB(""); err != nil {
		t.Fatalf("InitDB(postgres): %v", err)
	}
	t.Cleanup(func() { _ = database.CloseDB() })

	svc := &ServerService{}
	if fn := svc.BackupFilename("panel.example.com:2053"); !strings.HasSuffix(fn, ".dump") {
		t.Fatalf("BackupFilename on postgres = %q, want .dump suffix", fn)
	}

	if err := database.GetDB().Create(&model.Setting{Key: "pg_backup_marker", Value: "before-dump"}).Error; err != nil {
		t.Fatalf("seed marker: %v", err)
	}
	// Seed an adopted inbound + replica_fence to confirm post-restore BootReset clears stale credentials.
	adopted := &model.Inbound{UserId: 1, Tag: "adopted-pg", Protocol: model.VLESS, Port: 18443, Enable: true, Settings: `{"clients":[{"email":"stale-user"}]}`, StreamSettings: `{}`}
	if err := database.GetDB().Create(adopted).Error; err != nil {
		t.Fatalf("seed adopted inbound: %v", err)
	}
	if err := database.GetDB().Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',1,NULL,'enrolled',NULL,0,4,'active','client-lifecycle-v1','old-boot','{}',NULL)`).Error; err != nil {
		t.Fatalf("seed replica_fence: %v", err)
	}
	if err := database.GetDB().Exec(`INSERT INTO replica_inbound(authority_id,target_id,inbound_id,generation,enable_epoch,enabled,deleted,digest,applied_generation,runtime_status,content,local_inbound_id)
	 VALUES('M','B','i9',1,1,true,false,'d',1,'serving','{}'::bytea,?)`, adopted.Id).Error; err != nil {
		t.Fatalf("seed replica_inbound: %v", err)
	}

	dumpBytes, err := svc.GetDb()
	if err != nil {
		t.Fatalf("GetDb(postgres): %v", err)
	}
	if !bytes.HasPrefix(dumpBytes, []byte("PGDMP")) {
		t.Fatalf("GetDb output does not start with PGDMP header")
	}

	// Verify pg_restore --list accepts the dump and validates target schema contents.
	dumpPath := filepath.Join(t.TempDir(), "backup.dump")
	if err := os.WriteFile(dumpPath, dumpBytes, 0o600); err != nil {
		t.Fatalf("write dump: %v", err)
	}
	restoreBin, _ := exec.LookPath("pg_restore")
	target, err := resolveActivePostgresTarget(pgDSN)
	if err != nil {
		t.Fatalf("resolveActivePostgresTarget: %v", err)
	}
	if err := checkPgRestoreArchiveContents(restoreBin, dumpPath, target.schema); err != nil {
		t.Fatalf("checkPgRestoreArchiveContents: %v", err)
	}
	if err := checkPgRestoreArchiveContents(restoreBin, dumpPath, "wrong_schema"); err == nil {
		t.Fatal("checkPgRestoreArchiveContents accepted dump for wrong_schema")
	}

	// Mutate database after backup, then restore and run resetReplicaAfterRestore.
	if err := database.GetDB().Model(&model.Setting{}).Where("key = ?", "pg_backup_marker").Update("value", "mutated").Error; err != nil {
		t.Fatalf("mutate marker: %v", err)
	}
	if err := database.CloseDB(); err != nil {
		t.Fatalf("CloseDB: %v", err)
	}
	if err := runPgRestoreTarget(restoreBin, pgDSN, target, dumpPath); err != nil {
		t.Fatalf("runPgRestoreTarget: %v", err)
	}
	if err := database.InitDB(""); err != nil {
		t.Fatalf("reopen InitDB after pg_restore: %v", err)
	}
	var restoredVal string
	if err := database.GetDB().Model(&model.Setting{}).Where("key = ?", "pg_backup_marker").Pluck("value", &restoredVal).Error; err != nil || restoredVal != "before-dump" {
		t.Fatalf("restored marker = %q, err = %v, want before-dump", restoredVal, err)
	}
	if err := resetReplicaAfterRestore(); err != nil {
		t.Fatalf("resetReplicaAfterRestore: %v", err)
	}
	var clearedSettings string
	if err := database.GetDB().Raw("SELECT settings FROM inbounds WHERE id = ?", adopted.Id).Scan(&clearedSettings).Error; err != nil || strings.Contains(clearedSettings, "stale-user") {
		t.Fatalf("adopted inbound still kept stale credential after restore: %q (err=%v)", clearedSettings, err)
	}

	// Build an authority-populated dump that InitDB must reject, then verify
	// restorePostgresDump automatically rolls back live-data without panicking.
	if err := database.GetDB().Exec(`INSERT INTO lifecycle_identity VALUES('id-authority-reject','client',1,false)`).Error; err != nil {
		t.Fatalf("seed authority row: %v", err)
	}
	badDumpBytes, err := svc.GetDb()
	if err != nil {
		t.Fatalf("GetDb(authority dump): %v", err)
	}
	if err := database.CloseDB(); err != nil {
		t.Fatalf("CloseDB before rollback test: %v", err)
	}
	if err := runPgRestoreTarget(restoreBin, pgDSN, target, dumpPath); err != nil {
		t.Fatalf("restore clean state before rollback test: %v", err)
	}
	if err := database.InitDB(""); err != nil {
		t.Fatalf("reopen clean state: %v", err)
	}
	if err := database.GetDB().Model(&model.Setting{}).Where("key = ?", "pg_backup_marker").Update("value", "live-data").Error; err != nil {
		t.Fatalf("set live-data marker: %v", err)
	}
	badDumpFile, err := os.CreateTemp(t.TempDir(), "bad-*.dump")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badDumpFile.Write(badDumpBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := badDumpFile.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	defer badDumpFile.Close()
	rbErr := svc.restorePostgresDump(badDumpFile, false)
	if rbErr == nil || !strings.Contains(rbErr.Error(), "restored automatically") {
		t.Fatalf("restorePostgresDump(rejected archive) = %v, want automatic rollback error", rbErr)
	}
	var liveMarker string
	if err := database.GetDB().Model(&model.Setting{}).Where("key = ?", "pg_backup_marker").Pluck("value", &liveMarker).Error; err != nil || liveMarker != "live-data" {
		t.Fatalf("live-data lost after automatic rollback: got %q err=%v", liveMarker, err)
	}

	// Rollback failure must preserve fallback.dump in XUI_DB_FOLDER (0600) and not claim DB unchanged.
	dbFolder := t.TempDir()
	t.Setenv("XUI_DB_FOLDER", dbFolder)
	if err := database.GetDB().Exec(`CREATE TABLE extra_fk_blocker (id int PRIMARY KEY, user_id bigint REFERENCES users(id))`).Error; err != nil {
		t.Fatalf("create extra_fk_blocker: %v", err)
	}
	if err := database.GetDB().Exec(`INSERT INTO lifecycle_identity VALUES('id-rollback-fail','client',2,false)`).Error; err != nil {
		t.Fatalf("seed authority row for rollback-fail dump: %v", err)
	}
	fkFailDumpBytes, err := svc.GetDb()
	if err != nil {
		t.Fatalf("GetDb(fkFailDump): %v", err)
	}
	if err := database.GetDB().Exec(`DROP TABLE extra_fk_blocker`).Error; err != nil {
		t.Fatalf("drop extra_fk_blocker: %v", err)
	}
	if err := database.CloseDB(); err != nil {
		t.Fatalf("CloseDB before rollback-fail test: %v", err)
	}
	if err := runPgRestoreTarget(restoreBin, pgDSN, target, dumpPath); err != nil {
		t.Fatalf("restore clean state before rollback-fail test: %v", err)
	}
	if err := database.InitDB(""); err != nil {
		t.Fatalf("reopen clean state before rollback-fail test: %v", err)
	}
	if err := database.GetDB().Model(&model.Setting{}).Where("key = ?", "pg_backup_marker").Update("value", "live-data").Error; err != nil {
		t.Fatalf("set live-data marker before rollback-fail test: %v", err)
	}
	fkDumpFile, err := os.CreateTemp(t.TempDir(), "fkfail-*.dump")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fkDumpFile.Write(fkFailDumpBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := fkDumpFile.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	defer fkDumpFile.Close()
	fkRbErr := svc.restorePostgresDump(fkDumpFile, false)
	if fkRbErr == nil || !strings.Contains(fkRbErr.Error(), "preserved at "+config.GetDBFolderPath()) {
		t.Fatalf("expected rollback failure preserving fallback in %s, got %v", config.GetDBFolderPath(), fkRbErr)
	}
	if strings.Contains(fkRbErr.Error(), "database left unchanged") {
		t.Fatalf("rollback failure misleadingly claimed database left unchanged: %v", fkRbErr)
	}
	savedMatches, err := filepath.Glob(filepath.Join(dbFolder, "pg-rollback-*.dump"))
	if err != nil || len(savedMatches) != 1 {
		t.Fatalf("expected 1 preserved rollback dump in %s, got %v (err=%v)", dbFolder, savedMatches, err)
	}
	savedInfo, err := os.Stat(savedMatches[0])
	if err != nil || savedInfo.Mode().Perm() != 0o600 {
		t.Fatalf("preserved rollback dump mode = %v, err = %v, want 0600", savedInfo, err)
	}
	// Drop blocker table via pgx and confirm manual recovery from the preserved rollback dump works.
	if err := runPgRestoreTarget(restoreBin, pgDSN, target, savedMatches[0]); err == nil {
		t.Fatal("expected raw restore onto extra_fk_blocker to fail until blocker table is dropped")
	}
	dropConn, err := pgx.Connect(context.Background(), pgDSN)
	if err != nil {
		t.Fatalf("pgx.Connect to drop extra_fk_blocker: %v", err)
	}
	if _, err := dropConn.Exec(context.Background(), "DROP TABLE IF EXISTS extra_fk_blocker"); err != nil {
		_ = dropConn.Close(context.Background())
		t.Fatalf("drop extra_fk_blocker: %v", err)
	}
	_ = dropConn.Close(context.Background())
	if err := runPgRestoreTarget(restoreBin, pgDSN, target, savedMatches[0]); err != nil {
		t.Fatalf("manual recovery from preserved rollback dump failed: %v", err)
	}
	if err := database.InitDB(""); err != nil {
		t.Fatalf("InitDB after manual recovery: %v", err)
	}
	var recoveredVal string
	if err := database.GetDB().Model(&model.Setting{}).Where("key = ?", "pg_backup_marker").Pluck("value", &recoveredVal).Error; err != nil || recoveredVal != "live-data" {
		t.Fatalf("recovered marker = %q, err = %v, want live-data", recoveredVal, err)
	}

	// GetMigrationFile on PostgreSQL writes a valid SQLite .db file and cleans it up on cleanup().
	migFilePath, migFileName, migCleanup, err := svc.GetMigrationFile()
	if err != nil {
		t.Fatalf("GetMigrationFile(postgres): %v", err)
	}
	if migFileName != "x-ui.db" {
		migCleanup()
		t.Fatalf("GetMigrationFile name = %q, want x-ui.db", migFileName)
	}
	migBytes, err := os.ReadFile(migFilePath)
	migCleanup()
	if err != nil {
		t.Fatalf("read GetMigrationFile: %v", err)
	}
	if _, statErr := os.Stat(migFilePath); !os.IsNotExist(statErr) {
		t.Fatalf("GetMigrationFile cleanup did not remove %s", migFilePath)
	}
	if !bytes.HasPrefix(migBytes, []byte("SQLite format 3\x00")) {
		t.Fatalf("GetMigrationFile len=%d does not start with SQLite header", len(migBytes))
	}

	// Verify migrateSQLiteIntoPostgres still runs host-setting preservation and replica reset on ErrPostCommitSequenceSync.
	hostPort := "24444"
	if err := (&SettingService{}).saveSetting("webPort", hostPort); err != nil {
		t.Fatalf("save host webPort: %v", err)
	}
	srcSQLite := filepath.Join(t.TempDir(), "seq-warn.db")
	if err := os.WriteFile(srcSQLite, migBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := database.CloseDB(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XUI_DB_TYPE", "sqlite")
	if err := database.InitDB(srcSQLite); err != nil {
		t.Fatalf("open srcSQLite: %v", err)
	}
	if err := (&SettingService{}).saveSetting("webPort", "11111"); err != nil {
		t.Fatalf("set imported webPort: %v", err)
	}
	if err := database.GetDB().Exec(`DELETE FROM hosts`).Error; err != nil {
		t.Fatalf("clear hosts in srcSQLite: %v", err)
	}
	if err := database.GetDB().Exec(`INSERT OR REPLACE INTO sqlite_sequence(name, seq) VALUES('hosts', 5000)`).Error; err != nil {
		t.Fatalf("bump hosts sqlite_sequence: %v", err)
	}
	seqAdopted := &model.Inbound{UserId: 1, Tag: "adopted-seq-warn", Protocol: model.VLESS, Port: 19443, Enable: true, Settings: `{"clients":[{"email":"stale-seq-user"}]}`, StreamSettings: `{}`}
	if err := database.GetDB().Create(seqAdopted).Error; err != nil {
		t.Fatalf("seed adopted inbound in srcSQLite: %v", err)
	}
	if err := database.GetDB().Exec(`INSERT OR REPLACE INTO replica_fence VALUES('M','B','bearer',1,NULL,'enrolled',NULL,0,4,'active','client-lifecycle-v1','old-boot','{}',NULL)`).Error; err != nil {
		t.Fatalf("seed replica_fence in srcSQLite: %v", err)
	}
	if err := database.GetDB().Exec(`INSERT OR REPLACE INTO replica_inbound(authority_id,target_id,inbound_id,generation,enable_epoch,enabled,deleted,digest,applied_generation,runtime_status,content,local_inbound_id)
	 VALUES('M','B','i9',1,1,1,0,'d',1,'serving',X'7B7D',?)`, seqAdopted.Id).Error; err != nil {
		t.Fatalf("seed replica_inbound in srcSQLite: %v", err)
	}
	if err := database.CloseDB(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XUI_DB_TYPE", "postgres")
	if err := database.InitDB(""); err != nil {
		t.Fatalf("reopen postgres before seq-warn import: %v", err)
	}
	if err := database.GetDB().Exec(`ALTER SEQUENCE hosts_id_seq MAXVALUE 100`).Error; err != nil {
		t.Fatalf("cap hosts_id_seq MAXVALUE: %v", err)
	}
	srcFile, err := os.Open(srcSQLite)
	if err != nil {
		t.Fatal(err)
	}
	defer srcFile.Close()
	if err := svc.migrateSQLiteIntoPostgres(srcFile, false, true); err != nil && !strings.Contains(err.Error(), "failed to start Xray") {
		t.Fatalf("migrateSQLiteIntoPostgres with post-commit seq sync warning: %v", err)
	}
	var keptPort string
	if err := database.GetDB().Model(&model.Setting{}).Where("key = ?", "webPort").Pluck("value", &keptPort).Error; err != nil || keptPort != hostPort {
		t.Fatalf("host webPort after ErrPostCommitSequenceSync = %q, err = %v, want %q", keptPort, err, hostPort)
	}
	var seqCleared string
	if err := database.GetDB().Raw("SELECT settings FROM inbounds WHERE tag = ?", "adopted-seq-warn").Scan(&seqCleared).Error; err != nil || strings.Contains(seqCleared, "stale-seq-user") {
		t.Fatalf("adopted inbound kept stale credential after ErrPostCommitSequenceSync: %q (err=%v)", seqCleared, err)
	}

	// Also verify GetMigration (in-memory wrapper) exports valid SQLite containing live-data.
	migPath := filepath.Join(t.TempDir(), "migration.db")
	if err := os.WriteFile(migPath, migBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := database.CloseDB(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XUI_DB_TYPE", "sqlite")
	if err := database.InitDB(migPath); err != nil {
		t.Fatalf("InitDB(migration sqlite): %v", err)
	}
	var migVal string
	if err := database.GetDB().Model(&model.Setting{}).Where("key = ?", "pg_backup_marker").Pluck("value", &migVal).Error; err != nil || migVal != "live-data" {
		t.Fatalf("migration sqlite marker = %q, err = %v, want live-data", migVal, err)
	}

	// Verify real pg_dump + TOC validation + pg_restore on MixedCase and space-containing schema names.
	baseDSN := testpg.TestDSN()
	if baseU, err := url.Parse(baseDSN); err == nil && (baseU.Scheme == "postgres" || baseU.Scheme == "postgresql") {
		if err := database.CloseDB(); err != nil {
			t.Fatal(err)
		}
		adminConn, err := pgx.Connect(context.Background(), baseDSN)
		if err != nil {
			t.Fatalf("pgx.Connect(baseDSN): %v", err)
		}
		t.Cleanup(func() { _ = adminConn.Close(context.Background()) })

		for _, sc := range []string{
			fmt.Sprintf("MixedCase_%d", time.Now().UnixNano()),
			fmt.Sprintf("My Schema %d", time.Now().UnixNano()),
		} {
			quoted := pgx.Identifier{sc}.Sanitize()
			if _, err := adminConn.Exec(context.Background(), "CREATE SCHEMA "+quoted); err != nil {
				t.Fatalf("CREATE SCHEMA %s: %v", quoted, err)
			}
			t.Cleanup(func() {
				_, _ = adminConn.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+quoted+" CASCADE")
			})
			uCopy := *baseU
			q := uCopy.Query()
			q.Set("search_path", quoted)
			uCopy.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
			scDSN := uCopy.String()

			t.Setenv("XUI_DB_TYPE", "postgres")
			t.Setenv("XUI_DB_DSN", scDSN)
			if err := database.InitDB(""); err != nil {
				t.Fatalf("InitDB(%q): %v", sc, err)
			}
			if err := database.GetDB().Create(&model.Setting{Key: "schema_marker", Value: sc}).Error; err != nil {
				t.Fatalf("seed schema_marker(%q): %v", sc, err)
			}
			scDump, err := svc.GetDb()
			if err != nil {
				t.Fatalf("GetDb(%q): %v", sc, err)
			}
			scDumpPath := filepath.Join(t.TempDir(), "schema.dump")
			if err := os.WriteFile(scDumpPath, scDump, 0o600); err != nil {
				t.Fatal(err)
			}
			scTarget, err := resolveActivePostgresTarget(scDSN)
			if err != nil {
				t.Fatalf("resolveActivePostgresTarget(%q): %v", sc, err)
			}
			if scTarget.schema != sc {
				t.Fatalf("resolved schema = %q, want %q", scTarget.schema, sc)
			}
			if err := checkPgRestoreArchiveContents(restoreBin, scDumpPath, scTarget.schema); err != nil {
				t.Fatalf("checkPgRestoreArchiveContents(%q): %v", sc, err)
			}
			if err := database.GetDB().Model(&model.Setting{}).Where("key = ?", "schema_marker").Update("value", "changed").Error; err != nil {
				t.Fatalf("mutate schema_marker(%q): %v", sc, err)
			}
			if err := database.CloseDB(); err != nil {
				t.Fatal(err)
			}
			if err := runPgRestoreTarget(restoreBin, scDSN, scTarget, scDumpPath); err != nil {
				t.Fatalf("runPgRestoreTarget(%q): %v", sc, err)
			}
			if err := database.InitDB(""); err != nil {
				t.Fatalf("reopen InitDB(%q): %v", sc, err)
			}
			var gotMarker string
			if err := database.GetDB().Model(&model.Setting{}).Where("key = ?", "schema_marker").Pluck("value", &gotMarker).Error; err != nil || gotMarker != sc {
				t.Fatalf("restored schema_marker(%q) = %q, err = %v", sc, gotMarker, err)
			}
			if err := database.CloseDB(); err != nil {
				t.Fatal(err)
			}
		}
	}
}
