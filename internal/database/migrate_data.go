package database

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/mattn/go-sqlite3"
	"gorm.io/driver/postgres"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/schema"
)

// ErrPostCommitSequenceSync indicates migration data committed, while
// post-commit sequence advancement failed.
var ErrPostCommitSequenceSync = errors.New("post-commit sequence resync failed")

// MigrateOptions controls destination overwrite behavior and timeout for
// SQLite -> PostgreSQL migration.
type MigrateOptions struct {
	Overwrite bool
	Timeout   time.Duration
}

// migrationModels lists every GORM panel model in FK-safe order for cross-DB
// migration; TestMigrationModelsMatchPanelModels pins it against allModels().
func migrationModels() []any {
	return []any{
		&model.User{},
		&model.Setting{},
		&model.HistoryOfSeeders{},
		&model.Node{},
		&model.ApiToken{},
		&model.Inbound{},
		&xray.ClientTraffic{},
		&model.OutboundTraffics{},
		&model.InboundClientIps{},
		&model.ClientAccount{},
		&model.ClientRecord{},
		&model.ClientInbound{},
		&model.ClientExternalLink{},
		&model.ClientGroup{},
		&model.InboundFallback{},
		&model.InboundReachGrant{},
		&model.Host{},
		&model.HostTombstone{},
		&model.NodeClientTraffic{},
		&model.NodeClientIp{},
		&model.ClientGlobalTraffic{},
		&model.NodePendingReset{},
		&model.OutboundSubscription{},
		&model.SubBalancer{},
		&model.AccessAuditDaily{},
		&model.AccessAuditClientIP{},
		&model.AccessAuditAlert{},
		&model.TrafficHourly{},
		&model.TrafficDaily{},
		&model.LandingAlias{},
		&model.XrayTrafficReceipt{},
		&model.CoreClientName{},
	}
}

type lifecycleCopyTable struct {
	name     string
	columns  []string
	boolCols map[string]bool
}

var lifecycleCopyTables = []lifecycleCopyTable{
	{name: "lifecycle_installation", columns: []string{"singleton", "panel_id", "schema_version"}},
	{name: "cutover_unit", columns: []string{"unit_id", "mode", "manifest_hash", "barrier_id", "legacy_mapping", "checkpoint", "seed_acks"}},
	{name: "desired_inbound", columns: []string{"target_id", "inbound_id", "generation", "content", "digest", "ack_generation", "ack_digest", "retry_at_ms", "retry_count"}},
	{name: "replica_fence", columns: []string{"authority_id", "target_id", "auth_kind", "api_token_id", "mtls_cert_sha256", "pairing_state", "nonce_hash", "nonce_deadline_ms", "epoch", "mode", "protocol", "boot_id", "highest_versions", "enrollment_result"}},
	{
		name:     "replica_inbound",
		columns:  []string{"authority_id", "target_id", "inbound_id", "generation", "enable_epoch", "enabled", "deleted", "digest", "applied_generation", "runtime_status", "content", "local_inbound_id"},
		boolCols: map[string]bool{"enabled": true, "deleted": true},
	},
	{
		name:     "replica_receipt",
		columns:  []string{"authority_id", "target_id", "client_id", "source_id", "stream_id", "window", "seq", "final"},
		boolCols: map[string]bool{"final": true},
	},
	{
		name:     "replica_link",
		columns:  []string{"authority_id", "target_id", "inbound_id", "client_id", "generation", "removed", "grant_key", "lease_seq", "cutoff_ms", "issued_ms", "status"},
		boolCols: map[string]bool{"removed": true},
	},
	{
		name:     "replica_member",
		columns:  []string{"authority_id", "target_id", "client_id", "contract_id", "membership", "member_revision", "window", "period", "spent", "policy", "local_deny", "deny_reason"},
		boolCols: map[string]bool{"local_deny": true},
	},
	{
		name:     "master_lease",
		columns:  []string{"target_id", "inbound_id", "client_id", "grant_key", "lease_seq", "issued_ms", "until_ms", "measurement_id", "payload", "acknowledged"},
		boolCols: map[string]bool{"acknowledged": true},
	},
	{
		name:     "master_peer",
		columns:  []string{"target_id", "node_id", "authority_id", "epoch", "nonce_hash", "nonce_deadline_ms", "enrolled"},
		boolCols: map[string]bool{"enrolled": true},
	},
}

var allLifecycleTableNames = []string{
	"lifecycle_installation", "cutover_unit", "lifecycle_identity", "lifecycle_contract",
	"lifecycle_member", "lifecycle_binding", "lifecycle_event", "usage_cursor",
	"usage_hour", "usage_pending", "sample_fence", "lifecycle_account_contribution",
	"scheduled_open", "desired_inbound", "replica_fence", "replica_inbound",
	"replica_receipt", "replica_link", "replica_member", "master_lease", "master_peer",
}

// RedactDSNError scrubs passwords from a PostgreSQL DSN before returning errors.
func RedactDSNError(err error, dsn string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if cfg, parseErr := pgx.ParseConfig(strings.TrimSpace(dsn)); parseErr == nil && cfg.Password != "" {
		msg = strings.ReplaceAll(msg, cfg.Password, "***")
	}
	if trimmed := strings.TrimSpace(dsn); trimmed != "" {
		msg = strings.ReplaceAll(msg, trimmed, "<dsn>")
	}
	if msg == err.Error() {
		return err
	}
	return errors.New(msg)
}

// MigrateData copies every row from the SQLite file at srcPath into an empty
// PostgreSQL database at dstDSN inside one transaction without modifying srcPath.
func MigrateData(srcPath, dstDSN string) error {
	return MigrateDataWithOptions(srcPath, dstDSN, MigrateOptions{})
}

// MigrateDataWithOptions copies a validated snapshot of srcPath into dstDSN;
// non-empty PostgreSQL targets require opts.Overwrite.
func MigrateDataWithOptions(srcPath, dstDSN string, opts MigrateOptions) error {
	if dstDSN == "" {
		return errors.New("destination DSN is required")
	}
	if _, err := pgx.ParseConfig(strings.TrimSpace(dstDSN)); err != nil {
		return fmt.Errorf("invalid destination PostgreSQL DSN: %w", RedactDSNError(err, dstDSN))
	}

	tmpDir, snapshotPath, err := snapshotSQLiteToTemp(srcPath)
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	if err := PrepareSQLiteForMigration(snapshotPath); err != nil {
		return fmt.Errorf("validate source sqlite: %w", err)
	}

	src, err := gorm.Open(sqlite.Open(snapshotPath+"?mode=ro&_busy_timeout=10000"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		return fmt.Errorf("open sqlite snapshot: %w", err)
	}
	srcSQL, err := src.DB()
	if err != nil {
		return err
	}
	defer srcSQL.Close()

	if err := checkSourceLifecycleReadable(src); err != nil {
		return err
	}
	sqliteSeqs, err := readSQLiteSequences(src)
	if err != nil {
		return fmt.Errorf("read sqlite sequence watermarks: %w", err)
	}

	dst, dstSQL, err := openPostgresWithLockTimeout(dstDSN, "30000")
	if err != nil {
		return fmt.Errorf("open postgres destination: %w", RedactDSNError(err, dstDSN))
	}
	defer dstSQL.Close()
	dstSQL.SetConnMaxLifetime(time.Hour)

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	dstCtx := dst.WithContext(ctx)

	if !opts.Overwrite {
		hasData, err := postgresDestinationHasPanelData(dstCtx)
		if err != nil {
			return fmt.Errorf("check postgres destination: %w", RedactDSNError(err, dstDSN))
		}
		if hasData {
			return errors.New("destination PostgreSQL database already contains panel data (pass --force to overwrite)")
		}
	}

	log.Println("Creating destination schema...")
	for _, m := range migrationModels() {
		if err := dstCtx.AutoMigrate(m); err != nil {
			return fmt.Errorf("AutoMigrate %T: %w", m, err)
		}
	}

	totalRows := 0
	txErr := dstCtx.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SET LOCAL lock_timeout = '30s'").Error; err != nil {
			return fmt.Errorf("set lock_timeout: %w", err)
		}
		if err := tx.Exec("ALTER TABLE client_traffics DROP CONSTRAINT IF EXISTS fk_inbounds_client_stats").Error; err != nil {
			return fmt.Errorf("drop legacy foreign key: %w", err)
		}
		if err := tx.Exec(lifecyclePostgresSchema).Error; err != nil {
			return fmt.Errorf("prepare postgres lifecycle schema: %w", err)
		}
		if err := truncateAllMigrationTargets(tx, migrationModels()); err != nil {
			return fmt.Errorf("clear destination tables: %w", err)
		}

		for _, m := range migrationModels() {
			n, err := copyTable(src, tx, m, true)
			if err != nil {
				return fmt.Errorf("copy %T: %w", m, err)
			}
			totalRows += n
			log.Printf("  %-32s %d rows", reflect.TypeOf(m).Elem().Name(), n)
		}
		if err := copyLifecycleTables(src, tx); err != nil {
			return fmt.Errorf("copy lifecycle tables: %w", err)
		}
		if err := verifyLifecycleSingleton(tx); err != nil {
			return err
		}
		return nil
	})
	if txErr != nil {
		return RedactDSNError(txErr, dstDSN)
	}

	// setval is non-transactional in PostgreSQL, so advance only after commit.
	if err := advancePostgresSequencesWithFloors(dstCtx, migrationModels(), sqliteSeqs); err != nil {
		return fmt.Errorf("%w: %w", ErrPostCommitSequenceSync, RedactDSNError(err, dstDSN))
	}

	log.Printf("Migration complete: %d rows across %d tables.", totalRows, len(migrationModels()))
	log.Println("Set XUI_DB_TYPE=postgres and XUI_DB_DSN=... in /etc/default/x-ui, then restart x-ui.")
	return nil
}

// ExportPostgresToSQLite copies a point-in-time snapshot from PostgreSQL at
// srcDSN into a new SQLite file at dstPath without modifying the source.
func ExportPostgresToSQLite(srcDSN, dstPath string) error {
	if srcDSN == "" {
		return errors.New("source DSN is required")
	}
	if _, err := os.Stat(dstPath); err == nil {
		return fmt.Errorf("destination already exists: %s", dstPath)
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o700); err != nil {
		return err
	}

	src, err := gorm.Open(postgres.Open(srcDSN), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		return fmt.Errorf("open postgres source: %w", RedactDSNError(err, srcDSN))
	}
	srcSQL, err := src.DB()
	if err != nil {
		return err
	}
	defer srcSQL.Close()

	// Build inside a private 0700 directory so no intermediate file is exposed.
	stageDir, err := os.MkdirTemp(filepath.Dir(dstPath), ".xui-export-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stageDir)
	stagePath := filepath.Join(stageDir, "export.db")

	dst, err := gorm.Open(sqlite.Open(stagePath+"?_busy_timeout=10000"), &gorm.Config{
		Logger:                                   logger.Discard,
		DisableForeignKeyConstraintWhenMigrating: true,
	})
	if err != nil {
		return fmt.Errorf("open sqlite destination: %w", err)
	}
	dstSQL, err := dst.DB()
	if err != nil {
		return err
	}
	if err := os.Chmod(stagePath, 0o600); err != nil {
		_ = dstSQL.Close()
		return err
	}

	var pgSeqs map[string]int64
	copyErr := ReadSnapshot(src, func(srcTx *gorm.DB) error {
		if err := checkSourceLifecycleReadable(srcTx); err != nil {
			return err
		}
		var err error
		pgSeqs, err = readPostgresSequences(srcTx, migrationModels())
		if err != nil {
			return err
		}
		return copyAllModels(srcTx, dst)
	})
	if copyErr != nil {
		_ = dstSQL.Close()
		return RedactDSNError(copyErr, srcDSN)
	}
	if err := applySQLiteSequenceFloors(dst, pgSeqs); err != nil {
		_ = dstSQL.Close()
		return err
	}
	if err := dstSQL.Close(); err != nil {
		return err
	}
	if err := os.Chmod(stagePath, 0o600); err != nil {
		return err
	}
	if _, err := os.Stat(dstPath); err == nil {
		return fmt.Errorf("destination already exists: %s", dstPath)
	}
	return os.Rename(stagePath, dstPath)
}

func snapshotSQLiteToTemp(srcPath string) (string, string, error) {
	info, err := os.Stat(srcPath)
	if err != nil {
		return "", "", fmt.Errorf("source sqlite not found at %s: %w", srcPath, err)
	}
	if info.IsDir() || info.Size() < 16 {
		return "", "", fmt.Errorf("not a valid sqlite database: %s", srcPath)
	}
	f, err := os.Open(srcPath)
	if err != nil {
		return "", "", fmt.Errorf("open source sqlite: %w", err)
	}
	var hdr [16]byte
	_, readErr := io.ReadFull(f, hdr[:])
	_ = f.Close()
	if readErr != nil || !bytes.Equal(hdr[:], []byte("SQLite format 3\x00")) {
		return "", "", fmt.Errorf("not a valid sqlite database: %s", srcPath)
	}

	tmpDir, err := os.MkdirTemp("", "xui-migrate-src-*")
	if err != nil {
		return "", "", err
	}
	snapshotPath := filepath.Join(tmpDir, "source.db")
	if err := backupSQLiteFileReadOnly(srcPath, snapshotPath); err != nil {
		_ = os.Remove(snapshotPath)
		// Only fall back to raw byte copy when opening fails due to read-only permissions, never busy/locked.
		if !isSQLiteReadOnlyOpenError(err) {
			_ = os.RemoveAll(tmpDir)
			return "", "", fmt.Errorf("snapshot source sqlite: %w", err)
		}
		if copyErr := copySQLiteFilesReadOnly(srcPath, snapshotPath); copyErr != nil {
			_ = os.RemoveAll(tmpDir)
			return "", "", fmt.Errorf("snapshot source sqlite: %w", err)
		}
	}
	if err := os.Chmod(snapshotPath, 0o600); err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", "", err
	}
	return tmpDir, snapshotPath, nil
}

func openPostgresWithLockTimeout(dsn, lockTimeoutMS string) (*gorm.DB, *sql.DB, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, nil, err
	}
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = make(map[string]string)
	}
	if _, has := cfg.RuntimeParams["lock_timeout"]; !has {
		cfg.RuntimeParams["lock_timeout"] = lockTimeoutMS
	}
	sqlDB := stdlib.OpenDB(*cfg)
	gdb, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger:                                   logger.Discard,
		DisableForeignKeyConstraintWhenMigrating: true,
	})
	if err != nil {
		_ = sqlDB.Close()
		return nil, nil, err
	}
	return gdb, sqlDB, nil
}

func isSQLiteReadOnlyOpenError(err error) bool {
	if err == nil {
		return false
	}
	var se sqlite3.Error
	if errors.As(err, &se) {
		if se.Code == sqlite3.ErrBusy || se.Code == sqlite3.ErrLocked {
			return false
		}
		if se.Code == sqlite3.ErrReadonly || se.Code == sqlite3.ErrCantOpen || se.Code == sqlite3.ErrPerm || se.Code == sqlite3.ErrAuth {
			return true
		}
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "busy") || strings.Contains(lower, "locked") {
		return false
	}
	if errors.Is(err, os.ErrPermission) {
		return true
	}
	return strings.Contains(lower, "readonly") ||
		strings.Contains(lower, "read-only") ||
		strings.Contains(lower, "unable to open") ||
		strings.Contains(lower, "permission denied")
}

func sqliteReadOnlyURI(srcPath string) string {
	if absPath, err := filepath.Abs(srcPath); err == nil {
		srcPath = absPath
	}
	slashed := filepath.ToSlash(srcPath)
	escaped := strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23").Replace(slashed)
	return "file:" + escaped + "?mode=ro&_busy_timeout=10000"
}

func backupSQLiteFileReadOnly(srcPath, dstPath string) error {
	ctx := context.Background()
	srcSQL, err := sql.Open(sqliteDriverName, sqliteReadOnlyURI(srcPath))
	if err != nil {
		return err
	}
	defer srcSQL.Close()
	dstSQL, err := sql.Open(sqliteDriverName, dstPath+"?_busy_timeout=10000")
	if err != nil {
		return err
	}
	defer dstSQL.Close()

	srcConn, err := srcSQL.Conn(ctx)
	if err != nil {
		return err
	}
	defer srcConn.Close()
	dstConn, err := dstSQL.Conn(ctx)
	if err != nil {
		return err
	}
	defer dstConn.Close()

	return dstConn.Raw(func(dstDriver any) error {
		dstRaw, ok := dstDriver.(*sqlite3.SQLiteConn)
		if !ok {
			return fmt.Errorf("unexpected dst sqlite driver %T", dstDriver)
		}
		return srcConn.Raw(func(srcDriver any) error {
			srcRaw, ok := srcDriver.(*sqlite3.SQLiteConn)
			if !ok {
				return fmt.Errorf("unexpected src sqlite driver %T", srcDriver)
			}
			bk, err := dstRaw.Backup("main", srcRaw, "main")
			if err != nil {
				return err
			}
			defer func() { _ = bk.Finish() }()
			for attempt := range 50 {
				done, stepErr := bk.Step(-1)
				if stepErr != nil {
					return stepErr
				}
				if done {
					return bk.Finish()
				}
				if attempt == 49 {
					return errors.New("source sqlite database is busy")
				}
				time.Sleep(100 * time.Millisecond)
			}
			return bk.Finish()
		})
	})
}

func copySQLiteFilesReadOnly(srcPath, dstPath string) error {
	if err := copyFile0600(srcPath, dstPath); err != nil {
		return err
	}
	if _, err := os.Stat(srcPath + "-wal"); err == nil {
		if err := copyFile0600(srcPath+"-wal", dstPath+"-wal"); err != nil {
			return err
		}
	}
	return nil
}

func copyFile0600(srcPath, dstPath string) error {
	in, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

func postgresDestinationHasPanelData(dst *gorm.DB) (bool, error) {
	for _, table := range []string{"users", "settings", "inbounds", "clients", "lifecycle_installation"} {
		if !dst.Migrator().HasTable(table) {
			continue
		}
		var count int64
		if err := dst.Raw(`SELECT COUNT(*) FROM "` + table + `"`).Scan(&count).Error; err != nil {
			return false, err
		}
		if count > 0 {
			return true, nil
		}
	}
	return false, nil
}

func copyAllModels(src, dst *gorm.DB) error {
	for _, required := range []string{"users", "settings", "inbounds"} {
		if !src.Migrator().HasTable(required) {
			return fmt.Errorf("source database is missing required panel table %q", required)
		}
	}
	for _, m := range migrationModels() {
		if err := dst.AutoMigrate(m); err != nil {
			return fmt.Errorf("AutoMigrate %T: %w", m, err)
		}
	}
	for _, m := range migrationModels() {
		if _, err := copyTable(src, dst, m, false); err != nil {
			return fmt.Errorf("copy %T: %w", m, err)
		}
	}
	if src.Migrator().HasTable("lifecycle_installation") {
		if err := dst.Exec(lifecycleSchema).Error; err != nil {
			return fmt.Errorf("prepare sqlite lifecycle schema: %w", err)
		}
		if err := copyLifecycleTables(src, dst); err != nil {
			return fmt.Errorf("copy lifecycle tables: %w", err)
		}
		if err := verifyLifecycleSingleton(dst); err != nil {
			return err
		}
	}
	return nil
}

func checkSourceLifecycleReadable(src *gorm.DB) error {
	existing := 0
	for _, table := range allLifecycleTableNames {
		if src.Migrator().HasTable(table) {
			existing++
		}
	}
	if existing == 0 {
		return nil
	}
	if existing != len(allLifecycleTableNames) || !src.Migrator().HasTable("lifecycle_installation") {
		return errLifecycleSchema
	}
	var version int
	if err := src.Raw("SELECT schema_version FROM lifecycle_installation WHERE singleton = 1 AND length(panel_id) = 36").Scan(&version).Error; err != nil || version != 1 {
		return errLifecycleSchema
	}
	var blocked bool
	if err := src.Raw(lifecycleAuthorityBlockedQuery).Scan(&blocked).Error; err != nil {
		return err
	}
	if blocked {
		return errLifecycleReader
	}
	return nil
}

func verifyLifecycleSingleton(gdb *gorm.DB) error {
	var count int64
	if err := gdb.Raw("SELECT COUNT(*) FROM lifecycle_installation WHERE singleton = 1 AND length(panel_id) = 36 AND schema_version = 1").Scan(&count).Error; err != nil {
		return fmt.Errorf("verify lifecycle_installation: %w", err)
	}
	if count != 1 {
		return errLifecycleSchema
	}
	return nil
}

func copyTable(src, dst *gorm.DB, mdl any, requireTable bool) (int, error) {
	if !src.Migrator().HasTable(mdl) {
		if requireTable {
			return 0, fmt.Errorf("source table missing for %T", mdl)
		}
		return 0, nil
	}

	stmt := &gorm.Statement{DB: src}
	if err := stmt.Parse(mdl); err != nil {
		return 0, err
	}
	table := stmt.Schema.Table
	cols := make([]string, 0, len(stmt.Schema.DBNames))
	fields := make([]*schema.Field, 0, len(stmt.Schema.DBNames))
	for _, col := range stmt.Schema.DBNames {
		if src.Migrator().HasColumn(mdl, col) {
			cols = append(cols, col)
			fields = append(fields, stmt.Schema.FieldsByDBName[col])
		}
	}
	if len(cols) == 0 {
		return 0, nil
	}

	var expected int64
	if err := src.Raw(`SELECT COUNT(*) FROM "` + table + `"`).Scan(&expected).Error; err != nil {
		return 0, fmt.Errorf("count %s: %w", table, err)
	}

	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = `"` + c + `"`
	}
	selectSQL := fmt.Sprintf(`SELECT %s FROM "%s"`, strings.Join(quoted, ", "), table)
	if len(stmt.Schema.PrimaryFieldDBNames) > 0 {
		orderCols := make([]string, len(stmt.Schema.PrimaryFieldDBNames))
		for i, pk := range stmt.Schema.PrimaryFieldDBNames {
			orderCols[i] = `"` + pk + `"`
		}
		selectSQL += " ORDER BY " + strings.Join(orderCols, ", ")
	}

	rows, err := src.Raw(selectSQL).Rows()
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	dstIsPG := IsPostgresDB(dst)
	maxBatch := min(200, max(1, 30000/len(cols)))
	batch := make([][]any, 0, maxBatch)
	total := 0

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := insertRawBatch(dst, table, quoted, batch); err != nil {
			return err
		}
		batch = batch[:0]
		return nil
	}

	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return total, err
		}
		for i := range vals {
			vals[i] = adaptMigrationValue(vals[i], fields[i], dstIsPG)
		}
		batch = append(batch, vals)
		total++
		if len(batch) >= maxBatch {
			if err := flush(); err != nil {
				return total, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return total, err
	}
	if err := rows.Close(); err != nil {
		return total, err
	}
	if err := flush(); err != nil {
		return total, err
	}
	if int64(total) != expected {
		return total, fmt.Errorf("row count mismatch on %s: copied %d, expected %d", table, total, expected)
	}
	return total, nil
}

func insertRawBatch(dst *gorm.DB, table string, quotedCols []string, batch [][]any) error {
	colCount := len(quotedCols)
	rowPlaceholder := "(" + strings.TrimSuffix(strings.Repeat("?,", colCount), ",") + ")"
	var sb strings.Builder
	sb.WriteString(`INSERT INTO "`)
	sb.WriteString(table)
	sb.WriteString(`" (`)
	sb.WriteString(strings.Join(quotedCols, ", "))
	sb.WriteString(`) VALUES `)
	args := make([]any, 0, len(batch)*colCount)
	for i, row := range batch {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(rowPlaceholder)
		args = append(args, row...)
	}
	return dst.Exec(sb.String(), args...).Error
}

var timeType = reflect.TypeOf(time.Time{})

func adaptMigrationValue(v any, field *schema.Field, dstIsPG bool) any {
	if v == nil {
		return nil
	}
	ft := field.FieldType
	for ft.Kind() == reflect.Pointer {
		ft = ft.Elem()
	}
	if ft.Kind() == reflect.Bool {
		return normalizeLifecycleBool(v, dstIsPG)
	}
	if ft.Kind() == reflect.Slice && ft.Elem().Kind() == reflect.Uint8 {
		if b, ok := v.([]byte); ok {
			return bytes.Clone(b)
		}
		return v
	}
	if ft == timeType {
		if b, ok := v.([]byte); ok {
			return string(b)
		}
		return v
	}
	if ft.Kind() == reflect.String {
		var s string
		switch x := v.(type) {
		case []byte:
			s = string(x)
		case string:
			s = x
		default:
			return v
		}
		if dstIsPG && field.Size > 0 {
			s = truncateRunes(s, field.Size)
		}
		return s
	}
	if b, ok := v.([]byte); ok {
		return bytes.Clone(b)
	}
	return v
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || len(s) <= maxRunes {
		return s
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}

func copyLifecycleTables(src, dst *gorm.DB) error {
	if !src.Migrator().HasTable("lifecycle_installation") {
		return errLifecycleSchema
	}
	dstIsPG := IsPostgresDB(dst)
	for _, spec := range lifecycleCopyTables {
		if !src.Migrator().HasTable(spec.name) {
			return fmt.Errorf("missing lifecycle table %s", spec.name)
		}
		cols := make([]string, 0, len(spec.columns))
		for _, col := range spec.columns {
			if src.Migrator().HasColumn(spec.name, col) {
				cols = append(cols, col)
			}
		}
		if len(cols) == 0 {
			return fmt.Errorf("no matching columns in lifecycle table %s", spec.name)
		}
		if err := copyLifecycleTable(src, dst, spec, cols, dstIsPG); err != nil {
			return fmt.Errorf("copy %s: %w", spec.name, err)
		}
	}
	return nil
}

func copyLifecycleTable(src, dst *gorm.DB, spec lifecycleCopyTable, cols []string, dstIsPG bool) error {
	quoted := make([]string, len(cols))
	placeholders := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = `"` + c + `"`
		placeholders[i] = "?"
	}
	selectSQL := fmt.Sprintf(`SELECT %s FROM "%s"`, strings.Join(quoted, ", "), spec.name)
	insertSQL := fmt.Sprintf(`INSERT INTO "%s" (%s) VALUES (%s)`, spec.name, strings.Join(quoted, ", "), strings.Join(placeholders, ", "))

	rows, err := src.Raw(selectSQL).Rows()
	if err != nil {
		return fmt.Errorf("read %s: %w", spec.name, err)
	}
	defer rows.Close()
	if err := copySQLRows(rows, cols, spec.boolCols, dstIsPG, dst, insertSQL); err != nil {
		return err
	}
	return rows.Close()
}

func copySQLRows(rows *sql.Rows, cols []string, boolCols map[string]bool, dstIsPG bool, dst *gorm.DB, insertSQL string) error {
	n := len(cols)
	for rows.Next() {
		vals := make([]any, n)
		ptrs := make([]any, n)
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		for i, col := range cols {
			if vals[i] == nil {
				continue
			}
			if boolCols[col] {
				vals[i] = normalizeLifecycleBool(vals[i], dstIsPG)
			} else if b, ok := vals[i].([]byte); ok {
				vals[i] = bytes.Clone(b)
			}
		}
		if err := dst.Exec(insertSQL, vals...).Error; err != nil {
			return err
		}
	}
	return rows.Err()
}

func normalizeLifecycleBool(v any, dstIsPG bool) any {
	var b bool
	switch x := v.(type) {
	case bool:
		b = x
	case int64:
		b = x != 0
	case int:
		b = x != 0
	case []byte:
		s := string(x)
		b = s == "1" || s == "true" || s == "t"
	case string:
		b = x == "1" || x == "true" || x == "t"
	}
	if dstIsPG {
		return b
	}
	if b {
		return int64(1)
	}
	return int64(0)
}

// truncateAllMigrationTargets clears panel and lifecycle tables in one TRUNCATE
// without CASCADE so external tables with foreign keys are never silently wiped.
func truncateAllMigrationTargets(dst *gorm.DB, models []any) error {
	tables := make([]string, 0, len(models)+len(allLifecycleTableNames))
	seen := make(map[string]struct{}, len(models)+len(allLifecycleTableNames))
	for _, m := range models {
		stmt := &gorm.Statement{DB: dst}
		if err := stmt.Parse(m); err != nil {
			return err
		}
		if _, ok := seen[stmt.Schema.Table]; !ok {
			seen[stmt.Schema.Table] = struct{}{}
			tables = append(tables, stmt.Schema.Table)
		}
	}
	for _, name := range allLifecycleTableNames {
		if _, ok := seen[name]; !ok {
			seen[name] = struct{}{}
			tables = append(tables, name)
		}
	}
	log.Println("Clearing destination tables...")
	quoted := make([]string, len(tables))
	for i, n := range tables {
		quoted[i] = `"` + n + `"`
	}
	return dst.Exec("TRUNCATE TABLE " + strings.Join(quoted, ", ") + " RESTART IDENTITY").Error
}

func readSQLiteSequences(src *gorm.DB) (map[string]int64, error) {
	out := make(map[string]int64)
	if !src.Migrator().HasTable("sqlite_sequence") {
		return out, nil
	}
	var rows []struct {
		Name string
		Seq  int64
	}
	if err := src.Raw("SELECT name, seq FROM sqlite_sequence").Scan(&rows).Error; err != nil {
		return nil, err
	}
	for _, r := range rows {
		out[r.Name] = r.Seq
	}
	return out, nil
}

func readPostgresSequences(src *gorm.DB, models []any) (map[string]int64, error) {
	out := make(map[string]int64)
	for _, m := range models {
		t, ok := tableWithIdColumn(src, m)
		if !ok {
			continue
		}
		var seqName sql.NullString
		if err := src.Raw(`SELECT pg_get_serial_sequence(?, 'id')`, t).Scan(&seqName).Error; err != nil {
			return nil, err
		}
		if !seqName.Valid || seqName.String == "" {
			continue
		}
		var lastVal int64
		var isCalled bool
		if err := src.Raw("SELECT last_value, is_called FROM "+seqName.String).Row().Scan(&lastVal, &isCalled); err != nil {
			return nil, err
		}
		if isCalled && lastVal > 0 {
			out[t] = lastVal
		}
	}
	return out, nil
}

func applySQLiteSequenceFloors(dst *gorm.DB, floors map[string]int64) error {
	if len(floors) == 0 || !dst.Migrator().HasTable("sqlite_sequence") {
		return nil
	}
	for table, floor := range floors {
		if floor <= 0 {
			continue
		}
		var cur sql.NullInt64
		if err := dst.Raw("SELECT seq FROM sqlite_sequence WHERE name = ?", table).Scan(&cur).Error; err != nil {
			return err
		}
		if cur.Valid && cur.Int64 >= floor {
			continue
		}
		if cur.Valid {
			if err := dst.Exec("UPDATE sqlite_sequence SET seq = ? WHERE name = ?", floor, table).Error; err != nil {
				return err
			}
		} else {
			if err := dst.Exec("INSERT INTO sqlite_sequence(name, seq) VALUES(?, ?)", table, floor).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

func advancePostgresSequencesWithFloors(dst *gorm.DB, models []any, floors map[string]int64) error {
	for _, m := range models {
		t, ok := tableWithIdColumn(dst, m)
		if !ok {
			continue
		}
		if err := advancePostgresSequenceToAtLeast(dst, t, floors[t]); err != nil {
			return err
		}
	}
	return nil
}
