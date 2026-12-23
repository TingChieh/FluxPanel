package database

import (
	_ "embed"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

//go:embed lifecycle.sql
var lifecycleSchema string

//go:embed lifecycle_postgres.sql
var lifecyclePostgresSchema string

// A replay cannot accept a DSN or reuse the panel connection. One private
// connection also serializes concurrent replays against the same shadow.
func NewLifecycleShadow() (*gorm.DB, error) {
	conn, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		return nil, err
	}
	pool, err := conn.DB()
	if err != nil {
		return nil, err
	}
	pool.SetMaxOpenConns(1)
	if _, err = prepareLifecycle(conn); err != nil {
		return nil, errors.Join(err, pool.Close())
	}
	return conn, nil
}

var (
	errLifecycleSchema = errors.New("unsupported lifecycle schema or missing installation")
	errLifecycleReader = errors.New("lifecycle state requires an offline compatible reader")
)

const lifecycleAuthorityBlockedQuery = `SELECT EXISTS(SELECT 1 FROM cutover_unit WHERE mode NOT IN ('legacy','shadow'))
 OR EXISTS(SELECT 1 FROM lifecycle_identity)
 OR EXISTS(SELECT 1 FROM lifecycle_event)
 OR EXISTS(SELECT 1 FROM lifecycle_contract)
 OR EXISTS(SELECT 1 FROM lifecycle_member)
 OR EXISTS(SELECT 1 FROM lifecycle_binding)
 OR EXISTS(SELECT 1 FROM lifecycle_account_contribution)
 OR EXISTS(SELECT 1 FROM scheduled_open)
 OR EXISTS(SELECT 1 FROM sample_fence)
 OR EXISTS(SELECT 1 FROM usage_pending)
 OR EXISTS(SELECT 1 FROM usage_hour)
 OR EXISTS(SELECT 1 FROM usage_cursor)`

// This binary has only legacy writers. Never start them on a converted store,
// including an interrupted conversion or a restore missing its marker.
func prepareLifecycle(conn *gorm.DB) (bool, error) {
	if IsPostgresDB(conn) {
		return prepareLifecyclePostgres(conn)
	}
	return prepareLifecycleSQLite(conn)
}

func prepareLifecyclePostgres(conn *gorm.DB) (bool, error) {
	var fresh bool
	err := conn.Transaction(func(tx *gorm.DB) error {
		var count int64
		if err := tx.Raw(`SELECT count(*) FROM information_schema.tables
 WHERE table_schema = current_schema() AND table_type IN ('BASE TABLE', 'VIEW')`).Scan(&count).Error; err != nil {
			return err
		}
		fresh = count == 0
		if err := tx.Raw(`SELECT count(*) FROM information_schema.tables
 WHERE table_schema = current_schema()
 AND (table_name LIKE 'lifecycle\_%' ESCAPE '\' OR table_name LIKE 'replica\_%' ESCAPE '\'
 OR table_name IN ('cutover_unit','desired_inbound','usage_cursor','usage_hour','usage_pending','scheduled_open','sample_fence','master_lease','master_peer'))`).Scan(&count).Error; err != nil {
			return err
		}
		existing := count != 0
		if existing {
			var version int
			if err := tx.Raw("SELECT schema_version FROM lifecycle_installation WHERE singleton = 1 AND length(panel_id) = 36").Scan(&version).Error; err != nil || version != 1 {
				return errLifecycleSchema
			}
		}
		if err := tx.Exec(lifecyclePostgresSchema).Error; err != nil {
			return err
		}
		if !existing {
			return tx.Exec("INSERT INTO lifecycle_installation VALUES(1, ?, 1)", uuid.NewString()).Error
		}
		var blocked bool
		if err := tx.Raw(lifecycleAuthorityBlockedQuery).Scan(&blocked).Error; err != nil {
			return err
		}
		if blocked {
			return errLifecycleReader
		}
		return nil
	})
	return fresh, err
}

func prepareLifecycleSQLite(conn *gorm.DB) (bool, error) {
	var fresh bool
	err := conn.Transaction(func(tx *gorm.DB) error {
		var count int64
		if err := tx.Raw("SELECT count(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").Scan(&count).Error; err != nil {
			return err
		}
		fresh = count == 0
		if err := tx.Raw("SELECT count(*) FROM sqlite_master WHERE name GLOB 'lifecycle_*' OR name GLOB 'replica_*' OR name IN ('cutover_unit','desired_inbound','usage_cursor','usage_hour','usage_pending','scheduled_open','sample_fence','master_lease','master_peer')").Scan(&count).Error; err != nil {
			return err
		}
		existing := count != 0
		if existing {
			var version int
			if err := tx.Raw("SELECT schema_version FROM lifecycle_installation WHERE singleton=1 AND length(panel_id)=36").Scan(&version).Error; err != nil || version != 1 {
				return errLifecycleSchema
			}
			// Refresh the earlier V1 view once. IF NOT EXISTS would preserve
			// its typeof checks, which accept JSON booleans as integers.
			var staleView bool
			if err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM sqlite_master
 WHERE type='view' AND name='lifecycle_invalid_stops' AND sql LIKE '%typeof(%')`).Scan(&staleView).Error; err != nil {
				return err
			}
			if staleView {
				if err := tx.Exec("DROP VIEW lifecycle_invalid_stops").Error; err != nil {
					return err
				}
			}
		}
		if err := tx.Exec(lifecycleSchema).Error; err != nil {
			return err
		}
		var hasContent bool
		if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM pragma_table_info('replica_inbound') WHERE name='content')").Scan(&hasContent).Error; err != nil {
			return err
		}
		if !hasContent {
			if err := tx.Exec("ALTER TABLE replica_inbound ADD COLUMN content BLOB").Error; err != nil {
				return err
			}
		}
		var hasLocalInbound bool
		if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM pragma_table_info('replica_inbound') WHERE name='local_inbound_id')").Scan(&hasLocalInbound).Error; err != nil {
			return err
		}
		if !hasLocalInbound {
			if err := tx.Exec("ALTER TABLE replica_inbound ADD COLUMN local_inbound_id INTEGER CHECK(local_inbound_id>0)").Error; err != nil {
				return err
			}
		}
		if !tx.Migrator().HasColumn("master_lease", "payload") {
			if err := tx.Exec("ALTER TABLE master_lease ADD COLUMN payload TEXT CHECK(payload IS NULL OR json_valid(payload))").Error; err != nil {
				return err
			}
		}
		var hasDenyReason bool
		if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM pragma_table_info('replica_member') WHERE name='deny_reason')").Scan(&hasDenyReason).Error; err != nil {
			return err
		}
		if !hasDenyReason {
			if err := tx.Exec("ALTER TABLE replica_member ADD COLUMN deny_reason TEXT NOT NULL DEFAULT ''").Error; err != nil {
				return err
			}
		}
		if !existing {
			return tx.Exec("INSERT INTO lifecycle_installation VALUES(1,?,1)", uuid.NewString()).Error
		}
		var blocked bool
		if err := tx.Raw(lifecycleAuthorityBlockedQuery).Scan(&blocked).Error; err != nil {
			return err
		}
		if blocked {
			return errLifecycleReader
		}
		return nil
	})
	return fresh, err
}

// Allocate only inside a control-plane transaction. A retained traffic row
// is never a binding, and a retired incarnation cannot be resurrected.
func AllocateLifecycleID(tx *gorm.DB, kind string, rowID int64) (string, error) {
	id := uuid.NewString()
	if err := tx.Exec("INSERT INTO lifecycle_identity(id,kind,row_id,retired) VALUES(?,?,?,false)", id, kind, rowID).Error; err != nil {
		return "", err
	}
	return id, nil
}

func RetireLifecycleID(tx *gorm.DB, id string) error {
	result := tx.Exec("UPDATE lifecycle_identity SET retired=true,row_id=NULL WHERE id=? AND retired=false", id)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return fmt.Errorf("unknown or retired lifecycle identity %q", id)
	}
	return nil
}
