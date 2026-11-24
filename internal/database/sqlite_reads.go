package database

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"

	"github.com/mattn/go-sqlite3"
	"gorm.io/gorm"
)

const sqliteDriverName = "sqlite3_fluxpanel"

func init() {
	sql.Register(sqliteDriverName, &sqlite3.SQLiteDriver{ConnectHook: RegisterSQLiteFunctions})
}

// FoldIdentity is the Unicode-aware lower(trim()) audit identities compare by.
func FoldIdentity(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// RegisterSQLiteFunctions installs the panel's SQL functions on conn; SQLite's own
// lower() and trim() only fold ASCII, so unicode_fold() exposes FoldIdentity.
func RegisterSQLiteFunctions(conn *sqlite3.SQLiteConn) error {
	return conn.RegisterFunc("unicode_fold", FoldIdentity, true)
}

// ReadSnapshot runs fn on one connection inside a deferred SQLite transaction so every
// query sees the same committed state; gdb.Transaction would BEGIN IMMEDIATE and block writers.
func ReadSnapshot(gdb *gorm.DB, fn func(tx *gorm.DB) error) (err error) {
	sqlDB, err := gdb.DB()
	if err != nil {
		return err
	}
	ctx := gdb.Statement.Context
	if ctx == nil {
		ctx = context.Background()
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN DEFERRED"); err != nil {
		return err
	}
	defer func() {
		if _, rbErr := conn.ExecContext(context.Background(), "ROLLBACK"); rbErr != nil {
			// A connection still inside the transaction must never return to the pool.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			err = errors.Join(err, rbErr)
		}
	}()
	tx := gdb.Session(&gorm.Session{Context: ctx, NewDB: true})
	tx.ConnPool = conn
	tx.Statement.ConnPool = conn
	return fn(tx)
}
