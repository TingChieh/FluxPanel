package service

import (
	"context"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
)

// An idle panel must not queue for SQLite's single writer on every lease tick.
func TestIdleEnforcementTakesNoWriteLock(t *testing.T) {
	p := newAdoptedPanel(t, true)
	pool, err := database.GetDB().DB()
	if err != nil {
		t.Fatal(err)
	}
	writer, err := pool.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err = writer.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = writer.ExecContext(context.Background(), "ROLLBACK") }()
	p.exec("PRAGMA busy_timeout=50")
	p.enforce(coreNow)
}
