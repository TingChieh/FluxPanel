package database

import (
	"os"
	"testing"
)

// TestMain clears ambient XUI_DB_TYPE/XUI_DB_DSN so SQLite tests never touch a
// developer's configured PostgreSQL database; PG tests opt in via XUI_TEST_PG_DSN.
func TestMain(m *testing.M) {
	_ = os.Unsetenv("XUI_DB_TYPE")
	_ = os.Unsetenv("XUI_DB_DSN")
	os.Exit(m.Run())
}
