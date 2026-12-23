package panelsplit

import (
	"os"
	"testing"
)

// TestMain clears ambient XUI_DB_TYPE/XUI_DB_DSN so SQLite tests never touch a
// developer's configured PostgreSQL database.
func TestMain(m *testing.M) {
	_ = os.Unsetenv("XUI_DB_TYPE")
	_ = os.Unsetenv("XUI_DB_DSN")
	os.Exit(m.Run())
}
