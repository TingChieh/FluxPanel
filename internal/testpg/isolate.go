package testpg

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	dbTypeEnv    = "XUI_DB_TYPE"
	dbDSNEnv     = "XUI_DB_DSN"
	testPGDSNEnv = "XUI_TEST_PG_DSN"
)

// TestDSN returns the dedicated PostgreSQL test DSN (XUI_TEST_PG_DSN). Tests
// never read ambient XUI_DB_DSN directly so developer shells cannot be wiped.
func TestDSN() string {
	return strings.TrimSpace(os.Getenv(testPGDSNEnv))
}

// IsolateTest skips without XUI_TEST_PG_DSN and otherwise creates a dedicated
// schema for t, pointing XUI_DB_TYPE/XUI_DB_DSN at it for the duration of t.
func IsolateTest(t testing.TB) string {
	t.Helper()
	baseDSN := TestDSN()
	if baseDSN == "" {
		t.Skip("set XUI_TEST_PG_DSN to run PostgreSQL tests")
	}
	suffix := make([]byte, 8)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatalf("generate schema suffix: %v", err)
	}
	schema := fmt.Sprintf("xui_t_%s_%s", sanitize(t.Name()), hex.EncodeToString(suffix))
	if len(schema) > 60 {
		schema = fmt.Sprintf("xui_t_%s", hex.EncodeToString(suffix))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, baseDSN)
	if err != nil {
		t.Fatalf("open PostgreSQL test database: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		admin.Close()
		t.Fatalf("create PostgreSQL test schema %q: %v", schema, err)
	}
	isolatedDSN, err := withSearchPath(baseDSN, schema)
	if err != nil {
		admin.Close()
		t.Fatalf("build isolated DSN: %v", err)
	}
	t.Setenv(dbTypeEnv, "postgres")
	t.Setenv(dbDSNEnv, isolatedDSN)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = admin.Exec(cleanupCtx, "DROP SCHEMA IF EXISTS "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		admin.Close()
	})
	return isolatedDSN
}

func withSearchPath(dsn, schema string) (string, error) {
	u, err := url.Parse(dsn)
	if err == nil && (u.Scheme == "postgres" || u.Scheme == "postgresql") {
		query := u.Query()
		query.Set("search_path", schema)
		u.RawQuery = query.Encode()
		return u.String(), nil
	}
	if strings.ContainsAny(schema, " '[]=\\") {
		return "", fmt.Errorf("unsafe PostgreSQL test schema name")
	}
	return strings.TrimSpace(dsn) + " search_path=" + schema, nil
}

func sanitize(value string) string {
	var result strings.Builder
	for _, r := range strings.ToLower(value) {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' {
			result.WriteRune(r)
		} else {
			result.WriteByte('_')
		}
	}
	if result.Len() == 0 {
		return "pkg"
	}
	return result.String()
}
