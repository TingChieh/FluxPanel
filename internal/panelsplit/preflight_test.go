package panelsplit

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/crypto/nodetoken"
	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

func editBackup(t *testing.T, path, query string, args ...any) {
	t.Helper()
	db, err := sql.Open("sqlite3", path)
	must(t, err)
	defer db.Close()
	_, err = db.ExecContext(t.Context(), query, args...)
	must(t, err)
}

func requireRefusal(t *testing.T, o Options, want string) {
	t.Helper()
	o.Out = filepath.Join(t.TempDir(), "pair")
	if _, err := Run(o); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("expected %q, got %v", want, err)
	}
	if _, err := os.Stat(o.Out); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("partial pair published")
	}
}

func openCopy(t *testing.T, path string, codec *nodetoken.Codec) *sql.DB {
	t.Helper()
	nodetoken.Init(codec)
	must(t, database.InitDB(path))
	db, err := database.GetDB().DB()
	must(t, err)
	return db
}

func TestSplitAuditCursor(t *testing.T) {
	o, src, dst := fixture(t)
	editBackup(t, o.Seed, `INSERT INTO settings(key,value) VALUES('accessAuditCursor','{"offset":42}')`)
	openCopy(t, o.Source, src)
	log := filepath.Join(t.TempDir(), "access.log")
	line := time.Now().Format("2006/01/02") + " 10:00:01.000000 from tcp:198.51.100.10:50001 accepted tcp:example.org:443 [edge-in >> direct] email: alice\n"
	ingest := func(path, content string, want int) {
		t.Helper()
		must(t, os.WriteFile(path, []byte(content), 0o600))
		result, err := (&service.AccessAuditService{}).IngestFromPath(path)
		must(t, err)
		if result.LinesProcessed != want {
			t.Fatalf("processed %d lines, want %d", result.LinesProcessed, want)
		}
	}
	ingest(log, line, 1)
	must(t, database.CloseDB())
	o.Out = filepath.Join(t.TempDir(), "stage")
	_, err := Run(o)
	must(t, err)
	db := openCopy(t, filepath.Join(o.Out, "node.db"), dst)
	ingest(log, line, 0)
	check(t, db, "sum(hit_count)=1 FROM access_audit_dailies")
	ingest(log, line+line, 1)
	rotated := strings.Replace(line, "10:00:01", "10:00:02", 1)
	ingest(log, rotated+line, 2)
	ingest(filepath.Join(t.TempDir(), "other.log"), rotated, 1)
	check(t, db, "sum(hit_count)=5 FROM access_audit_dailies")
	must(t, database.CloseDB())
	db = openCopy(t, filepath.Join(o.Out, "controller.db"), src)
	check(t, db, "count(*)=0 FROM settings WHERE key='accessAuditCursor'")
	must(t, database.CloseDB())
}

func TestSplitPolicy(t *testing.T) {
	o, src, dst := fixture(t)
	for _, path := range []string{o.Source, o.Seed} {
		editBackup(t, path, "DELETE FROM settings WHERE key IN ('accessAuditConfig','ipLimitAllowlist')")
	}
	editBackup(t, o.Source, `INSERT INTO settings(key,value) VALUES('accessAuditConfig','{"enabled":false,"retentionDays":21}'),('ipLimitAllowlist','192.0.2.7')`)
	editBackup(t, o.Source, "UPDATE clients SET limit_ip=1")
	editBackup(t, o.Seed, `INSERT INTO settings(key,value) VALUES('accessAuditConfig','{"enabled":true}'),('ipLimitAllowlist','198.51.100.2')`)
	o.Out = filepath.Join(t.TempDir(), "stage")
	_, err := Run(o)
	must(t, err)
	for file, c := range map[string]*nodetoken.Codec{"node.db": dst, "controller.db": src} {
		db := openCopy(t, filepath.Join(o.Out, file), c)
		cfg, err := (&service.AccessAuditService{}).LoadConfig()
		must(t, err)
		list, err := (&service.SettingService{}).GetIpLimitAllowlist()
		must(t, err)
		if cfg.Enabled || cfg.RetentionDays != 21 || list != "192.0.2.7" {
			t.Fatalf("%s lost audit or IP policy", file)
		}
		check(t, db, "limit_ip=1 FROM clients WHERE id=1")
		must(t, database.CloseDB())
	}
}

func TestSplitRefusesDuplicateAccountSchedules(t *testing.T) {
	for _, schedule := range []string{"reset=30", "reset_day=1", "reset_weekday=2", "traffic_reset='monthly'"} {
		t.Run(schedule, func(t *testing.T) {
			o, _, _ := fixture(t)
			editBackup(t, o.Source, "UPDATE client_accounts SET "+schedule+", expiry_time=?", time.Now().Add(-time.Hour).UnixMilli())
			requireRefusal(t, o, "scheduled account")
		})
	}
}

func TestSplitEffectivePorts(t *testing.T) {
	for _, tc := range []struct {
		name, query  string
		api, metrics int
	}{
		{"default controller API", "INSERT INTO settings(key,value) VALUES('webPort','62789')", 0, 0},
		{"default controller metrics", "INSERT INTO settings(key,value) VALUES('subPort','11111')", 0, 0},
		{"implicit web", "DELETE FROM settings WHERE key='webPort'", 2053, 11112},
		{"implicit sub", "DELETE FROM settings WHERE key IN ('subPort','subEnable')", 62790, 2096},
		{"node API", `UPDATE settings SET value=json_set(value,'$.inbounds',json('[{"tag":"api","listen":"127.0.0.1","port":22054,"protocol":"tunnel","settings":{"rewriteAddress":"127.0.0.1"}}]')) WHERE key='xrayTemplateConfig'`, 0, 0},
		{"node metrics", `UPDATE settings SET value=json_set(value,'$.metrics.listen','127.0.0.1:22054') WHERE key='xrayTemplateConfig'`, 0, 0},
		{"node managed", `UPDATE settings SET value=json_set(value,'$.metrics.listen','127.0.0.1:12345') WHERE key='xrayTemplateConfig'`, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _, _ := fixture(t)
			editBackup(t, o.Source, "DELETE FROM settings WHERE key IN ('webPort','subPort','subEnable')")
			editBackup(t, o.Source, tc.query)
			o.APIPort, o.MetricsPort = tc.api, tc.metrics
			requireRefusal(t, o, "port conflicts")
		})
	}
}

func TestSplitInvalidTemplates(t *testing.T) {
	for _, body := range []string{`{"inbounds":"invalid"}`, `{"outbounds":"invalid"}`, `{"routing":{"rules":"invalid"}}`, `{"metrics":{"listen":"not-a-socket"}}`, "null", ""} {
		t.Run(body, func(t *testing.T) {
			o, _, _ := fixture(t)
			editBackup(t, o.Source, "UPDATE settings SET value=? WHERE key='xrayTemplateConfig'", body)
			requireRefusal(t, o, "template")
		})
	}
}

func TestSplitImplicitTemplate(t *testing.T) {
	o, _, dst := fixture(t)
	editBackup(t, o.Source, "DELETE FROM settings WHERE key='xrayTemplateConfig'")
	editBackup(t, o.Seed, "DELETE FROM settings WHERE key='xrayTemplateConfig'")
	editBackup(t, o.Seed, "INSERT INTO settings(key,value) VALUES('xrayTemplateConfig','{}')")
	o.Out = filepath.Join(t.TempDir(), "stage")
	_, err := Run(o)
	must(t, err)
	openCopy(t, filepath.Join(o.Out, "node.db"), dst)
	cfg, err := (&service.XrayService{}).GetXrayConfig()
	must(t, err)
	if len(cfg.InboundConfigs) != 2 || cfg.InboundConfigs[0].Tag != "api" {
		t.Fatal("missing default API or migrated inbound")
	}
	must(t, database.CloseDB())
}

func TestSplitAllowsSeparateSockets(t *testing.T) {
	o, _, _ := fixture(t)
	editBackup(t, o.Source, "DELETE FROM settings WHERE key IN ('webListen','webPort','subEnable')")
	editBackup(t, o.Source, `INSERT INTO settings(key,value) VALUES('webListen','192.0.2.1'),('webPort','62789'),('subEnable','false')`)
	editBackup(t, o.Source, `UPDATE inbounds SET protocol='hysteria',port=22054 WHERE node_id IS NULL`)
	editBackup(t, o.Source, `UPDATE settings SET value=json_set(value,'$.metrics.listen','127.0.0.1:2096') WHERE key='xrayTemplateConfig'`)
	// An unrelated account hosted entirely elsewhere never runs on the new node.
	editBackup(t, o.Source, `INSERT INTO client_accounts(name,reset) VALUES('other',30)`)
	if _, err := Run(o); err != nil {
		t.Fatal(err)
	}
}

func TestSplitRejectsBrokenPolicy(t *testing.T) {
	for _, tc := range []struct{ key, value, want string }{
		{"accessAuditConfig", "null", "audit configuration"},
		{"accessAuditCursor", `{"path":"access.log","offset":-1}`, "audit cursor"},
		{"ipLimitAllowlist", "invalid", "IP limit allowlist"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			o, _, _ := fixture(t)
			editBackup(t, o.Source, "DELETE FROM settings WHERE key=?", tc.key)
			editBackup(t, o.Source, "INSERT INTO settings(key,value) VALUES(?,?)", tc.key, tc.value)
			requireRefusal(t, o, tc.want)
		})
	}
}
