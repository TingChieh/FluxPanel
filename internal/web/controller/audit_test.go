package controller

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/locale"
	"github.com/TingChieh/FluxPanel/internal/web/service"

	"github.com/gin-gonic/gin"
)

func newAuditControllerTestEngine(t *testing.T) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	dbDir := t.TempDir()
	t.Setenv("XUI_DB_FOLDER", dbDir)
	dbtest.InitDB(t, filepath.Join(dbDir, "x-ui.db"))

	engine := gin.New()
	engine.Use(func(c *gin.Context) {
		c.Set("I18n", func(_ locale.I18nType, key string, _ ...string) string { return key })
		c.Next()
	})
	NewAuditController(engine.Group("/panel/api/audit"))
	return engine
}

func seedAuditControllerAccount(t *testing.T, name string, childEmail, landingTag string) model.ClientAccount {
	t.Helper()
	db := database.GetDB()
	acc := model.ClientAccount{Name: name, Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatalf("create account %s: %v", name, err)
	}
	accID := acc.Id
	rec := model.ClientRecord{
		Email:      childEmail,
		UUID:       "uuid-" + childEmail,
		SubID:      "sub-" + childEmail,
		Enable:     true,
		AccountID:  &accID,
		LandingTag: landingTag,
	}
	if err := db.Create(&rec).Error; err != nil {
		t.Fatalf("create child %s: %v", childEmail, err)
	}
	return acc
}

func doAuditGET[T any](t *testing.T, engine *gin.Engine, path string) T {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200; body=%s", path, rec.Code, rec.Body.String())
	}
	var env struct {
		Success bool   `json:"success"`
		Msg     string `json:"msg"`
		Obj     T      `json:"obj"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal GET %s: %v; body=%s", path, err, rec.Body.String())
	}
	if !env.Success {
		t.Fatalf("GET %s success=false msg=%q", path, env.Msg)
	}
	return env.Obj
}

func TestAuditController_IdentityDisambiguationRoutes(t *testing.T) {
	engine := newAuditControllerTestEngine(t)
	db := database.GetDB()
	svc := &service.AccessAuditService{}

	cfg := svc.GetConfig()
	cfg.SensitiveDomains = []string{"acct-secret.example", "raw-secret.example"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}

	conflictAcc := seedAuditControllerAccount(t, "conflict-user", "conflict__exit-a", "to-exit-a")
	aliceAcc := seedAuditControllerAccount(t, "alice", "alice__exit-a", "to-exit-a")
	if err := db.Create(&model.ClientRecord{
		Email:  "conflict-user",
		UUID:   "uuid-conflict-unbound",
		SubID:  "sub-conflict-unbound",
		Enable: true,
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.ClientRecord{
		Email:  "bob",
		UUID:   "uuid-bob",
		SubID:  "sub-bob",
		Enable: true,
	}).Error; err != nil {
		t.Fatal(err)
	}

	logPath := filepath.Join(t.TempDir(), "access.log")
	logLines := "" +
		"2026/11/19 10:00:01.000000 from tcp:198.51.100.1:50001 accepted tcp:acct-secret.example:443 [in-1 >> to-exit-a] email: conflict__exit-a\n" +
		"2026/11/19 10:00:02.000000 from tcp:198.51.100.1:50002 accepted tcp:acct-only.example:443 [in-1 >> to-exit-a] email: conflict__exit-a\n" +
		"2026/11/19 10:01:01.000000 from tcp:198.51.100.2:50001 accepted tcp:raw-secret.example:443 [in-1 >> direct] email: conflict-user\n" +
		"2026/11/19 10:01:02.000000 from tcp:198.51.100.2:50002 accepted tcp:raw-only.example:443 [in-1 >> direct] email: conflict-user\n" +
		"2026/11/19 10:02:01.000000 from tcp:198.51.100.3:50001 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: alice__exit-a\n" +
		"2026/11/19 10:03:01.000000 from tcp:198.51.100.4:50001 accepted tcp:openai.com:443 [in-1 >> direct] email: bob\n"
	if err := os.WriteFile(logPath, []byte(logLines), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.IngestFromPath(logPath); err != nil {
		t.Fatalf("IngestFromPath: %v", err)
	}

	acctIdentity := fmt.Sprintf("account/%d", conflictAcc.Id)
	rawIdentity := "raw/conflict-user"

	// 1) Summary exposes distinct stable identities for both conflict-user rows.
	summary := doAuditGET[service.AuditSummaryResponse](t, engine, "/panel/api/audit/summary?date=2026-11-19&days=1")
	identities := make(map[string]service.AuditClientSummary)
	for _, c := range summary.Clients {
		identities[c.Identity] = c
	}
	if identities[acctIdentity].Email != "conflict-user" || identities[rawIdentity].Email != "conflict-user" {
		t.Fatalf("summary identities = %+v", summary.Clients)
	}

	// 2) All detail route forms resolve to the intended record.
	assertDetailTarget := func(reqPath, wantIdentity, wantDomain, forbiddenDomain string) {
		t.Helper()
		detail := doAuditGET[service.AuditClientDetailResponse](t, engine, reqPath)
		if detail.Identity != wantIdentity {
			t.Fatalf("GET %s identity = %q, want %q", reqPath, detail.Identity, wantIdentity)
		}
		var sawWant bool
		for _, g := range detail.Domains {
			if g.RootDomain == forbiddenDomain {
				t.Fatalf("GET %s leaked %q", reqPath, forbiddenDomain)
			}
			if g.RootDomain == wantDomain {
				sawWant = true
			}
		}
		if !sawWant {
			t.Fatalf("GET %s missing %q in %+v", reqPath, wantDomain, detail.Domains)
		}
	}

	for _, p := range []string{
		"/panel/api/audit/client?date=2026-11-19&identity=" + url.QueryEscape(acctIdentity),
		"/panel/api/audit/client/" + acctIdentity + "?date=2026-11-19",
		"/panel/api/audit/client/" + url.PathEscape(acctIdentity) + "?date=2026-11-19",
		"/panel/api/audit/client/conflict-user?date=2026-11-19",
	} {
		assertDetailTarget(p, acctIdentity, "acct-only.example", "raw-only.example")
	}

	for _, p := range []string{
		"/panel/api/audit/client?date=2026-11-19&identity=" + url.QueryEscape(rawIdentity),
		"/panel/api/audit/client?date=2026-11-19&email=" + url.QueryEscape(rawIdentity),
		"/panel/api/audit/client/" + rawIdentity + "?date=2026-11-19",
		"/panel/api/audit/client/" + url.PathEscape(rawIdentity) + "?date=2026-11-19",
		"/panel/api/audit/client/conflict-user?date=2026-11-19&identity=" + url.QueryEscape(rawIdentity),
	} {
		assertDetailTarget(p, rawIdentity, "raw-only.example", "acct-only.example")
	}

	assertDetailTarget("/panel/api/audit/client/alice?date=2026-11-19", fmt.Sprintf("account/%d", aliceAcc.Id), "github.com", "openai.com")
	assertDetailTarget("/panel/api/audit/client/bob?date=2026-11-19", "raw/bob", "openai.com", "github.com")

	// 3) Alerts endpoint filters by either identity or email query parameter.
	for _, p := range []string{
		"/panel/api/audit/alerts?date=2026-11-19&identity=" + url.QueryEscape(rawIdentity),
		"/panel/api/audit/alerts?date=2026-11-19&email=" + url.QueryEscape(rawIdentity),
	} {
		alerts := doAuditGET[[]model.AccessAuditAlert](t, engine, p)
		if len(alerts) != 1 || alerts[0].Identity != rawIdentity || alerts[0].Email != "conflict-user" || !strings.HasPrefix(alerts[0].Target, "raw-secret.example") {
			t.Fatalf("GET %s alerts = %+v", p, alerts)
		}
	}
	for _, p := range []string{
		"/panel/api/audit/alerts?date=2026-11-19&identity=" + url.QueryEscape(acctIdentity),
		"/panel/api/audit/alerts?date=2026-11-19&email=conflict-user",
	} {
		alerts := doAuditGET[[]model.AccessAuditAlert](t, engine, p)
		if len(alerts) != 1 || alerts[0].Identity != acctIdentity || alerts[0].Email != "conflict-user" || !strings.HasPrefix(alerts[0].Target, "acct-secret.example") {
			t.Fatalf("GET %s alerts = %+v", p, alerts)
		}
	}
}

func TestAuditConfigRejectsUnreadableStoredRules(t *testing.T) {
	engine := newAuditControllerTestEngine(t)
	db := database.GetDB()
	if err := db.Create(&model.Setting{Key: "accessAuditConfig", Value: "{"}).Error; err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/panel/api/audit/config", nil))
	var env struct {
		Success bool
		Msg     string
		Obj     *service.AuditConfig
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	if env.Success || env.Msg == "" || env.Obj != nil {
		t.Fatalf("unreadable config exposed editable defaults: %s", rec.Body)
	}
}
