package controller

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/service"

	"github.com/gin-contrib/sessions"
	"github.com/gin-contrib/sessions/cookie"
	"github.com/gin-gonic/gin"
)

func newTrafficControllerTestEngine(t *testing.T) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	dbDir := t.TempDir()
	t.Setenv("XUI_DB_FOLDER", dbDir)
	dbtest.InitDB(t, filepath.Join(dbDir, "x-ui.db"))
	service.ResetTrafficLedgerForTest()
	service.ResetLiveSpeedsForTest()
	t.Cleanup(func() {
		service.ResetTrafficLedgerForTest()
		service.ResetLiveSpeedsForTest()
	})

	engine := gin.New()
	store := cookie.NewStore([]byte("traffic-test-secret"))
	engine.Use(sessions.Sessions("3x-ui", store))
	NewTrafficController(engine.Group("/panel/api/traffic"))
	return engine
}

// panelNow pins the panel's zone and returns the time in it: a day anchor is a date in that
// zone, so one taken from UTC names yesterday for the first hours of the day east of it.
func panelNow(t *testing.T) time.Time {
	t.Helper()
	const zone = "Asia/Shanghai"
	loc, err := time.LoadLocation(zone)
	if err != nil {
		t.Fatal(err)
	}
	if err := database.GetDB().Create(&model.Setting{Key: "timeLocation", Value: zone}).Error; err != nil {
		t.Fatal(err)
	}
	return time.Now().In(loc)
}

func TestTrafficController_EndpointsReturnExpectedPayloads(t *testing.T) {
	engine := newTrafficControllerTestEngine(t)
	db := database.GetDB()

	now := panelNow(t)
	today := now.Format("2006-01-02")
	if err := db.Create(&model.ClientRecord{Email: "alice", UUID: "u1", SubID: "s1", Enable: true}).Error; err != nil {
		t.Fatalf("create client: %v", err)
	}
	if err := db.Create(&model.TrafficHourly{
		HourBucket: now.Truncate(time.Hour).Unix(),
		NodeId:     0,
		Email:      "alice",
		Up:         1200,
		Down:       3400,
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	paths := []string{
		"/panel/api/traffic/overview?period=day&anchor=" + today,
		"/panel/api/traffic/clients?period=day&anchor=" + today + "&page=1&pageSize=200&sort=traffic&activeOnly=true",
		"/panel/api/traffic/client/alice?period=day&anchor=" + today,
		"/panel/api/traffic/node/0?period=day&anchor=" + today,
	}
	for _, p := range paths {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, p, nil)
		engine.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200; body=%s", p, rec.Code, rec.Body.String())
		}
		var env struct {
			Success bool            `json:"success"`
			Obj     json.RawMessage `json:"obj"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("unmarshal %s: %v", p, err)
		}
		if !env.Success || len(env.Obj) == 0 {
			t.Fatalf("GET %s envelope invalid: %s", p, rec.Body.String())
		}
	}
}

func TestTrafficController_InvalidParamsHandledCleanly(t *testing.T) {
	engine := newTrafficControllerTestEngine(t)

	badPaths := []string{
		"/panel/api/traffic/overview?period=yearly",
		"/panel/api/traffic/overview?period=day&anchor=not-a-date",
		"/panel/api/traffic/clients?sort=invalid",
		"/panel/api/traffic/node/abc",
		"/panel/api/traffic/node/-1",
		"/panel/api/traffic/node/99999",
	}
	for _, p := range badPaths {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, p, nil)
		engine.ServeHTTP(rec, req)
		var env struct {
			Success bool `json:"success"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("unmarshal %s: %v", p, err)
		}
		if env.Success {
			t.Fatalf("GET %s expected success=false, got body=%s", p, rec.Body.String())
		}
	}
}

func TestTrafficController_RequiresAuth(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dbDir := t.TempDir()
	t.Setenv("XUI_DB_FOLDER", dbDir)
	dbtest.InitDB(t, filepath.Join(dbDir, "x-ui.db"))

	engine := gin.New()
	store := cookie.NewStore([]byte("traffic-auth-secret"))
	engine.Use(sessions.Sessions("3x-ui", store))
	a := &APIController{}
	api := engine.Group("/panel/api")
	api.Use(a.checkAPIAuth)
	api.Use(a.enforceTokenScope)
	NewTrafficController(api.Group("/traffic"))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/panel/api/traffic/overview", nil)
	req.Header.Set("X-Requested-With", "XMLHttpRequest")
	engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated XHR status = %d, want 401", rec.Code)
	}
}

func TestTrafficController_ClientsIncludesPerNodeBreakdown(t *testing.T) {
	engine := newTrafficControllerTestEngine(t)
	db := database.GetDB()

	now := panelNow(t)
	today := now.Format("2006-01-02")
	if err := db.Create(&model.Node{
		Id: 1, Name: "HK-01", Address: "198.51.100.1", Port: 2053, ApiToken: "t", Guid: "g1", Enable: true, Status: "online",
	}).Error; err != nil {
		t.Fatalf("create node: %v", err)
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice", UUID: "u1", SubID: "s1", Enable: true},
		{Email: "idle", UUID: "u2", SubID: "s2", Enable: true},
	}).Error; err != nil {
		t.Fatalf("create clients: %v", err)
	}
	h := now.Truncate(time.Hour).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, NodeId: 1, Email: "alice", Up: 300, Down: 700},
		{HourBucket: h, NodeId: 0, Email: "alice", Up: 100, Down: 400},
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/panel/api/traffic/clients?period=day&anchor="+today+"&activeOnly=false", nil)
	engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var env struct {
		Success bool `json:"success"`
		Obj     struct {
			Items []struct {
				Email string          `json:"email"`
				Total int64           `json:"total"`
				Nodes json.RawMessage `json:"nodes"`
			} `json:"items"`
		} `json:"obj"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if !env.Success || len(env.Obj.Items) != 2 {
		t.Fatalf("unexpected envelope: %s", rec.Body.String())
	}

	var aliceNodes []service.TrafficNodeBreakdownItem
	if err := json.Unmarshal(env.Obj.Items[0].Nodes, &aliceNodes); err != nil {
		t.Fatalf("unmarshal alice nodes: %v", err)
	}
	if len(aliceNodes) != 2 || aliceNodes[0].NodeName != "HK-01" || aliceNodes[0].Total != 1000 || aliceNodes[1].NodeName != "Local" || aliceNodes[1].Total != 500 {
		t.Fatalf("unexpected alice nodes: %+v", aliceNodes)
	}
	if string(env.Obj.Items[1].Nodes) != "[]" {
		t.Fatalf("idle client nodes JSON = %s, want []", string(env.Obj.Items[1].Nodes))
	}
}

func TestTrafficController_LandingsAndAccountDetailEndpoints(t *testing.T) {
	engine := newTrafficControllerTestEngine(t)
	db := database.GetDB()

	now := panelNow(t)
	today := now.Format("2006-01-02")
	h := now.Truncate(time.Hour).Unix()

	acc := model.ClientAccount{Name: "alice", Enable: true, TotalGB: 5000}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatalf("create account: %v", err)
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice", UUID: "u0", SubID: "s0", Enable: true, AccountID: &acc.Id, LandingTag: "legacy"},
		{Email: "alice__exit-a", UUID: "u1", SubID: "s1", Enable: true, AccountID: &acc.Id, LandingTag: "to-exit-a"},
	}).Error; err != nil {
		t.Fatalf("create clients: %v", err)
	}
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, NodeId: 0, Email: "alice", Up: 100, Down: 200},
		{HourBucket: h, NodeId: 0, Email: "alice__exit-a", Up: 300, Down: 400},
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	// Valid landings request.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/panel/api/traffic/landings?period=day&anchor="+today+"&sort=traffic&page=1&pageSize=25", nil)
	engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /landings status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var landingsEnv struct {
		Success bool                            `json:"success"`
		Obj     service.TrafficLandingsResponse `json:"obj"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &landingsEnv); err != nil {
		t.Fatalf("unmarshal /landings: %v", err)
	}
	if !landingsEnv.Success || landingsEnv.Obj.PeriodTotal != 1000 || !landingsEnv.Obj.HasUnattributedHistory || len(landingsEnv.Obj.Items) != 1 {
		t.Fatalf("unexpected /landings payload: %+v", landingsEnv.Obj)
	}

	// Valid account detail request.
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/panel/api/traffic/account/1?period=day&anchor="+today, nil)
	engine.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET /account/1 status = %d, want 200; body=%s", rec2.Code, rec2.Body.String())
	}
	var detailEnv struct {
		Success bool                                 `json:"success"`
		Obj     service.TrafficAccountDetailResponse `json:"obj"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &detailEnv); err != nil {
		t.Fatalf("unmarshal /account/1: %v", err)
	}
	if !detailEnv.Success || detailEnv.Obj.Name != "alice" || detailEnv.Obj.Summary.Total != 1000 || detailEnv.Obj.LegacyTotal != 300 {
		t.Fatalf("unexpected /account/1 payload: %+v", detailEnv.Obj)
	}

	// Huge page parameters (including negative-wrap (page-1)*pageSize) must return 200 with empty items.
	for _, p := range []string{"368934881474191034", "9223372036854775807"} {
		hugeRec := httptest.NewRecorder()
		engine.ServeHTTP(hugeRec, httptest.NewRequest(http.MethodGet, "/panel/api/traffic/landings?period=day&anchor="+today+"&page="+p+"&pageSize=25", nil))
		if hugeRec.Code != http.StatusOK {
			t.Fatalf("GET /landings page=%s status = %d, want 200; body=%s", p, hugeRec.Code, hugeRec.Body.String())
		}
	}

	// Invalid params -> 400; missing account -> 404.
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/panel/api/traffic/landings?period=yearly", http.StatusBadRequest},
		{"/panel/api/traffic/landings?sort=bogus", http.StatusBadRequest},
		{"/panel/api/traffic/account/abc", http.StatusBadRequest},
		{"/panel/api/traffic/account/0", http.StatusBadRequest},
		{"/panel/api/traffic/account/99999", http.StatusNotFound},
	} {
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if w.Code != tc.want {
			t.Fatalf("GET %s status = %d, want %d; body=%s", tc.path, w.Code, tc.want, w.Body.String())
		}
	}
}
