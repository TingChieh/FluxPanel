package controller

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

func TestAccountControllerEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))

	r := gin.New()
	NewAccountController(r.Group("/panel/api/accounts"))

	doJSON := func(method, path string, body any) (int, map[string]any) {
		t.Helper()
		var buf bytes.Buffer
		if body != nil {
			if err := json.NewEncoder(&buf).Encode(body); err != nil {
				t.Fatalf("encode body: %v", err)
			}
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		var resp map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s %s: decode response %q: %v", method, path, w.Body.String(), err)
		}
		return w.Code, resp
	}

	// Create inbound & client for bind/split/reset endpoints.
	const srvKey = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZTE="
	const cliKey = "YWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXowMTIzNDU="
	ib := &model.Inbound{
		UserId:   1,
		Enable:   true,
		Remark:   "in-20002",
		Listen:   "0.0.0.0",
		Port:     20002,
		Protocol: model.Shadowsocks,
		Tag:      "inbound-20002",
		Settings: fmt.Sprintf(`{"method":"2022-blake3-aes-256-gcm","password":%q,"network":"tcp,udp","clients":[]}`, srvKey),
	}
	if err := database.GetDB().Create(ib).Error; err != nil {
		t.Fatalf("create inbound: %v", err)
	}
	if _, err := (&service.ClientService{}).Create(&service.InboundService{}, &service.ClientCreatePayload{
		InboundIds: []int{ib.Id},
		Client:     model.Client{Email: "erin", Password: cliKey, Enable: true},
	}); err != nil {
		t.Fatalf("create erin: %v", err)
	}

	code, resp := doJSON(http.MethodPost, "/panel/api/accounts/add", map[string]any{
		"name":    "erin",
		"totalGB": 1024,
	})
	if code != http.StatusOK || resp["success"] != true {
		t.Fatalf("add failed: %d %+v", code, resp)
	}
	accID := int(resp["obj"].(map[string]any)["id"].(float64))

	code, resp = doJSON(http.MethodPost, "/panel/api/accounts/splitFromInbound", map[string]any{
		"inboundId":          ib.Id,
		"sourceEmail":        "erin",
		"targetEmail":        "erin__exit-a",
		"accountId":          accID,
		"landingTag":         "to-exit-a",
		"bindSourceAsLegacy": true,
	})
	if code != http.StatusOK || resp["success"] != true {
		t.Fatalf("splitFromInbound failed: %d %+v", code, resp)
	}

	code, resp = doJSON(http.MethodGet, fmt.Sprintf("/panel/api/accounts/get/%d", accID), nil)
	if code != http.StatusOK || resp["success"] != true {
		t.Fatalf("get failed: %d %+v", code, resp)
	}
	obj := resp["obj"].(map[string]any)
	if int(obj["childCount"].(float64)) != 2 {
		t.Fatalf("expected childCount=2 (legacy + landing), got %+v", obj)
	}

	code, resp = doJSON(http.MethodPost, fmt.Sprintf("/panel/api/accounts/%d/resetTraffic", accID), nil)
	if code != http.StatusOK || resp["success"] != true {
		t.Fatalf("resetTraffic failed: %d %+v", code, resp)
	}

	code, resp = doJSON(http.MethodPost, fmt.Sprintf("/panel/api/accounts/del/%d", accID), map[string]any{
		"deleteChildren": false,
	})
	if code != http.StatusOK || resp["success"] != true {
		t.Fatalf("del failed: %d %+v", code, resp)
	}

	code, resp = doJSON(http.MethodGet, "/panel/api/accounts/list", nil)
	if code != http.StatusOK || resp["success"] != true || len(resp["obj"].([]any)) != 0 {
		t.Fatalf("list after del failed: %d %+v", code, resp)
	}
}
