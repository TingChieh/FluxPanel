package controller

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

// seedPartlyApplyingClient puts one client on two inbounds and corrupts the second
// one's settings, so a later op succeeds on one inbound and fails on the other.
func seedPartlyApplyingClient(t *testing.T, email string, basePort int) (healthyID, brokenID int) {
	t.Helper()
	dbDir := t.TempDir()
	t.Setenv("XUI_DB_FOLDER", dbDir)
	dbtest.InitDB(t, filepath.Join(dbDir, "x-ui.db"))

	db := database.GetDB()
	ids := make([]int, 0, 2)
	for i := range 2 {
		ib := &model.Inbound{
			UserId: 1, Enable: true, Port: basePort + i,
			Tag:      "in-" + string(rune('a'+i)) + "-partial",
			Protocol: model.VLESS, Settings: `{"clients": []}`,
			StreamSettings: `{"network":"tcp","security":"none"}`,
		}
		if err := db.Create(ib).Error; err != nil {
			t.Fatalf("create inbound %d: %v", i, err)
		}
		ids = append(ids, ib.Id)
	}

	if _, err := (&service.ClientService{}).Create(&service.InboundService{}, &service.ClientCreatePayload{
		Client:     model.Client{Email: email, ID: "11111111-2222-3333-4444-555555555555", SubID: "sub-" + email, Enable: true},
		InboundIds: ids,
	}); err != nil {
		t.Fatalf("seed Create across both inbounds: %v", err)
	}

	if err := db.Model(&model.Inbound{}).Where("id = ?", ids[1]).
		Update("settings", `{"clients":`).Error; err != nil {
		t.Fatalf("corrupt inbound %d settings: %v", ids[1], err)
	}
	return ids[0], ids[1]
}

func postCtx(t *testing.T, email string, body any) (*gin.Context, *httptest.ResponseRecorder) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Params = gin.Params{{Key: "email", Value: email}}
	payload := []byte("{}")
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			t.Fatalf("marshal body: %v", err)
		}
	}
	c.Request = httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(payload))
	c.Request.Header.Set("Content-Type", "application/json")
	return c, w
}

// assertPartialApply pins that the op really failed on one inbound, so a green
// test cannot be a plain full success that never exercised the error path.
func assertPartialApply(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	var msg entity.Msg
	if err := json.Unmarshal(w.Body.Bytes(), &msg); err != nil {
		t.Fatalf("decode response %q: %v", w.Body.String(), err)
	}
	if msg.Success {
		t.Fatalf("response reports success=true, want the partial apply to report failure: %q", w.Body.String())
	}
}

// TestUpdateHandlerFlagsRestartOnPartialApply pins that an edit committed on some
// inbounds and failed on others still flags Xray, as create/attach already did.
func TestUpdateHandlerFlagsRestartOnPartialApply(t *testing.T) {
	const email = "partial-update@example.com"
	seedPartlyApplyingClient(t, email, 43310)

	a := &ClientController{}
	a.xrayService.IsNeedRestartAndSetFalse()
	c, w := postCtx(t, email, map[string]any{
		"email": email, "id": "11111111-2222-3333-4444-555555555555",
		"subId": "sub-" + email, "enable": true, "comment": "edited",
	})
	a.update(c)

	assertPartialApply(t, w)
	if !a.xrayService.IsNeedRestartAndSetFalse() {
		t.Fatal("a partly-applied client edit left Xray unflagged for restart")
	}
}

// TestDeleteHandlerFlagsRestartOnPartialApply is the delete-side twin: the
// removals that landed still need the restart the error path used to discard.
func TestDeleteHandlerFlagsRestartOnPartialApply(t *testing.T) {
	const email = "partial-delete@example.com"
	seedPartlyApplyingClient(t, email, 43320)

	a := &ClientController{}
	a.xrayService.IsNeedRestartAndSetFalse()
	c, w := postCtx(t, email, nil)
	a.delete(c)

	assertPartialApply(t, w)
	if !a.xrayService.IsNeedRestartAndSetFalse() {
		t.Fatal("a partly-applied client delete left Xray unflagged for restart")
	}
}

// TestImportHandlerFlagsRestartWhenTrafficRestoreFails: the traffic restore runs
// after the clients are committed, so its failure must not discard their restart.
func TestImportHandlerFlagsRestartWhenTrafficRestoreFails(t *testing.T) {
	dbDir := t.TempDir()
	t.Setenv("XUI_DB_FOLDER", dbDir)
	dbtest.InitDB(t, filepath.Join(dbDir, "x-ui.db"))
	db := database.GetDB()
	ib := &model.Inbound{
		UserId: 1, Enable: true, Port: 43340, Tag: "in-import-partial",
		Protocol: model.VLESS, Settings: `{"clients": []}`,
		StreamSettings: `{"network":"tcp","security":"none"}`,
	}
	if err := db.Create(ib).Error; err != nil {
		t.Fatalf("create inbound: %v", err)
	}
	trigger := `CREATE TRIGGER fail_traffic_restore BEFORE UPDATE OF up ON client_traffics
		BEGIN SELECT RAISE(ABORT, 'injected traffic restore failure'); END`
	if err := db.Exec(trigger).Error; err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}

	const email = "import-partial@example.com"
	data, err := json.Marshal([]service.ClientCreatePayload{{
		Client:     model.Client{Email: email, SubID: "sub-import-partial", Enable: true},
		InboundIds: []int{ib.Id},
		Traffic:    &service.ClientPortableTraffic{Up: 5, Down: 6},
	}})
	if err != nil {
		t.Fatalf("marshal import data: %v", err)
	}
	a := &ClientController{}
	a.xrayService.IsNeedRestartAndSetFalse()
	c, w := postCtx(t, "", importClientsRequest{Data: string(data)})
	a.importClients(c)

	assertPartialApply(t, w)
	var created int64
	if err := db.Model(&model.ClientRecord{}).Where("email = ?", email).Count(&created).Error; err != nil {
		t.Fatalf("count imported client: %v", err)
	}
	if created != 1 {
		t.Fatalf("imported client count=%d, want 1 committed before the restore failed", created)
	}
	if !a.xrayService.IsNeedRestartAndSetFalse() {
		t.Fatal("a failed traffic restore left the imported clients' Xray restart unflagged")
	}
}

// TestDetachHandlerFlagsRestartOnPartialApply covers the third converted path.
func TestDetachHandlerFlagsRestartOnPartialApply(t *testing.T) {
	const email = "partial-detach@example.com"
	healthyID, brokenID := seedPartlyApplyingClient(t, email, 43330)

	a := &ClientController{}
	a.xrayService.IsNeedRestartAndSetFalse()
	c, w := postCtx(t, email, attachDetachBody{InboundIds: []int{healthyID, brokenID}})
	a.detach(c)

	assertPartialApply(t, w)
	if !a.xrayService.IsNeedRestartAndSetFalse() {
		t.Fatal("a partly-applied client detach left Xray unflagged for restart")
	}
}

func TestBulkDeleteHandlerPreservesPartialPayloadAndImportRollbackFailure(t *testing.T) {
	const email = "bulk-partial@example.com"
	_, _ = seedPartlyApplyingClient(t, email, 43350)

	a := &ClientController{}
	a.xrayService.IsNeedRestartAndSetFalse()
	c, w := postCtx(t, "", bulkDeleteRequest{Emails: []string{email}, KeepTraffic: true})
	a.bulkDelete(c)

	var resp struct {
		Success bool                     `json:"success"`
		Obj     service.BulkDeleteResult `json:"obj"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode bulkDelete response %q: %v", w.Body.String(), err)
	}
	if !resp.Success || resp.Obj.Deleted != 0 || len(resp.Obj.Skipped) != 1 || resp.Obj.Skipped[0].Email != email {
		t.Fatalf("bulkDelete partial response = %+v, want success=true deleted=0 skipped=[%s]", resp, email)
	}

	// Import whose rollback fails must fail HTTP request (never silent success) and flag restart.
	db := database.GetDB()
	ib := &model.Inbound{
		UserId: 1, Enable: true, Port: 43355, Tag: "in-import-rb-fail",
		Protocol: model.VLESS, Settings: `{"clients": []}`,
		StreamSettings: `{"network":"tcp","security":"none"}`,
	}
	if err := db.Create(ib).Error; err != nil {
		t.Fatal(err)
	}
	const impEmail = "import-rb-fail@example.com"
	const cbName = "ctrl-test:fail-import-rollback"
	var failRollback atomic.Bool
	if err := db.Callback().Create().After("gorm:create").Register(cbName, func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == "client_accounts" {
			failRollback.Store(true)
			tx.AddError(errors.New("injected account bind failure"))
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Callback().Create().Remove(cbName) })

	const updateCbName = "ctrl-test:fail-import-rollback-del"
	if err := db.Callback().Update().After("gorm:update").Register(updateCbName, func(tx *gorm.DB) {
		if failRollback.Load() && tx.Statement != nil && tx.Statement.Table == "inbounds" {
			tx.AddError(errors.New("injected rollback inbound update error"))
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Callback().Update().Remove(updateCbName) })

	data, err := json.Marshal([]service.ClientCreatePayload{{
		Client:     model.Client{Email: impEmail, SubID: "sub-imp-rbf", Enable: true},
		InboundIds: []int{ib.Id},
		Account:    &service.ClientAccountPortable{Name: "acct-rbf", Enable: true},
	}})
	if err != nil {
		t.Fatal(err)
	}
	a.xrayService.IsNeedRestartAndSetFalse()
	ic, iw := postCtx(t, "", importClientsRequest{Data: string(data)})
	a.importClients(ic)

	assertPartialApply(t, iw)
	if !a.xrayService.IsNeedRestartAndSetFalse() {
		t.Fatal("failed import rollback left Xray restart unflagged")
	}
}
