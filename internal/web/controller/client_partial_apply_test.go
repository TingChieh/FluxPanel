package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/web/service"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

type recordingControllerRuntime struct {
	runtime.DisabledLifecycle
	mu       sync.Mutex
	addUsers []string
	failAdd  error
}

func (r *recordingControllerRuntime) Name() string { return "test-ctrl-local" }

func (r *recordingControllerRuntime) AddInbound(context.Context, *model.Inbound) error { return nil }

func (r *recordingControllerRuntime) DelInbound(context.Context, *model.Inbound) error { return nil }

func (r *recordingControllerRuntime) UpdateInbound(context.Context, *model.Inbound, *model.Inbound) error {
	return nil
}

func (r *recordingControllerRuntime) RemoveUser(context.Context, *model.Inbound, string) error {
	return nil
}

func (r *recordingControllerRuntime) UpdateUser(context.Context, *model.Inbound, string, model.Client) error {
	return nil
}

func (r *recordingControllerRuntime) DeleteUser(context.Context, *model.Inbound, string) error {
	return nil
}

func (r *recordingControllerRuntime) AddClient(context.Context, *model.Inbound, model.Client) error {
	return nil
}

func (r *recordingControllerRuntime) DeleteClient(context.Context, string) error { return nil }

func (r *recordingControllerRuntime) RestartXray(context.Context) error { return nil }

func (r *recordingControllerRuntime) ResetClientTraffic(context.Context, *model.Inbound, string) error {
	return nil
}

func (r *recordingControllerRuntime) ResetInboundTraffic(context.Context, *model.Inbound) error {
	return nil
}

func (r *recordingControllerRuntime) ResetAllTraffics(context.Context) error { return nil }

func (r *recordingControllerRuntime) AddUser(_ context.Context, _ *model.Inbound, userMap map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	email, _ := userMap["email"].(string)
	r.addUsers = append(r.addUsers, email)
	return r.failAdd
}

func (r *recordingControllerRuntime) snapshotAddUsers() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.addUsers))
	copy(out, r.addUsers)
	return out
}

func installTestLocalRuntime(t *testing.T, rt *recordingControllerRuntime) {
	t.Helper()
	prev := runtime.GetManager()
	mgr := runtime.NewManager(runtime.LocalDeps{})
	mgr.SetLocalRuntimeOverride(rt)
	runtime.SetManager(mgr)
	t.Cleanup(func() {
		mgr.SetLocalRuntimeOverride(nil)
		runtime.SetManager(prev)
	})
}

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

// TestImportHandlerAtomicTransactionAndRealRuntime exercises importClients with a live
// recording local runtime: pre-commit traffic/account failures roll back atomically
// without touching the runtime, whereas post-commit runtime push failure flags restart.
func TestImportHandlerAtomicTransactionAndRealRuntime(t *testing.T) {
	newEnv := func(t *testing.T, port int, rt *recordingControllerRuntime) (*gorm.DB, *model.Inbound, *ClientController) {
		t.Helper()
		dbDir := t.TempDir()
		t.Setenv("XUI_DB_FOLDER", dbDir)
		dbtest.InitDB(t, filepath.Join(dbDir, "x-ui.db"))
		installTestLocalRuntime(t, rt)
		db := database.GetDB()
		ib := &model.Inbound{
			UserId: 1, Enable: true, Port: port, Tag: "in-import-real-rt",
			Protocol: model.VLESS, Settings: `{"clients": []}`,
			StreamSettings: `{"network":"tcp","security":"none"}`,
		}
		if err := db.Create(ib).Error; err != nil {
			t.Fatalf("create inbound: %v", err)
		}
		a := &ClientController{}
		a.xrayService.IsNeedRestartAndSetFalse()
		return db, ib, a
	}

	assertZeroDBResidue := func(t *testing.T, db *gorm.DB, ibID int) {
		t.Helper()
		var recCnt, linkCnt, accCnt, trafCnt int64
		_ = db.Model(&model.ClientRecord{}).Count(&recCnt).Error
		_ = db.Model(&model.ClientInbound{}).Count(&linkCnt).Error
		_ = db.Model(&model.ClientAccount{}).Count(&accCnt).Error
		_ = db.Model(&xray.ClientTraffic{}).Count(&trafCnt).Error
		if recCnt != 0 || linkCnt != 0 || accCnt != 0 || trafCnt != 0 {
			t.Fatalf("residue after rollback: records=%d links=%d accounts=%d traffics=%d", recCnt, linkCnt, accCnt, trafCnt)
		}
		var ib model.Inbound
		if err := db.First(&ib, ibID).Error; err != nil {
			t.Fatal(err)
		}
		var settings map[string]any
		if err := json.Unmarshal([]byte(ib.Settings), &settings); err != nil {
			t.Fatal(err)
		}
		if clients, _ := settings["clients"].([]any); len(clients) != 0 {
			t.Fatalf("inbound settings still contain clients: %+v", clients)
		}
	}

	t.Run("traffic restore failure with live runtime rolls back DB and skips AddUser", func(t *testing.T) {
		rt := &recordingControllerRuntime{}
		db, ib, a := newEnv(t, 43340, rt)
		trigger := `CREATE TRIGGER fail_traffic_restore BEFORE UPDATE OF up ON client_traffics
			BEGIN SELECT RAISE(ABORT, 'injected traffic restore failure'); END`
		if err := db.Exec(trigger).Error; err != nil {
			t.Fatalf("create failure trigger: %v", err)
		}

		data, err := json.Marshal([]service.ClientCreatePayload{
			{
				Client:     model.Client{Email: "import-tr-fail-a@example.com", SubID: "sub-itfa", Enable: true},
				InboundIds: []int{ib.Id},
				Traffic:    &service.ClientPortableTraffic{Up: 5, Down: 6},
				Account:    &service.ClientAccountPortable{Name: "acct-tr-fail", Enable: true},
				LandingTag: "to-exit-a",
			},
			{
				Client:     model.Client{Email: "import-tr-fail-o@example.com", SubID: "sub-itfo", Enable: true},
				Traffic:    &service.ClientPortableTraffic{Up: 7, Down: 8},
				Account:    &service.ClientAccountPortable{Name: "acct-tr-fail", Enable: true},
				LandingTag: "to-exit-b",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		c, w := postCtx(t, "", importClientsRequest{Data: string(data)})
		a.importClients(c)

		assertPartialApply(t, w)
		if a.xrayService.IsNeedRestartAndSetFalse() {
			t.Fatal("atomically rolled-back traffic restore flagged Xray restart unexpectedly")
		}
		if got := rt.snapshotAddUsers(); len(got) != 0 {
			t.Fatalf("rolled-back import called runtime AddUser: %v", got)
		}
		assertZeroDBResidue(t, db, ib.Id)
	})

	t.Run("account create failure with live runtime rolls back DB and skips AddUser", func(t *testing.T) {
		rt := &recordingControllerRuntime{}
		db, ib, a := newEnv(t, 43341, rt)
		const cbName = "ctrl-test:fail-import-account-create"
		if err := db.Callback().Create().After("gorm:create").Register(cbName, func(tx *gorm.DB) {
			if tx.Statement != nil && tx.Statement.Table == "client_accounts" {
				tx.AddError(errors.New("injected account bind failure"))
			}
		}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Callback().Create().Remove(cbName) })

		data, err := json.Marshal([]service.ClientCreatePayload{{
			Client:     model.Client{Email: "import-acct-fail@example.com", SubID: "sub-iaf", Enable: true},
			InboundIds: []int{ib.Id},
			Traffic:    &service.ClientPortableTraffic{Up: 11, Down: 22},
			Account:    &service.ClientAccountPortable{Name: "acct-fail", Enable: true},
			LandingTag: "to-exit-a",
		}})
		if err != nil {
			t.Fatal(err)
		}
		c, w := postCtx(t, "", importClientsRequest{Data: string(data)})
		a.importClients(c)

		assertPartialApply(t, w)
		if a.xrayService.IsNeedRestartAndSetFalse() {
			t.Fatal("rolled-back account bind flagged Xray restart unexpectedly")
		}
		if got := rt.snapshotAddUsers(); len(got) != 0 {
			t.Fatalf("rolled-back import called runtime AddUser: %v", got)
		}
		assertZeroDBResidue(t, db, ib.Id)
	})

	t.Run("success path commits DB with restored traffic and hot-pushes AddUser without restart", func(t *testing.T) {
		rt := &recordingControllerRuntime{}
		db, ib, a := newEnv(t, 43342, rt)
		const attachedEmail = "import-rt-ok-a@example.com"
		const orphanEmail = "import-rt-ok-o@example.com"
		data, err := json.Marshal([]service.ClientCreatePayload{
			{
				Client:     model.Client{Email: attachedEmail, SubID: "sub-rt-oka", Enable: true},
				InboundIds: []int{ib.Id},
				Traffic:    &service.ClientPortableTraffic{Up: 123, Down: 456},
				Account:    &service.ClientAccountPortable{Name: "acct-ok", Enable: true},
				LandingTag: "to-exit-a",
			},
			{
				Client:     model.Client{Email: orphanEmail, SubID: "sub-rt-oko", Enable: true},
				Traffic:    &service.ClientPortableTraffic{Up: 78, Down: 90},
				Account:    &service.ClientAccountPortable{Name: "acct-ok", Enable: true},
				LandingTag: "to-exit-b",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		c, w := postCtx(t, "", importClientsRequest{Data: string(data)})
		a.importClients(c)

		var resp struct {
			Success bool                     `json:"success"`
			Obj     service.BulkCreateResult `json:"obj"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if !resp.Success || resp.Obj.Created != 2 {
			t.Fatalf("import response = %+v, want success=true created=2", resp)
		}
		if a.xrayService.IsNeedRestartAndSetFalse() {
			t.Fatal("hot-pushed import flagged Xray restart unexpectedly")
		}
		if got := rt.snapshotAddUsers(); len(got) != 1 || got[0] != attachedEmail {
			t.Fatalf("runtime AddUser calls = %v, want [%s]", got, attachedEmail)
		}
		var traf xray.ClientTraffic
		if err := db.Where("email = ?", attachedEmail).First(&traf).Error; err != nil || traf.Up != 123 || traf.Down != 456 {
			t.Fatalf("restored attached traffic = (%+v, %v), want up=123 down=456", traf, err)
		}
		var accCnt int64
		if err := db.Model(&model.ClientAccount{}).Where("name = ?", "acct-ok").Count(&accCnt).Error; err != nil || accCnt != 1 {
			t.Fatalf("account count = %d (err=%v), want 1", accCnt, err)
		}
	})

	t.Run("post-commit runtime AddUser error preserves committed state and flags restart", func(t *testing.T) {
		rt := &recordingControllerRuntime{failAdd: errors.New("injected runtime AddUser error")}
		db, ib, a := newEnv(t, 43343, rt)
		const email = "import-rt-pushfail@example.com"
		data, err := json.Marshal([]service.ClientCreatePayload{{
			Client:     model.Client{Email: email, SubID: "sub-rt-pf", Enable: true},
			InboundIds: []int{ib.Id},
			Traffic:    &service.ClientPortableTraffic{Up: 55, Down: 66},
		}})
		if err != nil {
			t.Fatal(err)
		}
		c, w := postCtx(t, "", importClientsRequest{Data: string(data)})
		a.importClients(c)

		var resp struct {
			Success bool                     `json:"success"`
			Obj     service.BulkCreateResult `json:"obj"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if !resp.Success || resp.Obj.Created != 1 {
			t.Fatalf("import response = %+v, want success=true created=1", resp)
		}
		if !a.xrayService.IsNeedRestartAndSetFalse() {
			t.Fatal("failed post-commit AddUser did not flag Xray restart")
		}
		if got := rt.snapshotAddUsers(); len(got) != 1 || got[0] != email {
			t.Fatalf("runtime AddUser attempts = %v, want [%s]", got, email)
		}
		var traf xray.ClientTraffic
		if err := db.Where("email = ?", email).First(&traf).Error; err != nil || traf.Up != 55 || traf.Down != 66 {
			t.Fatalf("committed traffic = (%+v, %v), want up=55 down=66", traf, err)
		}
	})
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

func TestBulkDeleteHandlerPreservesPartialPayload(t *testing.T) {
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
}
