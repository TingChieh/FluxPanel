package controller

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/crypto"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

// Adoption must stay behind the enrolled principal: an admin token, a browser
// session and a stale boot never reach the state machine.
func TestLifecycleAdoptionOverHTTP(t *testing.T) {
	engine, a := newAPIAuthTestEngine(t)
	group := a.authenticatedAPI(engine.Group("/v"))
	NewClientController(group.Group("/clients"))
	NewInboundController(group.Group("/inbounds"))
	db := database.GetDB()
	for _, scope := range []string{"node-sync", "admin"} {
		row := model.ApiToken{Name: scope, Token: crypto.HashTokenSHA256(scope), Enabled: true, Scope: scope}
		if err := db.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
		if scope == "node-sync" {
			if err := db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',?,NULL,'prepaired',?,?,4,'active','client-lifecycle-v1','','{}',NULL)`,
				row.Id, wirecodec.Sha256Hex([]byte("once")), time.Now().Add(time.Minute).UnixMilli()).Error; err != nil {
				t.Fatal(err)
			}
		}
	}
	const base = "https://panel/v/panel/api/"
	send := func(method, path, token, raw string, change func(*http.Request)) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, base+path, strings.NewReader(raw))
		if raw != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("X-Lifecycle-Authority", "M")
		req.Header.Set("X-Lifecycle-Target", "B")
		req.Header.Set("X-Lifecycle-Epoch", "4")
		req.Header.Set(wirecodec.CapsHeader, lifecycle.Capability)
		req.Header.Set(wirecodec.MasterPushHeader, "1")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if change != nil {
			change(req)
		}
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w
	}
	const enroll = "node/lifecycle/v1/enroll"
	const body = `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","nonce":"once","requestId":"r1","capability":"client-lifecycle-v1"}`
	w := send(http.MethodPost, enroll, "node-sync", body, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("enroll got %d (%s)", w.Code, w.Body.String())
	}
	var reply lifecycle.LifecycleEnrollment
	if err := lifecycle.Decode(w.Body.Bytes(), &reply); err != nil {
		t.Fatalf("enrollment reply is not a valid envelope: %v", err)
	}
	if reply.BootID == "" || reply.MeasurementID == "" || reply.RequestID != "r1" {
		t.Fatalf("unexpected enrollment reply: %+v", reply)
	}
	boot := reply.BootID
	withBoot := func(r *http.Request) { r.Header.Set("X-Lifecycle-Boot", boot) }

	// A different request id cannot replay a consumed nonce.
	if w := send(http.MethodPost, enroll, "node-sync", strings.Replace(body, `"r1"`, `"r2"`, 1), nil); w.Code != http.StatusConflict {
		t.Fatalf("nonce replay got %d (%s)", w.Code, w.Body.String())
	}
	// An identical retry returns the cached result.
	if w := send(http.MethodPost, enroll, "node-sync", body, nil); w.Code != http.StatusOK {
		t.Fatalf("idempotent retry got %d (%s)", w.Code, w.Body.String())
	}
	// An admin token never adopts, even after the fence is enrolled.
	if w := send(http.MethodPost, enroll, "admin", body, nil); w.Code != http.StatusForbidden {
		t.Fatalf("admin token got %d", w.Code)
	}
	// A stale boot never reaches the state machine.
	if w := send(http.MethodPost, "node/lifecycle/v1/lease", "node-sync", `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","bootId":"`+boot+`","inboundId":"i9","grants":[]}`,
		func(r *http.Request) { r.Header.Set("X-Lifecycle-Boot", "stale") }); w.Code != http.StatusForbidden {
		t.Fatalf("stale boot got %d", w.Code)
	}
	// A grant for an uninstalled key is a conflict, not a silent success.
	grant := `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","bootId":"` + boot + `","inboundId":"i9","grants":[{"clientId":"c7","membership":"1","memberRevision":"1","enableEpoch":"1","window":"0","leaseSeq":"1","measurementId":"` + reply.MeasurementID + `","offsetMinMs":"-20","offsetMaxMs":"20","issuedMs":"1800000002000","untilMs":"1800000032000"}]}`
	if w := send(http.MethodPost, "node/lifecycle/v1/lease", "node-sync", grant, withBoot); w.Code != http.StatusConflict {
		t.Fatalf("uninstalled grant got %d (%s)", w.Code, w.Body.String())
	}
	// A snapshot reports the durable state and a fresh measurement.
	w = send(http.MethodGet, "node/lifecycle/v1/snapshot", "node-sync", "", withBoot)
	if w.Code != http.StatusOK {
		t.Fatalf("snapshot got %d (%s)", w.Code, w.Body.String())
	}
	var snapshot lifecycle.LifecycleSnapshot
	if err := lifecycle.Decode(w.Body.Bytes(), &snapshot); err != nil {
		t.Fatalf("snapshot is not a valid envelope: %v", err)
	}
	if snapshot.BootID != boot || snapshot.MeasurementID == "" || snapshot.Applied == nil || snapshot.Usage == nil || snapshot.FinalAcks == nil {
		t.Fatalf("unexpected snapshot: %+v", snapshot)
	}
	// Receipts settle a watermark and echo the batch.
	receipts := `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","bootId":"` + boot + `","receipts":[{"clientId":"c7","sourceId":"B","streamId":"s1","window":"0","seq":"7"}]}`
	if w := send(http.MethodPost, "node/lifecycle/v1/receipts", "node-sync", receipts, withBoot); w.Code != http.StatusOK {
		t.Fatalf("receipts got %d (%s)", w.Code, w.Body.String())
	}
	var seq int64
	if err := db.Raw("SELECT seq FROM replica_receipt WHERE client_id='c7'").Scan(&seq).Error; err != nil {
		t.Fatal(err)
	}
	if seq != 7 {
		t.Fatalf("receipt watermark %d, want 7", seq)
	}
	// A browser session never adopts.
	login := httptest.NewRecorder()
	engine.ServeHTTP(login, httptest.NewRequest(http.MethodGet, "/test-login", nil))
	cookies := login.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("login cookies=%d", len(cookies))
	}
	if w := send(http.MethodGet, "node/lifecycle/v1/snapshot", "", "", func(r *http.Request) { withBoot(r); r.AddCookie(cookies[0]) }); w.Code != http.StatusForbidden {
		t.Fatalf("session got %d", w.Code)
	}
	// A chunked transfer is refused rather than partially applied.
	chunk := `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","bootId":"` + boot + `","inboundId":"i9","generation":"1","digest":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad","transferId":"tr","transferHash":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad","index":0,"count":1,"totalLength":3,"data":"YWJj"}`
	if w := send(http.MethodPost, "node/lifecycle/v1/apply", "node-sync", chunk, withBoot); w.Code != http.StatusNotImplemented {
		t.Fatalf("chunk got %d (%s)", w.Code, w.Body.String())
	}
	var state string
	if err := db.Raw("SELECT pairing_state FROM replica_fence").Scan(&state).Error; err != nil {
		t.Fatal(err)
	}
	if state != "enrolled" {
		t.Fatalf("pairing state %s, want enrolled", state)
	}
	if !json.Valid([]byte(body)) {
		t.Fatal("fixture")
	}
}
