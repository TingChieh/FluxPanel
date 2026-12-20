package controller

import (
	"encoding/base64"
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
	t.Setenv("XUI_DB_FOLDER", t.TempDir())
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
	// A chunked transfer installs only when every part is present.
	apply := adoptionApply(t, boot)
	payload, err := json.Marshal(apply)
	if err != nil {
		t.Fatal(err)
	}
	chunk := lifecycle.LifecycleChunk{
		LifecyclePeer: lifecycle.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", BootID: boot},
		InboundID:     apply.Lifecycle.InboundID, Generation: apply.Lifecycle.Generation, Digest: apply.Digest, TransferID: "tr",
		TransferHash: wirecodec.Sha256Hex(payload), Index: 0, Count: 1, TotalLength: len(payload),
		Data: base64.StdEncoding.EncodeToString(payload),
	}
	raw, err := json.Marshal(chunk)
	if err != nil {
		t.Fatal(err)
	}
	w = send(http.MethodPost, "node/lifecycle/v1/apply", "node-sync", string(raw), withBoot)
	if w.Code != http.StatusOK && w.Code != http.StatusAccepted {
		t.Fatalf("chunked apply got %d (%s)", w.Code, w.Body.String())
	}
	var applied lifecycle.LifecycleSnapshot
	if err := lifecycle.Decode(w.Body.Bytes(), &applied); err != nil {
		t.Fatalf("chunked apply reply is not a valid envelope: %v", err)
	}
	if len(applied.Applied) != 1 || applied.Applied[0].Digest != apply.Digest {
		t.Fatalf("chunked apply did not settle the generation: %+v", applied.Applied)
	}
	payload = append(payload, []byte(strings.Repeat(" ", lifecycle.MaxBody))...)
	chunk.TransferID = "large"
	chunk.Count = 3
	chunk.TotalLength = len(payload)
	chunk.TransferHash = wirecodec.Sha256Hex(payload)
	for idx := range chunk.Count {
		chunk.Index = idx
		chunk.Data = base64.StdEncoding.EncodeToString(payload[idx*lifecycle.MaxPage : min(len(payload), (idx+1)*lifecycle.MaxPage)])
		raw, err = json.Marshal(chunk)
		if err != nil {
			t.Fatal(err)
		}
		w = send(http.MethodPost, "node/lifecycle/v1/apply", "node-sync", string(raw), withBoot)
		if w.Code != 200 && w.Code != 202 {
			t.Fatalf("large chunk %d: %d %s", idx, w.Code, w.Body.String())
		}
	}
	if err = lifecycle.Decode(w.Body.Bytes(), &applied); err != nil || len(applied.Applied) != 1 || applied.Applied[0].Digest != apply.Digest {
		t.Fatalf("large apply: %+v %v", applied, err)
	}
	var installed int64
	if err := db.Raw("SELECT count(*) FROM replica_inbound WHERE inbound_id=?", apply.Lifecycle.InboundID).Scan(&installed).Error; err != nil {
		t.Fatal(err)
	}
	if installed != 1 {
		t.Fatalf("chunked apply installed %d inbounds", installed)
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

// adoptionApply builds a payload that satisfies both the wire contract and the
// panel's inbound validation.
func adoptionApply(t *testing.T, boot string) lifecycle.LifecycleApply {
	t.Helper()
	settings, err := json.Marshal(map[string]any{"clients": []map[string]any{
		{"email": "cycle", "enable": true, "id": "0b6d5c2e-7c1a-4f4e-9d3b-000000000000", "totalGB": 1000},
	}})
	if err != nil {
		t.Fatal(err)
	}
	a := lifecycle.LifecycleApply{
		Inbound: lifecycle.LifecycleInbound{
			Total: "0", ExpiryTime: "0", Port: 443, Protocol: "vless", Enable: true, Tag: "lifecycle-in",
			ShareAddrStrategy: "node", Settings: string(settings), StreamSettings: "{}", Sniffing: "{}", TrafficReset: "never",
		},
		Lifecycle: lifecycle.LifecycleConfig{
			LifecyclePeer: lifecycle.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", BootID: boot},
			InboundID:     "i9", Generation: "1", Operation: "replace", Enabled: true, EnableEpoch: "1",
			Members: []lifecycle.LifecycleMember{{
				ClientID: "c7", Email: "cycle", Membership: "1", ContractID: "p1", Kind: "standalone",
				Owner: "master", Revision: "1", MemberRevision: "1", Period: "1", Window: "0", EndMS: "0", DelayedMS: "0", ActivationVersion: "0",
				Policy: lifecycle.LifecyclePolicy{Mode: "none", Value: 0, Zone: "UTC", Cap: "0", Spent: "0", QuotaBytes: "1000"},
				Allow:  true, Stops: []lifecycle.LifecycleStop{},
			}},
			Removed: []lifecycle.LifecycleRemoval{}, InitialLeases: []lifecycle.LifecycleGrant{},
		},
	}
	if a.Digest, err = a.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	return a
}
