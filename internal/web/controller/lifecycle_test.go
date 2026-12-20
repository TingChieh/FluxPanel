package controller

import (
	"crypto/x509"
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

func TestLifecyclePrincipalBeforeDecode(t *testing.T) {
	engine, a := newAPIAuthTestEngine(t)
	group := a.authenticatedAPI(engine.Group("/v"))
	NewClientController(group.Group("/clients"))
	NewInboundController(group.Group("/inbounds"))
	db := database.GetDB()
	for _, scope := range []string{"node-sync", "node-admin", "admin", "monitor"} {
		row := model.ApiToken{Name: scope, Token: crypto.HashTokenSHA256(scope), Enabled: true, Scope: scope}
		if err := db.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
		if scope == "node-sync" {
			if err := db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',?,NULL,'prepaired',?,?,4,'legacy','client-lifecycle-v1','','{}',NULL)`, row.Id, wirecodec.Sha256Hex([]byte("once")), time.Now().Add(time.Minute).UnixMilli()).Error; err != nil {
				t.Fatal(err)
			}
		}
	}
	const base = "https://panel/v/panel/api/"
	const body = `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","nonce":"once","requestId":"r1","capability":"client-lifecycle-v1"}`
	send := func(path, token, raw string, change func(*http.Request), want int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, base+path, strings.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Lifecycle-Authority", "M")
		req.Header.Set("X-Lifecycle-Target", "B")
		req.Header.Set("X-Lifecycle-Epoch", "4")
		req.Header.Set(wirecodec.CapsHeader, "client-lifecycle-v1")
		req.Header.Set(wirecodec.MasterPushHeader, "1")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if change != nil {
			change(req)
		}
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		if w.Code != want {
			t.Errorf("%s %s got %d (%s), want %d", path, token, w.Code, w.Body.String(), want)
		}
	}
	const enroll = "node/lifecycle/v1/enroll"
	for _, scope := range []string{"node-admin", "admin", "monitor"} {
		send(enroll, scope, "{", nil, 403)
	}
	// A legacy unit refuses adoption: only a seeded or active unit enrolls.
	send(enroll, "node-sync", body, nil, 403)
	send(enroll, "node-sync", strings.Replace(body, `"once"`, `"wrong"`, 1), nil, 403)
	send(enroll, "node-sync", strings.Replace(body, `"v":1`, `"v":2`, 1), nil, 422)
	send(enroll, "node-sync", strings.Replace(body, `"B"`, `"C"`, 1), nil, 403)
	send(enroll, "node-sync", "{", nil, 400)
	send(enroll, "node-sync", body, func(r *http.Request) { r.TLS = nil }, 403)
	send(enroll, "node-sync", body, func(r *http.Request) { r.Header.Add("Authorization", "Bearer admin") }, 403)
	send(enroll, "node-sync", body, func(r *http.Request) { r.Header.Set("X-Lifecycle-Epoch", "3") }, 403)
	send(enroll, "node-sync", body, func(r *http.Request) { r.Header.Del(wirecodec.CapsHeader) }, 403)
	send(enroll, "node-sync", body, func(r *http.Request) { r.Header.Set("X-Lifecycle-Target", "wrong") }, 403)
	send(enroll, "node-sync", body, func(r *http.Request) { r.Header.Set("X-Lifecycle-Authority", "wrong") }, 403)
	send(enroll, "node-sync", body, func(r *http.Request) { r.Header.Set("X-Lifecycle-Boot", "old") }, 403)
	send(enroll, "node-sync", body, func(r *http.Request) { r.Header.Set("Content-Encoding", "gzip") }, 415)
	send(enroll, "node-sync", body, func(r *http.Request) { r.ContentLength = 8 << 20 }, 413)
	oversize := strings.Repeat("x", lifecycle.MaxBody)
	for key, value := range map[string]string{wirecodec.HashHeader: "invalid", "Content-Encoding": wirecodec.EncodingZstd} {
		send(enroll, "node-sync", oversize, func(r *http.Request) {
			r.ContentLength = -1
			r.TransferEncoding = []string{"chunked"}
			r.Header.Set(key, value)
		}, http.StatusRequestEntityTooLarge)
	}
	send(enroll, "node-sync", body, func(r *http.Request) { r.Header.Set(wirecodec.HashHeader, "invalid") }, 400)
	send(enroll, "node-sync", strings.Replace(body, `"epoch":"4"`, `"epoch":"3"`, 1), nil, 409)
	send(enroll, "node-sync", strings.Replace(body, `"v":1`, `"v":1,"v":1`, 1), nil, 422)
	login := httptest.NewRecorder()
	engine.ServeHTTP(login, httptest.NewRequest(http.MethodGet, "/test-login", nil))
	cookies := login.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("login cookies=%d", len(cookies))
	}
	for _, token := range []string{"", "node-sync"} {
		send(enroll, token, body, func(r *http.Request) { r.AddCookie(cookies[0]) }, 403)
	}
	leaf := func(r *http.Request) { r.TLS.VerifiedChains = [][]*x509.Certificate{{{Raw: []byte("leaf")}}} }
	send(enroll, "node-sync", body, leaf, 403)
	send(enroll, "", body, leaf, 403)
	send("clients/add", "node-sync", `{"email":"a","lifecycle":{}}`, nil, 400)
	send("inbounds/add", "node-sync", `{"settings":"{\"clients\":[{\"memberRevision\":\"4\"}]}"}`, nil, 400)
	send("inbounds/add", "node-sync", "settings=%7B%22lifecycle%22%3A%7B%7D%7D", func(r *http.Request) { r.Header.Set("Content-Type", "application/x-www-form-urlencoded") }, 400)
	if err := db.Exec("UPDATE api_tokens SET enabled=0 WHERE name='node-sync'").Error; err != nil {
		t.Fatal(err)
	}
	send(enroll, "node-sync", body, nil, 401)
	rotated, err := a.apiTokenService.RecreateByName("node-sync", "node-sync")
	if err != nil {
		t.Fatal(err)
	}
	send(enroll, rotated.Token, body, nil, 403)
	if err := db.Exec("UPDATE replica_fence SET auth_kind='mtls',api_token_id=NULL,mtls_cert_sha256=?", wirecodec.Sha256Hex([]byte("leaf"))).Error; err != nil {
		t.Fatal(err)
	}
	send(enroll, "", body, leaf, 403)
	if err := db.Exec("UPDATE replica_fence SET nonce_deadline_ms=1").Error; err != nil {
		t.Fatal(err)
	}
	send(enroll, "", body, leaf, 403)
	if err := db.Exec("UPDATE replica_fence SET nonce_deadline_ms=?", time.Now().Add(time.Minute).UnixMilli()).Error; err != nil {
		t.Fatal(err)
	}
	send(enroll, "", body, func(r *http.Request) { leaf(r); r.TLS.VerifiedChains[0][0].Raw = []byte("wrong") }, 403)
	if err := db.Exec("UPDATE replica_fence SET pairing_state='fenced'").Error; err != nil {
		t.Fatal(err)
	}
	send(enroll, "", body, leaf, 403)
	if err := db.Exec("UPDATE replica_fence SET pairing_state='enrolled',boot_id='b'").Error; err != nil {
		t.Fatal(err)
	}
	send(enroll, "", body, leaf, 403)
	send("node/lifecycle/v1/lease", "", "{", func(r *http.Request) { leaf(r); r.Header.Set("X-Lifecycle-Boot", "stale") }, 403)
}
