package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/crypto"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

const lifecycleEnrollBody = `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","nonce":"once","requestId":"r1","capability":"client-lifecycle-v1"}`

// lifecyclePeerClient pairs one bearer peer and returns its request function.
func lifecyclePeerClient(t *testing.T) func(method, path, boot, body string) *httptest.ResponseRecorder {
	t.Helper()
	engine, a := newAPIAuthTestEngine(t)
	NewClientController(a.authenticatedAPI(engine.Group("/v")).Group("/clients"))
	db := database.GetDB()
	token := model.ApiToken{Name: "node-sync", Token: crypto.HashTokenSHA256("node-sync"), Enabled: true, Scope: "node-sync"}
	if err := db.Create(&token).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',?,NULL,'prepaired',?,?,4,'active','client-lifecycle-v1','','{}',NULL)`,
		token.Id, wirecodec.Sha256Hex([]byte("once")), time.Now().Add(time.Minute).UnixMilli()).Error; err != nil {
		t.Fatal(err)
	}
	return func(method, path, boot, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, "https://panel/v/panel/api/node/lifecycle/v1/"+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer node-sync")
		req.Header.Set("X-Lifecycle-Authority", "M")
		req.Header.Set("X-Lifecycle-Target", "B")
		req.Header.Set("X-Lifecycle-Epoch", "4")
		req.Header.Set(wirecodec.CapsHeader, lifecycle.Capability)
		if boot != "" {
			req.Header.Set("X-Lifecycle-Boot", boot)
		}
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w
	}
}

func enrollLifecyclePeer(t *testing.T, send func(method, path, boot, body string) *httptest.ResponseRecorder) string {
	t.Helper()
	w := send(http.MethodPost, "enroll", "", lifecycleEnrollBody)
	var reply lifecycle.LifecycleEnrollment
	if w.Code != http.StatusOK || lifecycle.Decode(w.Body.Bytes(), &reply) != nil {
		t.Fatalf("enroll got %d (%s)", w.Code, w.Body.String())
	}
	return reply.BootID
}

// The master blocks a whole target on 403 and 422, so a panel that merely
// failed to read its own storage must answer with the retryable 503.
func TestLifecycleStorageFailureIsRetryable(t *testing.T) {
	send := lifecyclePeerClient(t)
	boot := enrollLifecyclePeer(t, send)
	failing := ""
	if err := database.GetDB().Callback().Query().Before("gorm:query").Register("test:disk", func(tx *gorm.DB) {
		if failing != "" && tx.Statement.Table == failing {
			_ = tx.AddError(errors.New("disk I/O error"))
		}
	}); err != nil {
		t.Fatal(err)
	}
	apply := adoptionApply(t, boot)
	apply.Inbound.Settings = strings.Replace(apply.Inbound.Settings, `{"clients"`, `{"fallbacks":[{"dest":"/run/host.sock"}],"clients"`, 1)
	var err error
	if apply.Digest, err = apply.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(apply)
	if err != nil {
		t.Fatal(err)
	}
	peer := `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","bootId":"` + boot + `",`
	lease := peer + `"inboundId":"i9","grants":[{"clientId":"c7","membership":"1","memberRevision":"1","enableEpoch":"1","window":"0","leaseSeq":"1","measurementId":"m","offsetMinMs":"0","offsetMaxMs":"0","issuedMs":"4000000000000","untilMs":"4000000030000"}]}`
	for _, tc := range []struct {
		name, table, path, body string
		want                    int
	}{
		{"pairing lookup", "replica_fence", "lease", lease, http.StatusServiceUnavailable},
		{"lease lookup", "replica_link", "lease", lease, http.StatusServiceUnavailable},
		{"payload check", "settings", "apply", string(raw), http.StatusServiceUnavailable},
		{"payload refused", "", "apply", string(raw), http.StatusUnprocessableEntity},
		{"payload not an object", "", "apply", `[]`, http.StatusUnprocessableEntity},
		{"unknown grant", "", "lease", lease, http.StatusConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failing = tc.table
			defer func() { failing = "" }()
			if w := send(http.MethodPost, tc.path, boot, tc.body); w.Code != tc.want {
				t.Fatalf("got %d (%s), want %d", w.Code, w.Body.String(), tc.want)
			}
		})
	}
}

type idleCore struct{ service.EnforceRuntime }

func (idleCore) StopCore(context.Context) error  { return nil }
func (idleCore) StartCore(context.Context) error { return nil }

func TestLifecycleEnrollSurvivesBrokenInbound(t *testing.T) {
	send := lifecyclePeerClient(t)
	db := database.GetDB()
	// Another authority's adopted inbound can never be enforced.
	if err := db.Exec(`INSERT INTO replica_inbound(authority_id,target_id,inbound_id,generation,enable_epoch,enabled,deleted,digest,applied_generation,runtime_status,content)
	 VALUES('N','B','broken',1,1,1,0,'d',0,'pending',x'7b7d')`).Error; err != nil {
		t.Fatal(err)
	}
	store, err := service.ReplicaStore()
	if err != nil {
		t.Fatal(err)
	}
	enforcer, err := service.NewReplicaEnforcer(store, idleCore{}, idleCore{}, true)
	if err != nil {
		t.Fatal(err)
	}
	service.SetReplicaEnforcer(enforcer)
	t.Cleanup(func() { service.SetReplicaEnforcer(nil) })
	if err = service.EnforceReplicated(t.Context(), time.Now().UnixMilli()); err == nil {
		t.Fatal("fixture inbound enforces cleanly")
	}
	boot := enrollLifecyclePeer(t, send)
	if w := send(http.MethodGet, "snapshot", boot, ""); w.Code != http.StatusOK {
		t.Fatalf("enrolled peer cannot pull: %d (%s)", w.Code, w.Body.String())
	}
}
