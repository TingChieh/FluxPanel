package controller

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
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

// The master never retries a 422, so a resolver outage must answer 503 or one failed lookup
// strands the inbound; a target that is this host stays a 422.
func TestLifecycleApplyRetriesAnUnresolvedRealityTarget(t *testing.T) {
	t.Setenv("XUI_DB_FOLDER", t.TempDir())
	prevGo, prevDial := net.DefaultResolver.PreferGo, net.DefaultResolver.Dial
	t.Cleanup(func() { net.DefaultResolver.PreferGo, net.DefaultResolver.Dial = prevGo, prevDial })
	net.DefaultResolver.PreferGo = true
	net.DefaultResolver.Dial = func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("resolver down") }

	engine, a := newAPIAuthTestEngine(t)
	group := a.authenticatedAPI(engine.Group("/v"))
	NewClientController(group.Group("/clients"))
	NewInboundController(group.Group("/inbounds"))
	db := database.GetDB()
	token := model.ApiToken{Name: "node-sync", Token: crypto.HashTokenSHA256("node-sync"), Enabled: true, Scope: "node-sync"}
	if err := db.Create(&token).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',?,NULL,'prepaired',?,?,4,'active','client-lifecycle-v1','','{}',NULL)`,
		token.Id, wirecodec.Sha256Hex([]byte("once")), time.Now().Add(time.Minute).UnixMilli()).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.Setting{Key: "subPort", Value: "443"}).Error; err != nil {
		t.Fatal(err)
	}
	send := func(route, boot string, body any) *httptest.ResponseRecorder {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "https://panel/v/panel/api/node/lifecycle/v1/"+route, strings.NewReader(string(raw)))
		for key, value := range map[string]string{
			"Content-Type": "application/json", "Authorization": "Bearer node-sync",
			"X-Lifecycle-Authority": "M", "X-Lifecycle-Target": "B", "X-Lifecycle-Epoch": "4", "X-Lifecycle-Boot": boot,
			wirecodec.CapsHeader: lifecycle.Capability, wirecodec.MasterPushHeader: "1",
		} {
			if value != "" {
				req.Header.Set(key, value)
			}
		}
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w
	}
	w := send("enroll", "", lifecycle.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", Nonce: "once", RequestID: "r1", Capability: lifecycle.Capability})
	var enrolled lifecycle.LifecycleEnrollment
	if err := lifecycle.Decode(w.Body.Bytes(), &enrolled); err != nil {
		t.Fatalf("enroll got %d: %v", w.Code, err)
	}
	for target, want := range map[string]int{
		"www.example.com:443": http.StatusServiceUnavailable,
		"127.0.0.1:443":       http.StatusUnprocessableEntity,
	} {
		apply := adoptionApply(t, enrolled.BootID)
		apply.Inbound.Port = 44490
		apply.Inbound.StreamSettings = `{"network":"tcp","security":"reality","realitySettings":{"target":"` + target + `"}}`
		var err error
		if apply.Digest, err = apply.ConfigDigest(); err != nil {
			t.Fatal(err)
		}
		if w := send("apply", enrolled.BootID, apply); w.Code != want {
			t.Errorf("apply of %s got %d, want %d", target, w.Code, want)
		}
		payload, err := json.Marshal(apply)
		if err != nil {
			t.Fatal(err)
		}
		if w := send("apply", enrolled.BootID, lifecycle.LifecycleChunk{
			LifecyclePeer: apply.Lifecycle.LifecyclePeer, InboundID: apply.Lifecycle.InboundID, Generation: apply.Lifecycle.Generation,
			Digest: apply.Digest, TransferID: "tr", TransferHash: wirecodec.Sha256Hex(payload), Count: 1, TotalLength: len(payload),
			Data: base64.StdEncoding.EncodeToString(payload),
		}); w.Code != want {
			t.Errorf("chunked apply of %s got %d, want %d", target, w.Code, want)
		}
	}
}
