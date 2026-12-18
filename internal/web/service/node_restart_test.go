package service

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
)

func TestRestartXrayAfterLateHeartbeatUsesUpdatedNode(t *testing.T) {
	setupConflictDB(t)
	previous := runtime.GetManager()
	runtime.SetManager(runtime.NewManager(runtime.LocalDeps{}))
	t.Cleanup(func() { runtime.SetManager(previous) })
	serve := func(calls *atomic.Int32) int {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/panel/api/server/restartXrayService" {
				calls.Add(1)
			}
			fmt.Fprint(w, `{"success":true,"obj":[]}`)
		}))
		t.Cleanup(srv.Close)
		return srv.Listener.Addr().(*net.TCPAddr).Port
	}
	var old, current atomic.Int32
	svc := &NodeService{}
	node := &model.Node{Name: "edge", Enable: true, Scheme: "http", Address: "127.0.0.1", Port: serve(&old), AllowPrivateAddress: true, ApiToken: "test"}
	if err := svc.Create(node); err != nil {
		t.Fatal(err)
	}
	snapshot, err := svc.GetById(node.Id)
	if err != nil {
		t.Fatal(err)
	}
	node.Port = serve(&current)
	if err := svc.Update(node.Id, node); err != nil {
		t.Fatal(err)
	}
	// A heartbeat that started before Update can refill the remote cache after invalidation.
	svc.RefreshDescendants(t.Context(), snapshot)
	if err := svc.RestartXray(t.Context(), node.Id); err != nil {
		t.Fatal(err)
	}
	if old.Load() != 0 || current.Load() != 1 {
		t.Fatalf("restart calls old=%d current=%d, want 0 and 1", old.Load(), current.Load())
	}
}
