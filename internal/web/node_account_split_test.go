package web

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/util/crypto"
	"github.com/TingChieh/FluxPanel/internal/web/global"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/web/service"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

type nodeRetagOp struct {
	op       string
	tag      string
	email    string
	password string
	cipher   string
}

type nodeLocalSpyRuntime struct {
	runtime.DisabledLifecycle
	mu           sync.Mutex
	ops          []nodeRetagOp
	failAddEmail string
}

func (s *nodeLocalSpyRuntime) Name() string { return "node-spy" }

func (s *nodeLocalSpyRuntime) AddInbound(context.Context, *model.Inbound) error { return nil }

func (s *nodeLocalSpyRuntime) DelInbound(context.Context, *model.Inbound) error { return nil }

func (s *nodeLocalSpyRuntime) UpdateInbound(context.Context, *model.Inbound, *model.Inbound) error {
	return nil
}

func (s *nodeLocalSpyRuntime) UpdateUser(context.Context, *model.Inbound, string, model.Client) error {
	return nil
}

func (s *nodeLocalSpyRuntime) DeleteUser(context.Context, *model.Inbound, string) error { return nil }

func (s *nodeLocalSpyRuntime) AddClient(context.Context, *model.Inbound, model.Client) error {
	return nil
}
func (s *nodeLocalSpyRuntime) DeleteClient(context.Context, string) error { return nil }
func (s *nodeLocalSpyRuntime) RestartXray(context.Context) error          { return nil }
func (s *nodeLocalSpyRuntime) ResetClientTraffic(context.Context, *model.Inbound, string) error {
	return nil
}

func (s *nodeLocalSpyRuntime) ResetInboundTraffic(context.Context, *model.Inbound) error { return nil }

func (s *nodeLocalSpyRuntime) ResetAllTraffics(context.Context) error { return nil }

func (s *nodeLocalSpyRuntime) AddUser(_ context.Context, ib *model.Inbound, userMap map[string]any) error {
	email, _ := userMap["email"].(string)
	pwd, _ := userMap["password"].(string)
	cipher, _ := userMap["cipher"].(string)
	s.mu.Lock()
	s.ops = append(s.ops, nodeRetagOp{op: "AddUser", tag: ib.Tag, email: email, password: pwd, cipher: cipher})
	fail := s.failAddEmail != "" && s.failAddEmail == email
	s.mu.Unlock()
	if fail {
		return fmt.Errorf("injected node AddUser failure for %s", email)
	}
	return nil
}

func (s *nodeLocalSpyRuntime) RemoveUser(_ context.Context, ib *model.Inbound, email string) error {
	s.mu.Lock()
	s.ops = append(s.ops, nodeRetagOp{op: "RemoveUser", tag: ib.Tag, email: email})
	s.mu.Unlock()
	return nil
}

func (s *nodeLocalSpyRuntime) resetOps() {
	s.mu.Lock()
	s.ops = nil
	s.mu.Unlock()
}

func (s *nodeLocalSpyRuntime) snapshotOps() []nodeRetagOp {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]nodeRetagOp, len(s.ops))
	copy(out, s.ops)
	return out
}

func TestRemoteNodeRetagInboundClientHotSwapsWithoutRestartAndRollsBack(t *testing.T) {
	dbDir := t.TempDir()
	t.Setenv("XUI_DB_FOLDER", dbDir)
	dbtest.InitDB(t, filepath.Join(dbDir, "node.db"))

	spy := &nodeLocalSpyRuntime{}
	prevMgr := runtime.GetManager()
	mgr := runtime.NewManager(runtime.LocalDeps{APIPort: func() int { return 0 }, SetNeedRestart: func() {
		(&service.XrayService{}).SetToNeedRestart()
	}})
	mgr.SetLocalRuntimeOverride(spy)
	runtime.SetManager(mgr)
	t.Cleanup(func() {
		mgr.SetLocalRuntimeOverride(nil)
		runtime.SetManager(prevMgr)
	})

	// Enable restartXrayOnClientDisable=true on the node to prove retag never trips it.
	if err := (&service.SettingService{}).SetRestartXrayOnClientDisable(true); err != nil {
		t.Fatalf("SetRestartXrayOnClientDisable: %v", err)
	}
	(&service.XrayService{}).IsNeedRestartAndSetFalse()

	previous := global.GetWebServer()
	s := NewServer(nil)
	s.cron = cron.New(cron.WithLocation(time.Local), cron.WithSeconds())
	global.SetWebServer(s)
	t.Cleanup(func() {
		s.cancel()
		global.SetWebServer(previous)
	})
	engine, err := s.initRouter()
	if err != nil {
		t.Fatalf("initRouter: %v", err)
	}

	var reqMu sync.Mutex
	var reqPaths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqMu.Lock()
		reqPaths = append(reqPaths, r.Method+" "+r.URL.Path)
		reqMu.Unlock()
		engine.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	const nodeToken = "node-sync-retag-token"
	if err := database.GetDB().Create(&model.ApiToken{
		Name:    "node-sync",
		Token:   crypto.HashTokenSHA256(nodeToken),
		Enabled: true,
		Scope:   model.ApiScopeNodeSync,
	}).Error; err != nil {
		t.Fatalf("seed node-sync token: %v", err)
	}

	const srvKeyA = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZTE="
	const srvKeyB = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZTI="
	const cliKey = "YWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXowMTIzNDU="

	ibOther := &model.Inbound{
		UserId: 1, Enable: true, Remark: "node-20001", Listen: "0.0.0.0", Port: 20001,
		Protocol: model.Shadowsocks, Tag: "inbound-20001",
		Settings: fmt.Sprintf(`{"method":"2022-blake3-aes-256-gcm","password":%q,"network":"tcp,udp","clients":[]}`, srvKeyA),
	}
	ibTarget := &model.Inbound{
		UserId: 1, Enable: true, Remark: "node-20002", Listen: "0.0.0.0", Port: 20002,
		Protocol: model.Shadowsocks, Tag: "inbound-20002",
		Settings: fmt.Sprintf(`{"method":"2022-blake3-aes-256-gcm","password":%q,"network":"tcp,udp","clients":[]}`, srvKeyB),
	}
	for _, ib := range []*model.Inbound{ibOther, ibTarget} {
		if err := database.GetDB().Create(ib).Error; err != nil {
			t.Fatalf("seed inbound %s: %v", ib.Tag, err)
		}
	}

	clientSvc := &service.ClientService{}
	inboundSvc := &service.InboundService{}
	if _, err := clientSvc.Create(inboundSvc, &service.ClientCreatePayload{
		InboundIds: []int{ibOther.Id, ibTarget.Id},
		Client:     model.Client{Email: "alice", Password: cliKey, Enable: true},
	}); err != nil {
		t.Fatalf("create alice on node: %v", err)
	}
	if _, _, err := inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{{Email: "alice", Up: 4096, Down: 8192}}, nil); err != nil {
		t.Fatalf("seed alice traffic: %v", err)
	}

	u, _ := url.Parse(srv.URL)
	port, _ := strconv.Atoi(u.Port())
	remote := runtime.NewRemote(&model.Node{
		Id: 7, Name: "edge-node", Scheme: "http", Address: u.Hostname(), Port: port,
		BasePath: "/", ApiToken: nodeToken, Enable: true, AllowPrivateAddress: true,
	}, nil)

	// Prime tag resolution so we can assert the exact split HTTP request count below.
	if _, err := remote.ListRemoteTags(context.Background()); err != nil {
		t.Fatalf("ListRemoteTags: %v", err)
	}
	reqMu.Lock()
	reqPaths = nil
	reqMu.Unlock()
	spy.resetOps()
	(&service.XrayService{}).IsNeedRestartAndSetFalse()

	// 1) Successful remote retag on inbound-20002: single POST splitFromInbound, no restart.
	if err := remote.RetagInboundClient(context.Background(), &model.Inbound{Tag: "n7-inbound-20002"}, "alice", "alice__exit-a", "to-exit-a"); err != nil {
		t.Fatalf("RetagInboundClient: %v", err)
	}
	reqMu.Lock()
	gotPaths := append([]string(nil), reqPaths...)
	reqMu.Unlock()
	if !slices.Equal(gotPaths, []string{"POST /panel/api/accounts/splitFromInbound"}) {
		t.Fatalf("expected single POST /panel/api/accounts/splitFromInbound, got %v", gotPaths)
	}
	if (&service.XrayService{}).IsNeedRestartAndSetFalse() {
		t.Fatal("node Xray must not be marked for restart after RetagInboundClient")
	}
	ops := spy.snapshotOps()
	if len(ops) != 2 || ops[0].op != "RemoveUser" || ops[0].email != "alice" ||
		ops[1].op != "AddUser" || ops[1].email != "alice__exit-a" || ops[1].password != cliKey || ops[1].cipher != "2022-blake3-aes-256-gcm" {
		t.Fatalf("expected strict [RemoveUser(alice), AddUser(alice__exit-a)], got %+v", ops)
	}
	// Source history and other inbound attachment must remain intact on the node.
	var srcTr xray.ClientTraffic
	if err := database.GetDB().Where("email = ?", "alice").First(&srcTr).Error; err != nil || srcTr.Up != 4096 || srcTr.Down != 8192 {
		t.Fatalf("source traffic altered on node: %+v (err=%v)", srcTr, err)
	}

	// 2) Failure path: node AddUser failure rolls back node runtime & DB without restart.
	spy.mu.Lock()
	spy.failAddEmail = "alice__exit-b"
	spy.ops = nil
	spy.mu.Unlock()
	if err := remote.RetagInboundClient(context.Background(), &model.Inbound{Tag: "n7-inbound-20001"}, "alice", "alice__exit-b", "to-exit-b"); err == nil {
		t.Fatal("expected error when node AddUser fails")
	}
	if (&service.XrayService{}).IsNeedRestartAndSetFalse() {
		t.Fatal("failed RetagInboundClient must not mark node Xray for restart")
	}
	rbOps := spy.snapshotOps()
	if len(rbOps) != 3 || rbOps[0].op != "RemoveUser" || rbOps[1].op != "AddUser" || rbOps[2].op != "AddUser" || rbOps[2].email != "alice" {
		t.Fatalf("expected node rollback [RemoveUser(alice), AddUser(alice__exit-b), AddUser(alice)], got %+v", rbOps)
	}
	if _, err := clientSvc.GetRecordByEmail(nil, "alice__exit-b"); err == nil {
		t.Fatal("failed remote split left residual target record on node")
	}
	ib1After, err := inboundSvc.GetInbound(ibOther.Id)
	if err != nil {
		t.Fatalf("reload node inbound-20001: %v", err)
	}
	ib1Clients, err := service.ParseInboundSettingsClients(ib1After.Settings)
	if err != nil || len(ib1Clients) != 1 || ib1Clients[0].Email != "alice" {
		t.Fatalf("node inbound-20001 not rolled back: %+v (err=%v)", ib1Clients, err)
	}
}
