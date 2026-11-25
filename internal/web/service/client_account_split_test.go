package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/crypto/nodetoken"
	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/xray"

	_ "github.com/xtls/xray-core/app/dispatcher"
	_ "github.com/xtls/xray-core/app/log"
	_ "github.com/xtls/xray-core/app/policy"
	_ "github.com/xtls/xray-core/app/proxyman/inbound"
	_ "github.com/xtls/xray-core/app/proxyman/outbound"
	_ "github.com/xtls/xray-core/app/router"
	_ "github.com/xtls/xray-core/app/stats"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/inbound"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/proxy"
	_ "github.com/xtls/xray-core/proxy/freedom"
	"github.com/xtls/xray-core/proxy/shadowsocks_2022"
	_ "github.com/xtls/xray-core/proxy/vless/inbound"
	_ "github.com/xtls/xray-core/proxy/vless/outbound"
	_ "github.com/xtls/xray-core/transport/internet/tcp"
)

func seedVLESSInbound(t *testing.T, port int, tag string) *model.Inbound {
	t.Helper()
	ib := &model.Inbound{
		UserId:   1,
		Enable:   true,
		Remark:   tag,
		Listen:   "0.0.0.0",
		Port:     port,
		Protocol: model.VLESS,
		Tag:      tag,
		Settings: `{"decryption":"none","clients":[]}`,
	}
	if err := database.GetDB().Create(ib).Error; err != nil {
		t.Fatalf("seed vless inbound %s: %v", tag, err)
	}
	return ib
}

func TestSplitInboundClientEnforcesRemoveBeforeAddAndPreservesHistory(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	spy := &recordingLocalRuntime{}
	installRecordingRuntime(t, spy)

	// Confirm restartXrayOnClientDisable=true does not force a restart during split.
	if err := (&SettingService{}).SetRestartXrayOnClientDisable(true); err != nil {
		t.Fatalf("set restartXrayOnClientDisable: %v", err)
	}
	isNeedXrayRestart.Store(false)

	ibRelay := seedSS2022Inbound(t, 20001, "inbound-20001", testSSKeyC)
	ibExitA := seedSS2022Inbound(t, 20002, "inbound-20002", testSSKeyA)
	ibExitC := seedSS2022Inbound(t, 20004, "inbound-20004", testSSKeyB)
	ibVLESS := seedVLESSInbound(t, 20005, "inbound-20005")

	// Routing template maps inbound-20002 -> to-exit-a for landingTag auto-inference.
	tmpl := `{"routing":{"rules":[{"type":"field","inboundTag":["inbound-20002"],"outboundTag":"to-exit-a"}]}}`
	if err := (&SettingService{}).saveSetting("xrayTemplateConfig", tmpl); err != nil {
		t.Fatalf("saveSetting xrayTemplateConfig: %v", err)
	}

	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}
	xraySvc := &XrayService{}

	const sharedUUID = "11111111-2222-4333-8444-555555555555"
	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ibRelay.Id, ibExitA.Id, ibVLESS.Id},
		Client: model.Client{
			Email:    "alice",
			ID:       sharedUUID,
			Password: testClientSSKey,
			Flow:     "xtls-rprx-vision",
			Enable:   true,
		},
	}); err != nil {
		t.Fatalf("create alice: %v", err)
	}

	// Seed pre-split traffic + hourly ledger for alice.
	if _, _, err := inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{{Email: "alice", Up: 1234, Down: 5678}}, nil); err != nil {
		t.Fatalf("seed alice traffic: %v", err)
	}
	if err := FlushTrafficLedger(); err != nil {
		t.Fatalf("flush ledger: %v", err)
	}

	acc, err := accSvc.Create(ClientAccountMutation{Name: "alice"})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}

	// 20004 is not attached to alice: split must refuse rather than restoring 20004.
	if _, err := accSvc.SplitInboundClient(inboundSvc, xraySvc, ClientAccountSplitRequest{
		InboundId:   ibExitC.Id,
		SourceEmail: "alice",
		TargetEmail: "alice__exit-c",
		AccountId:   &acc.Id,
	}); err == nil {
		t.Fatal("expected error splitting a user from an inbound it is not attached to")
	}

	// Reset spy before the SS-2022 split on 20002.
	spy.mu.Lock()
	spy.ops = nil
	spy.mu.Unlock()

	res, err := accSvc.SplitInboundClient(inboundSvc, xraySvc, ClientAccountSplitRequest{
		InboundId:          ibExitA.Id,
		SourceEmail:        "alice",
		TargetEmail:        "alice__exit-a",
		AccountId:          &acc.Id,
		BindSourceAsLegacy: true,
	})
	if err != nil {
		t.Fatalf("SplitInboundClient SS-2022: %v", err)
	}
	if !res.HotApplied || res.LandingTag != "to-exit-a" {
		t.Fatalf("unexpected split result: %+v", res)
	}
	if isNeedXrayRestart.Load() {
		t.Fatal("atomic split must not mark xray for restart")
	}

	// Strictly assert RemoveUser happened BEFORE AddUser with identical SS-2022 password.
	ops := spy.snapshotOps()
	if len(ops) != 2 {
		t.Fatalf("expected exactly 2 runtime ops [RemoveUser, AddUser], got %+v", ops)
	}
	if ops[0].op != "RemoveUser" || ops[0].email != "alice" || ops[0].tag != "inbound-20002" {
		t.Fatalf("op[0] = %+v, want RemoveUser(alice) on inbound-20002", ops[0])
	}
	if ops[1].op != "AddUser" || ops[1].email != "alice__exit-a" || ops[1].password != testClientSSKey || ops[1].cipher != "2022-blake3-aes-256-gcm" {
		t.Fatalf("op[1] = %+v, want AddUser(alice__exit-a) preserving SS-2022 password & cipher", ops[1])
	}

	// Verify source email keeps its 20001 link, pre-split traffic, and legacy binding.
	srcRec, err := clientSvc.GetRecordByEmail(nil, "alice")
	if err != nil {
		t.Fatalf("reload alice: %v", err)
	}
	if srcRec.AccountID == nil || *srcRec.AccountID != acc.Id || srcRec.LandingTag != "legacy" {
		t.Fatalf("expected source bound as legacy, got %+v", srcRec)
	}
	srcInbounds, _ := clientSvc.GetInboundIdsForRecord(srcRec.Id)
	if !slices.Contains(srcInbounds, ibRelay.Id) || slices.Contains(srcInbounds, ibExitA.Id) {
		t.Fatalf("alice inbounds = %v, want 20001 kept and 20002 detached", srcInbounds)
	}
	var srcTr xray.ClientTraffic
	if err := database.GetDB().Where("email = ?", "alice").First(&srcTr).Error; err != nil || srcTr.Up != 1234 || srcTr.Down != 5678 {
		t.Fatalf("source pre-split traffic altered: %+v (err=%v)", srcTr, err)
	}

	// Now split VLESS inbound preserving exact UUID and flow.
	spy.mu.Lock()
	spy.ops = nil
	spy.mu.Unlock()
	if _, err := accSvc.SplitInboundClient(inboundSvc, xraySvc, ClientAccountSplitRequest{
		InboundId:   ibVLESS.Id,
		SourceEmail: "alice",
		TargetEmail: "alice__vless-exit-a",
		AccountId:   &acc.Id,
		LandingTag:  "to-exit-a",
	}); err != nil {
		t.Fatalf("SplitInboundClient VLESS: %v", err)
	}
	vlOps := spy.snapshotOps()
	if len(vlOps) != 2 || vlOps[0].op != "RemoveUser" || vlOps[1].op != "AddUser" || vlOps[1].uuid != sharedUUID {
		t.Fatalf("VLESS split ops = %+v, want RemoveUser->AddUser preserving uuid", vlOps)
	}
}

func TestSplitInboundClientRollsBackDBAndRuntimeOnAddUserFailure(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	spy := &recordingLocalRuntime{failAddEmail: "alice__exit-b"}
	installRecordingRuntime(t, spy)

	ibExitB := seedSS2022Inbound(t, 20003, "inbound-20003", testSSKeyB)
	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}
	xraySvc := &XrayService{}

	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ibExitB.Id},
		Client:     model.Client{Email: "alice", Password: testClientSSKey, Enable: true},
	}); err != nil {
		t.Fatalf("create alice: %v", err)
	}

	spy.mu.Lock()
	spy.ops = nil
	spy.mu.Unlock()

	_, err := accSvc.SplitInboundClient(inboundSvc, xraySvc, ClientAccountSplitRequest{
		InboundId:   ibExitB.Id,
		SourceEmail: "alice",
		TargetEmail: "alice__exit-b",
		LandingTag:  "to-exit-b",
	})
	if err == nil {
		t.Fatal("expected split error when runtime AddUser fails")
	}

	// Runtime must have rolled back by re-adding alice after RemoveUser + failed AddUser.
	ops := spy.snapshotOps()
	if len(ops) != 3 || ops[0].op != "RemoveUser" || ops[1].op != "AddUser" || ops[2].op != "AddUser" || ops[2].email != "alice" {
		t.Fatalf("expected [RemoveUser(alice), AddUser(alice__exit-b), rollback AddUser(alice)], got %+v", ops)
	}

	// DB must be completely rolled back: alice back on inbound, alice__exit-b gone.
	if _, err := clientSvc.GetRecordByEmail(nil, "alice__exit-b"); err == nil {
		t.Fatal("target client record was not rolled back")
	}
	ibAfter, err := inboundSvc.GetInbound(ibExitB.Id)
	if err != nil {
		t.Fatalf("reload inbound: %v", err)
	}
	clientsAfter, err := ParseInboundSettingsClients(ibAfter.Settings)
	if err != nil || len(clientsAfter) != 1 || clientsAfter[0].Email != "alice" {
		t.Fatalf("inbound settings not rolled back: %+v (err=%v)", clientsAfter, err)
	}
}

func TestSplitInboundClientRollsBackExistingTargetOnAddUserFailure(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "existing-target.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	spy := &recordingLocalRuntime{failAddEmail: "alice__exit-b"}
	installRecordingRuntime(t, spy)

	ibOther := seedSS2022Inbound(t, 20001, "inbound-20001", testSSKeyA)
	ibExitB := seedSS2022Inbound(t, 20003, "inbound-20003", testSSKeyB)
	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}

	// Target already exists on ibOther with its own quota, expiry, and standalone account state.
	origExpiry := time.Now().Add(48 * time.Hour).UnixMilli()
	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ibOther.Id},
		Client: model.Client{
			Email:      "alice__exit-b",
			Password:   testClientSSKey,
			Enable:     true,
			TotalGB:    8192,
			ExpiryTime: origExpiry,
			Reset:      14,
		},
	}); err != nil {
		t.Fatalf("create existing target: %v", err)
	}
	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ibExitB.Id},
		Client:     model.Client{Email: "alice", Password: testClientSSKey, Enable: true},
	}); err != nil {
		t.Fatalf("create source alice: %v", err)
	}
	acc, err := accSvc.Create(ClientAccountMutation{Name: "alice"})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}

	_, err = accSvc.SplitInboundClient(inboundSvc, &XrayService{}, ClientAccountSplitRequest{
		InboundId:   ibExitB.Id,
		SourceEmail: "alice",
		TargetEmail: "alice__exit-b",
		AccountId:   &acc.Id,
		LandingTag:  "to-exit-b",
	})
	if err == nil {
		t.Fatal("expected split error when runtime AddUser fails on existing target")
	}

	recAfter, err := clientSvc.GetRecordByEmail(nil, "alice__exit-b")
	if err != nil {
		t.Fatalf("existing target record must survive rollback: %v", err)
	}
	if recAfter.AccountID != nil || recAfter.LandingTag != "" {
		t.Fatalf("existing target metadata not restored: accountId=%v landingTag=%q", recAfter.AccountID, recAfter.LandingTag)
	}
	var trAfter xray.ClientTraffic
	if err := database.GetDB().Where("email = ?", "alice__exit-b").First(&trAfter).Error; err != nil {
		t.Fatalf("load existing target traffic: %v", err)
	}
	if trAfter.InboundId != ibOther.Id || trAfter.Total != 8192 || trAfter.ExpiryTime != origExpiry || trAfter.Reset != 14 {
		t.Fatalf("existing target traffic metadata not restored: %+v", trAfter)
	}
}

type recordingRemoteRetagger struct {
	recordingLocalRuntime
	retagCalls  [][4]string
	deleteCalls []string
	addCalls    []string
	failRetag   error
}

func (r *recordingRemoteRetagger) DeleteUser(_ context.Context, _ *model.Inbound, email string) error {
	r.mu.Lock()
	r.deleteCalls = append(r.deleteCalls, email)
	r.mu.Unlock()
	return nil
}

func (r *recordingRemoteRetagger) AddClient(_ context.Context, _ *model.Inbound, c model.Client) error {
	r.mu.Lock()
	r.addCalls = append(r.addCalls, c.Email)
	r.mu.Unlock()
	return nil
}

func (r *recordingRemoteRetagger) RetagInboundClient(_ context.Context, ib *model.Inbound, sourceEmail, targetEmail, landingTag string) error {
	r.mu.Lock()
	r.retagCalls = append(r.retagCalls, [4]string{ib.Tag, sourceEmail, targetEmail, landingTag})
	err := r.failRetag
	r.mu.Unlock()
	return err
}

func TestSplitInboundClientRemoteNodeUsesAtomicRetagRPCAndRollsBackOnError(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "remote-split.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	if err := (&SettingService{}).SetRestartXrayOnClientDisable(true); err != nil {
		t.Fatalf("SetRestartXrayOnClientDisable: %v", err)
	}
	isNeedXrayRestart.Store(false)

	node := &model.Node{Id: 9, Name: "edge-9", Address: "198.51.100.9", Port: 2053, ApiToken: "tok", Guid: "edge-9-guid", Enable: true}
	if err := database.GetDB().Create(node).Error; err != nil {
		t.Fatalf("seed node: %v", err)
	}
	spy := &recordingRemoteRetagger{}
	prev := runtime.GetManager()
	mgr := runtime.NewManager(runtime.LocalDeps{})
	mgr.SetRuntimeOverride(node.Id, spy)
	runtime.SetManager(mgr)
	t.Cleanup(func() {
		mgr.SetRuntimeOverride(node.Id, nil)
		runtime.SetManager(prev)
	})

	nodeID := node.Id
	ibNode := &model.Inbound{
		UserId: 1, Enable: true, Remark: "n9-ss", Listen: "0.0.0.0", Port: 20022,
		Protocol: model.Shadowsocks, Tag: "n9-inbound-20022", NodeID: &nodeID,
		Settings: `{"method":"2022-blake3-aes-256-gcm","password":"` + testSSKeyA + `","network":"tcp,udp","clients":[]}`,
	}
	if err := database.GetDB().Create(ibNode).Error; err != nil {
		t.Fatalf("seed node inbound: %v", err)
	}

	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}
	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ibNode.Id},
		Client:     model.Client{Email: "alice", Password: testClientSSKey, Enable: true},
	}); err != nil {
		t.Fatalf("create alice on node inbound: %v", err)
	}

	// Failure path first: RetagInboundClient error must roll back master DB without calling DeleteUser/AddClient.
	spy.failRetag = io.ErrUnexpectedEOF
	if _, err := accSvc.SplitInboundClient(inboundSvc, &XrayService{}, ClientAccountSplitRequest{
		InboundId:   ibNode.Id,
		SourceEmail: "alice",
		TargetEmail: "alice__exit-a",
		LandingTag:  "to-exit-a",
	}); err == nil {
		t.Fatal("expected error when remote RetagInboundClient fails")
	}
	if _, err := clientSvc.GetRecordByEmail(nil, "alice__exit-a"); err == nil {
		t.Fatal("master target record was not rolled back on remote retag error")
	}

	// Success path: exactly one RetagInboundClient call, zero DeleteUser/AddClient, zero restart flag.
	spy.failRetag = nil
	spy.retagCalls = nil
	spy.deleteCalls = nil
	spy.addCalls = nil
	res, err := accSvc.SplitInboundClient(inboundSvc, &XrayService{}, ClientAccountSplitRequest{
		InboundId:   ibNode.Id,
		SourceEmail: "alice",
		TargetEmail: "alice__exit-a",
		LandingTag:  "to-exit-a",
	})
	if err != nil {
		t.Fatalf("SplitInboundClient remote success: %v", err)
	}
	if !res.HotApplied {
		t.Fatalf("expected HotApplied=true, got %+v", res)
	}
	if isNeedXrayRestart.Load() {
		t.Fatal("remote atomic split must not mark master xray for restart")
	}
	if len(spy.deleteCalls) != 0 || len(spy.addCalls) != 0 {
		t.Fatalf("remote split must not call DeleteUser/AddClient, got delete=%v add=%v", spy.deleteCalls, spy.addCalls)
	}
	if len(spy.retagCalls) != 1 || spy.retagCalls[0] != [4]string{"n9-inbound-20022", "alice", "alice__exit-a", "to-exit-a"} {
		t.Fatalf("retagCalls = %+v, want single atomic RetagInboundClient", spy.retagCalls)
	}
}

func TestSplitInboundClientWorksWithEncryptedInboundSettings(t *testing.T) {
	enableTestInboundEncryption(t)

	dbtest.InitDB(t, filepath.Join(t.TempDir(), "enc.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	installRecordingRuntime(t, &recordingLocalRuntime{})

	ibExitA := seedSS2022Inbound(t, 20002, "inbound-20002", testSSKeyA)
	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}

	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ibExitA.Id},
		Client:     model.Client{Email: "alice", Password: testClientSSKey, Enable: true},
	}); err != nil {
		t.Fatalf("create encrypted alice: %v", err)
	}
	if _, err := accSvc.SplitInboundClient(inboundSvc, &XrayService{}, ClientAccountSplitRequest{
		InboundId:   ibExitA.Id,
		SourceEmail: "alice",
		TargetEmail: "alice__exit-a",
		LandingTag:  "to-exit-a",
	}); err != nil {
		t.Fatalf("SplitInboundClient on encrypted DB: %v", err)
	}

	// Raw DB column must stay ciphertext while GORM read returns plaintext with targetEmail.
	var rawSettings string
	if err := database.GetDB().Raw("SELECT settings FROM inbounds WHERE id = ?", ibExitA.Id).Scan(&rawSettings).Error; err != nil {
		t.Fatalf("query raw settings: %v", err)
	}
	if !nodetoken.IsEncrypted(rawSettings) || strings.Contains(rawSettings, testClientSSKey) {
		t.Fatalf("expected encrypted settings column without plaintext key, got prefix %q", rawSettings[:min(12, len(rawSettings))])
	}
	ibAfter, err := inboundSvc.GetInbound(ibExitA.Id)
	if err != nil {
		t.Fatalf("GetInbound decrypted: %v", err)
	}
	clients, err := ParseInboundSettingsClients(ibAfter.Settings)
	if err != nil || len(clients) != 1 || clients[0].Email != "alice__exit-a" || clients[0].Password != testClientSSKey {
		t.Fatalf("decrypted clients mismatch after split: %+v (err=%v)", clients, err)
	}
}

func TestSplitInboundClientLiveXraySS2022HotSwapAndReverseOrderGuard(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "live.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)

	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen echo: %v", err)
	}
	t.Cleanup(func() { _ = echoLn.Close() })
	go func() {
		for {
			c, err := echoLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()
	echoPort := echoLn.Addr().(*net.TCPAddr).Port

	srvLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("alloc port: %v", err)
	}
	ssPort := srvLn.Addr().(*net.TCPAddr).Port
	_ = srvLn.Close()

	startCore := func(cfgMap map[string]any) *core.Instance {
		b, _ := json.Marshal(cfgMap)
		var c conf.Config
		if err := json.Unmarshal(b, &c); err != nil {
			t.Fatalf("unmarshal xray cfg: %v", err)
		}
		pb, err := c.Build()
		if err != nil {
			t.Fatalf("build xray cfg: %v", err)
		}
		inst, err := core.New(pb)
		if err != nil {
			t.Fatalf("core.New: %v", err)
		}
		if err := inst.Start(); err != nil {
			t.Fatalf("core.Start: %v", err)
		}
		t.Cleanup(func() { _ = inst.Close() })
		return inst
	}

	server := startCore(map[string]any{
		"log":   map[string]any{"loglevel": "warning"},
		"stats": map[string]any{},
		"policy": map[string]any{
			"levels": map[string]any{"0": map[string]any{"statsUserUplink": true, "statsUserDownlink": true}},
		},
		"inbounds": []any{
			map[string]any{
				"tag":      "inbound-20002",
				"listen":   "127.0.0.1",
				"port":     ssPort,
				"protocol": "shadowsocks",
				"settings": map[string]any{
					"method":   "2022-blake3-aes-256-gcm",
					"password": testSSKeyA,
					"network":  "tcp",
					"clients": []any{
						map[string]any{"email": "alice", "password": testClientSSKey, "level": 0},
					},
				},
			},
		},
		"outbounds": []any{
			map[string]any{"tag": "direct", "protocol": "freedom", "settings": map[string]any{"finalRules": []any{map[string]any{"action": "allow"}}}},
		},
	})

	ibMgr := server.GetFeature(inbound.ManagerType()).(inbound.Manager)
	h, err := ibMgr.GetHandler(context.Background(), "inbound-20002")
	if err != nil {
		t.Fatalf("GetHandler: %v", err)
	}
	userMgr := h.(proxy.GetInbound).GetInbound().(proxy.UserManager)

	// Wire SplitInboundClient's runtime calls directly to the real in-process Xray UserManager.
	liveRt := &recordingLocalRuntime{
		onRemove: func(_ *model.Inbound, email string) error {
			return userMgr.RemoveUser(context.Background(), email)
		},
		onAdd: func(_ *model.Inbound, userMap map[string]any) error {
			mu, err := (&protocol.User{
				Email:   userMap["email"].(string),
				Account: serial.ToTypedMessage(&shadowsocks_2022.Account{Key: userMap["password"].(string)}),
			}).ToMemoryUser()
			if err != nil {
				return err
			}
			return userMgr.AddUser(context.Background(), mu)
		},
	}
	installRecordingRuntime(t, liveRt)

	ibExitA := seedSS2022Inbound(t, ssPort, "inbound-20002", testSSKeyA)
	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}
	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ibExitA.Id},
		Client:     model.Client{Email: "alice", Password: testClientSSKey, Enable: true},
	}); err != nil {
		t.Fatalf("seed alice: %v", err)
	}

	if _, err := accSvc.SplitInboundClient(inboundSvc, &XrayService{}, ClientAccountSplitRequest{
		InboundId:   ibExitA.Id,
		SourceEmail: "alice",
		TargetEmail: "alice__exit-a",
		LandingTag:  "to-exit-a",
	}); err != nil {
		t.Fatalf("SplitInboundClient live: %v", err)
	}

	clientCore := startCore(map[string]any{
		"log": map[string]any{"loglevel": "warning"},
		"outbounds": []any{
			map[string]any{
				"tag":      "proxy",
				"protocol": "shadowsocks",
				"settings": map[string]any{
					"servers": []any{
						map[string]any{
							"address":  "127.0.0.1",
							"port":     ssPort,
							"method":   "2022-blake3-aes-256-gcm",
							"password": testSSKeyA + ":" + testClientSSKey,
						},
					},
				},
			},
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := core.Dial(ctx, clientCore, xnet.TCPDestination(xnet.ParseAddress("127.0.0.1"), xnet.Port(echoPort)))
	if err != nil {
		t.Fatalf("dial after split: %v", err)
	}
	payload := bytes.Repeat([]byte("X"), 4096)
	_, _ = conn.Write(payload)
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("echo after split: %v", err)
	}
	_ = conn.Close()
	time.Sleep(100 * time.Millisecond)

	statsMgr := server.GetFeature(stats.ManagerType()).(stats.Manager)
	c := statsMgr.GetCounter("user>>>alice__exit-a>>>traffic>>>uplink")
	if c == nil || c.Value() != 4096 {
		t.Fatalf("expected user>>>alice__exit-a>>>traffic>>>uplink=4096, got %v", c)
	}

	// Regression guard: prove reversed order (AddUser before RemoveUser) breaks auth.
	brokenUser, _ := (&protocol.User{
		Email:   "alice__reversed",
		Account: serial.ToTypedMessage(&shadowsocks_2022.Account{Key: testClientSSKey}),
	}).ToMemoryUser()
	if err := userMgr.AddUser(context.Background(), brokenUser); err != nil {
		t.Fatalf("reverse AddUser: %v", err)
	}
	if err := userMgr.RemoveUser(context.Background(), "alice__exit-a"); err != nil {
		t.Fatalf("reverse RemoveUser: %v", err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	c2, err := core.Dial(ctx2, clientCore, xnet.TCPDestination(xnet.ParseAddress("127.0.0.1"), xnet.Port(echoPort)))
	if err == nil {
		_, _ = c2.Write([]byte("ping"))
		_ = c2.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
		buf := make([]byte, 4)
		_, rErr := io.ReadFull(c2, buf)
		_ = c2.Close()
		if rErr == nil {
			t.Fatal("reversed AddUser->RemoveUser unexpectedly succeeded")
		}
	}
}

func TestSplitInboundClientRejectsReusingDeletedEmailWithTrafficHistory(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	StartTrafficWriter()
	t.Cleanup(StopTrafficWriter)
	spy := &recordingLocalRuntime{}
	installRecordingRuntime(t, spy)

	ibExitB := seedSS2022Inbound(t, 20012, "inbound-20012", testSSKeyA)
	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}
	xraySvc := &XrayService{}

	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ibExitB.Id},
		Client: model.Client{
			Email:    "alice",
			Password: testClientSSKey,
			Enable:   true,
		},
	}); err != nil {
		t.Fatalf("create alice: %v", err)
	}
	acc, err := accSvc.Create(ClientAccountMutation{Name: "alice"})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}

	// Seed orphaned hourly traffic for a deleted target email not present in clients.
	h := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC).Unix()
	if err := database.GetDB().Create(&model.TrafficHourly{
		HourBucket: h, NodeId: 0, Email: "alice__exit-b", Up: 40, Down: 60,
	}).Error; err != nil {
		t.Fatalf("seed orphaned hourly: %v", err)
	}

	if _, err := accSvc.SplitInboundClient(inboundSvc, xraySvc, ClientAccountSplitRequest{
		InboundId:   ibExitB.Id,
		SourceEmail: "alice",
		TargetEmail: "alice__exit-b",
		AccountId:   &acc.Id,
		LandingTag:  "to-exit-b",
	}); !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
		t.Fatalf("SplitInboundClient(deleted target with hourly history) err = %v, want ErrLandingTagReassignmentWithHistory", err)
	}

	var cnt int64
	if err := database.GetDB().Model(&model.ClientRecord{}).Where("email = ?", "alice__exit-b").Count(&cnt).Error; err != nil {
		t.Fatal(err)
	}
	if cnt != 0 {
		t.Fatalf("deleted target email was unexpectedly recreated: count=%d", cnt)
	}

	// Also verify a deleted target with only an unflushed pending delta racing with FlushTrafficLedger is rejected.
	RecordTrafficDelta(time.Date(2026, 11, 20, 11, 0, 0, 0, time.UTC), 0, "alice__pending-b", "", 50, 50)
	var wg sync.WaitGroup
	var splitErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = FlushTrafficLedger()
	}()
	go func() {
		defer wg.Done()
		_, splitErr = accSvc.SplitInboundClient(inboundSvc, xraySvc, ClientAccountSplitRequest{
			InboundId:   ibExitB.Id,
			SourceEmail: "alice",
			TargetEmail: "alice__pending-b",
			AccountId:   &acc.Id,
			LandingTag:  "to-exit-b",
		})
	}()
	wg.Wait()
	if !errors.Is(splitErr, ErrLandingTagReassignmentWithHistory) {
		t.Fatalf("SplitInboundClient(deleted target with pending delta) err = %v, want ErrLandingTagReassignmentWithHistory", splitErr)
	}

	// Also verify splitting onto a deleted target with residual history into an account
	// with empty LandingTag (legacy attribution) is rejected.
	if _, err := accSvc.SplitInboundClient(inboundSvc, xraySvc, ClientAccountSplitRequest{
		InboundId:   ibExitB.Id,
		SourceEmail: "alice",
		TargetEmail: "alice__exit-b",
		AccountId:   &acc.Id,
		LandingTag:  "",
	}); !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
		t.Fatalf("SplitInboundClient(deleted target with hourly history and empty LandingTag) err = %v, want ErrLandingTagReassignmentWithHistory", err)
	}
}
