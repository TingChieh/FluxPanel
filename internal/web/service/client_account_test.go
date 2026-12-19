package service

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

type recordingRuntimeOp struct {
	op       string
	tag      string
	email    string
	password string
	uuid     string
	cipher   string
}

type recordingLocalRuntime struct {
	runtime.DisabledLifecycle
	mu           sync.Mutex
	ops          []recordingRuntimeOp
	failAddEmail string
	failRemEmail string
	onAdd        func(ib *model.Inbound, userMap map[string]any) error
	onRemove     func(ib *model.Inbound, email string) error
}

func (r *recordingLocalRuntime) Name() string { return "test-local" }

func (r *recordingLocalRuntime) AddInbound(context.Context, *model.Inbound) error { return nil }

func (r *recordingLocalRuntime) DelInbound(context.Context, *model.Inbound) error { return nil }

func (r *recordingLocalRuntime) UpdateInbound(context.Context, *model.Inbound, *model.Inbound) error {
	return nil
}

func (r *recordingLocalRuntime) UpdateUser(context.Context, *model.Inbound, string, model.Client) error {
	return nil
}

func (r *recordingLocalRuntime) DeleteUser(context.Context, *model.Inbound, string) error { return nil }

func (r *recordingLocalRuntime) AddClient(context.Context, *model.Inbound, model.Client) error {
	return nil
}

func (r *recordingLocalRuntime) DeleteClient(context.Context, string) error { return nil }

func (r *recordingLocalRuntime) RestartXray(context.Context) error { return nil }

func (r *recordingLocalRuntime) ResetClientTraffic(context.Context, *model.Inbound, string) error {
	return nil
}

func (r *recordingLocalRuntime) ResetInboundTraffic(context.Context, *model.Inbound) error {
	return nil
}
func (r *recordingLocalRuntime) ResetAllTraffics(context.Context) error { return nil }

func (r *recordingLocalRuntime) AddUser(_ context.Context, ib *model.Inbound, userMap map[string]any) error {
	email, _ := userMap["email"].(string)
	pwd, _ := userMap["password"].(string)
	uid, _ := userMap["id"].(string)
	cipher, _ := userMap["cipher"].(string)
	r.mu.Lock()
	r.ops = append(r.ops, recordingRuntimeOp{
		op:       "AddUser",
		tag:      ib.Tag,
		email:    email,
		password: pwd,
		uuid:     uid,
		cipher:   cipher,
	})
	fail := r.failAddEmail != "" && r.failAddEmail == email
	cb := r.onAdd
	r.mu.Unlock()
	if fail {
		return fmt.Errorf("injected AddUser failure for %s", email)
	}
	if cb != nil {
		return cb(ib, userMap)
	}
	return nil
}

func (r *recordingLocalRuntime) RemoveUser(_ context.Context, ib *model.Inbound, email string) error {
	r.mu.Lock()
	r.ops = append(r.ops, recordingRuntimeOp{
		op:    "RemoveUser",
		tag:   ib.Tag,
		email: email,
	})
	fail := r.failRemEmail != "" && r.failRemEmail == email
	cb := r.onRemove
	r.mu.Unlock()
	if fail {
		return fmt.Errorf("injected RemoveUser failure for %s", email)
	}
	if cb != nil {
		return cb(ib, email)
	}
	return nil
}

func (r *recordingLocalRuntime) snapshotOps() []recordingRuntimeOp {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]recordingRuntimeOp, len(r.ops))
	copy(out, r.ops)
	return out
}

func installRecordingRuntime(t *testing.T, rt *recordingLocalRuntime) {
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

func seedSS2022Inbound(t *testing.T, port int, tag, serverKey string) *model.Inbound {
	t.Helper()
	ib := &model.Inbound{
		UserId:   1,
		Enable:   true,
		Remark:   tag,
		Listen:   "0.0.0.0",
		Port:     port,
		Protocol: model.Shadowsocks,
		Tag:      tag,
		Settings: fmt.Sprintf(`{"method":"2022-blake3-aes-256-gcm","password":%q,"network":"tcp,udp","clients":[]}`, serverKey),
	}
	if err := database.GetDB().Create(ib).Error; err != nil {
		t.Fatalf("seed ss inbound %s: %v", tag, err)
	}
	return ib
}

const (
	testSSKeyA      = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZTE="
	testSSKeyB      = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZTI="
	testSSKeyC      = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZTM="
	testClientSSKey = "YWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXowMTIzNDU="
)

func TestAccountCRUDAndBindRespectsCurrentInbounds(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	spy := &recordingLocalRuntime{}
	installRecordingRuntime(t, spy)

	ibExitA := seedSS2022Inbound(t, 20002, "inbound-20002", testSSKeyA)
	ibExitB := seedSS2022Inbound(t, 20003, "inbound-20003", testSSKeyB)
	ibExitC := seedSS2022Inbound(t, 20004, "inbound-20004", testSSKeyC)

	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}

	// Child 1 attached only to 20002, Child 2 attached only to 20003 (20004 detached).
	for _, spec := range []struct {
		email string
		ibID  int
	}{
		{"alice__exit-a", ibExitA.Id},
		{"alice__exit-b", ibExitB.Id},
	} {
		if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
			InboundIds: []int{spec.ibID},
			Client: model.Client{
				Email:    spec.email,
				Password: testClientSSKey,
				Enable:   true,
			},
		}); err != nil {
			t.Fatalf("create %s: %v", spec.email, err)
		}
	}

	acc, err := accSvc.Create(ClientAccountMutation{Name: "alice", TotalGB: 5000})
	if err != nil {
		t.Fatalf("Create account: %v", err)
	}
	if _, err := accSvc.Create(ClientAccountMutation{Name: "ALICE"}); err == nil {
		t.Fatal("expected duplicate case-insensitive account name error")
	}

	n, _, err := accSvc.BindClients(inboundSvc, clientSvc, acc.Id, ClientAccountBindRequest{
		Emails: []string{"alice__exit-a", "alice__exit-b"},
		LandingByEmail: map[string]string{
			"alice__exit-a": "to-exit-a",
			"alice__exit-b": "to-exit-b",
		},
	})
	if err != nil || n != 2 {
		t.Fatalf("BindClients = (%d, %v), want (2, nil)", n, err)
	}

	// Verify 20004 was never touched by BindClients.
	var legendLinks int64
	if err := database.GetDB().Model(&model.ClientInbound{}).Where("inbound_id = ?", ibExitC.Id).Count(&legendLinks).Error; err != nil {
		t.Fatalf("count 20004 links: %v", err)
	}
	if legendLinks != 0 {
		t.Fatalf("20004 gained %d links during bind; must stay detached", legendLinks)
	}

	// Another account cannot hijack an already-bound client.
	acc2, err := accSvc.Create(ClientAccountMutation{Name: "bob"})
	if err != nil {
		t.Fatalf("create bob account: %v", err)
	}
	if _, _, err := accSvc.BindClients(inboundSvc, clientSvc, acc2.Id, ClientAccountBindRequest{Emails: []string{"alice__exit-a"}}); err == nil {
		t.Fatal("expected error binding client already owned by another account")
	}

	// Delete with deleteChildren=false unbinds and preserves standalone clients.
	affected, _, err := accSvc.Delete(inboundSvc, clientSvc, acc.Id, false, false)
	if err != nil || affected != 2 {
		t.Fatalf("Delete(unbind) = (%d, %v), want (2, nil)", affected, err)
	}
	rec, err := clientSvc.GetRecordByEmail(nil, "alice__exit-a")
	if err != nil {
		t.Fatalf("client must survive Delete(deleteChildren=false): %v", err)
	}
	if rec.AccountID != nil {
		t.Fatalf("expected AccountID=nil after unbind delete, got %v", *rec.AccountID)
	}

	// Binding an enabled child to a disabled parent must immediately disable that child.
	disabledFlag := false
	disabledAcc, err := accSvc.Create(ClientAccountMutation{Name: "disabled-parent", Enable: &disabledFlag})
	if err != nil {
		t.Fatalf("create disabled account: %v", err)
	}
	spy.mu.Lock()
	spy.ops = nil
	spy.mu.Unlock()
	if _, _, err := accSvc.BindClients(inboundSvc, clientSvc, disabledAcc.Id, ClientAccountBindRequest{Emails: []string{"alice__exit-b"}}); err != nil {
		t.Fatalf("bind to disabled parent: %v", err)
	}
	bRec, err := clientSvc.GetRecordByEmail(nil, "alice__exit-b")
	if err != nil || bRec.Enable {
		t.Fatalf("expected child disabled when bound to disabled parent, got %+v (err=%v)", bRec, err)
	}
	var removedOnBind bool
	for _, op := range spy.snapshotOps() {
		if op.op == "RemoveUser" && op.email == "alice__exit-b" {
			removedOnBind = true
		}
	}
	if !removedOnBind {
		t.Fatalf("expected runtime RemoveUser when binding active child to disabled parent, ops=%+v", spy.snapshotOps())
	}

	// Re-bind to acc2 and Delete(deleteChildren=true) cascade-deletes children.
	if _, _, err := accSvc.BindClients(inboundSvc, clientSvc, acc2.Id, ClientAccountBindRequest{Emails: []string{"alice__exit-a"}}); err != nil {
		t.Fatalf("rebind to acc2: %v", err)
	}
	affected, _, err = accSvc.Delete(inboundSvc, clientSvc, acc2.Id, true, false)
	if err != nil || affected != 1 {
		t.Fatalf("Delete(cascade) = (%d, %v), want (1, nil)", affected, err)
	}
	if _, err := clientSvc.GetRecordByEmail(nil, "alice__exit-a"); err == nil {
		t.Fatal("expected child to be cascade-deleted")
	}
}

func TestAccountSharedQuotaAndGlobalTrafficMaxDisablesAllChildren(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	spy := &recordingLocalRuntime{}
	installRecordingRuntime(t, spy)

	ib1 := seedSS2022Inbound(t, 20002, "inbound-20002", testSSKeyA)
	ib2 := seedSS2022Inbound(t, 20003, "inbound-20003", testSSKeyB)

	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}

	// Standalone client must keep exact independent behavior.
	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ib1.Id},
		Client:     model.Client{Email: "solo", Password: testSSKeyC, TotalGB: 500, Enable: true},
	}); err != nil {
		t.Fatalf("create solo: %v", err)
	}

	for _, c := range []struct {
		email  string
		ibID   int
		enable bool
	}{
		{"alice__exit-a", ib1.Id, true},
		{"alice__exit-b", ib2.Id, true},
		{"alice__disabled", ib2.Id, false},
	} {
		if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
			InboundIds: []int{c.ibID},
			Client:     model.Client{Email: c.email, Password: testClientSSKey, Enable: c.enable},
		}); err != nil {
			t.Fatalf("create %s: %v", c.email, err)
		}
	}

	acc, err := accSvc.Create(ClientAccountMutation{Name: "alice", TotalGB: 1000})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	if _, _, err := accSvc.BindClients(inboundSvc, clientSvc, acc.Id, ClientAccountBindRequest{
		Emails: []string{"alice__exit-a", "alice__exit-b", "alice__disabled"},
	}); err != nil {
		t.Fatalf("bind: %v", err)
	}

	// Disabled child carries 300B; total 300 + 200 + 200 = 700 < 1000 stays active.
	if err := database.GetDB().Model(&xray.ClientTraffic{}).
		Where("email = ?", "alice__disabled").
		Updates(map[string]any{"up": 300, "down": 0}).Error; err != nil {
		t.Fatalf("seed disabled child traffic: %v", err)
	}
	_, disabled, err := inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{
		{Email: "alice__exit-a", Up: 200, Down: 0},
		{Email: "alice__exit-b", Up: 200, Down: 0},
		{Email: "solo", Up: 100, Down: 100},
	}, nil)
	if err != nil {
		t.Fatalf("AddTraffic below quota: %v", err)
	}
	if disabled {
		t.Fatal("account below 1000B shared quota must not trip")
	}

	// Global MAX on exit-a (500) + disabled (300) + exit-b (200) = 1000 trips shared quota.
	if err := inboundSvc.AcceptGlobalTraffic("master-remote", []*xray.ClientTraffic{
		{Email: "alice__exit-a", Up: 500, Down: 0},
	}); err != nil {
		t.Fatalf("AcceptGlobalTraffic: %v", err)
	}
	_, disabled, err = inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{
		{Email: "alice__exit-b", Up: 1, Down: 0},
	}, nil)
	if err != nil {
		t.Fatalf("AddTraffic tripping quota: %v", err)
	}
	if !disabled {
		t.Fatal("expected shared quota (including disabled child + global MAX) to disable all account children")
	}

	for _, email := range []string{"alice__exit-a", "alice__exit-b"} {
		rec, err := clientSvc.GetRecordByEmail(nil, email)
		if err != nil || rec.Enable {
			t.Fatalf("%s: expected ClientRecord.Enable=false, got %v (err=%v)", email, rec, err)
		}
		var tr xray.ClientTraffic
		if err := database.GetDB().Where("email = ?", email).First(&tr).Error; err != nil || tr.Enable {
			t.Fatalf("%s: expected ClientTraffic.Enable=false, got %+v (err=%v)", email, tr, err)
		}
	}
	// Editing a depleted account without lifting quota above usage must not re-enable disabled children.
	enableTrue := true
	if _, _, err := accSvc.Update(inboundSvc, clientSvc, acc.Id, ClientAccountMutation{
		Name:    "alice",
		Enable:  &enableTrue,
		TotalGB: 1000,
		Comment: "still-depleted",
	}); err != nil {
		t.Fatalf("Update depleted account: %v", err)
	}
	if rec, _ := clientSvc.GetRecordByEmail(nil, "alice__exit-a"); rec.Enable {
		t.Fatal("updating a still-depleted account must not re-enable depleted children")
	}
	// Standalone client remained enabled because its own total is 200 < 500.
	soloRec, err := clientSvc.GetRecordByEmail(nil, "solo")
	if err != nil || !soloRec.Enable {
		t.Fatalf("standalone client must remain enabled, got %+v (err=%v)", soloRec, err)
	}

	var removed []string
	for _, op := range spy.snapshotOps() {
		if op.op == "RemoveUser" {
			removed = append(removed, op.email)
		}
	}
	for _, want := range []string{"alice__exit-a", "alice__exit-b"} {
		if !slices.Contains(removed, want) {
			t.Fatalf("expected runtime RemoveUser for %s, got ops=%+v", want, removed)
		}
	}
}

func TestAccountDelayedExpiryActivationAutoRenewAndManualReset(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	spy := &recordingLocalRuntime{}
	installRecordingRuntime(t, spy)

	ib1 := seedSS2022Inbound(t, 20002, "inbound-20002", testSSKeyA)
	ib2 := seedSS2022Inbound(t, 20003, "inbound-20003", testSSKeyB)

	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}

	// Give child its own past expiry + reset=1 to prove child skips single-row auto-renew.
	past := time.Now().Add(-2 * time.Hour).UnixMilli()
	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ib1.Id},
		Client:     model.Client{Email: "bob__exit-a", Password: testClientSSKey, Enable: true, ExpiryTime: past, Reset: 1},
	}); err != nil {
		t.Fatalf("create child1: %v", err)
	}
	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ib2.Id},
		Client:     model.Client{Email: "bob__exit-b", Password: testClientSSKey, Enable: true},
	}); err != nil {
		t.Fatalf("create child2: %v", err)
	}

	// Negative expiryTime (-1h): must activate on first traffic tick of any child.
	acc, err := accSvc.Create(ClientAccountMutation{
		Name:       "bob",
		TotalGB:    1000,
		ExpiryTime: -int64(time.Hour / time.Millisecond),
		Reset:      7,
	})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	if _, _, err := accSvc.BindClients(inboundSvc, clientSvc, acc.Id, ClientAccountBindRequest{
		Emails: []string{"bob__exit-a", "bob__exit-b"},
	}); err != nil {
		t.Fatalf("bind: %v", err)
	}

	// Clear child1's single-row expiry to isolate parent delayed-expiry test, after verifying skip below.
	if _, _, err := inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{
		{Email: "bob__exit-a", Up: 500, Down: 0},
	}, nil); err != nil {
		t.Fatalf("AddTraffic first tick: %v", err)
	}

	var refreshedAcc model.ClientAccount
	if err := database.GetDB().First(&refreshedAcc, acc.Id).Error; err != nil {
		t.Fatalf("reload account: %v", err)
	}
	if refreshedAcc.ExpiryTime <= 0 {
		t.Fatalf("expected negative expiryTime to activate to positive deadline, got %d", refreshedAcc.ExpiryTime)
	}
	// Child's own single-row reset_count must remain 0 (skipped because account_id IS NOT NULL).
	var child1Tr xray.ClientTraffic
	if err := database.GetDB().Where("email = ?", "bob__exit-a").First(&child1Tr).Error; err != nil {
		t.Fatalf("load child1 traffic: %v", err)
	}
	if child1Tr.ResetCount != 0 {
		t.Fatalf("child bound to account must skip single-row auto-renew, got resetCount=%d", child1Tr.ResetCount)
	}

	// Flush ledger so traffic_hourlies has durable history, and add node_client_traffics + global row.
	if err := FlushTrafficLedger(); err != nil {
		t.Fatalf("FlushTrafficLedger: %v", err)
	}
	if err := database.GetDB().Create(&model.NodeClientTraffic{NodeId: 1, Email: "bob__exit-a", AccUp: 500}).Error; err != nil {
		t.Fatalf("seed node traffic: %v", err)
	}
	if err := inboundSvc.AcceptGlobalTraffic("m1", []*xray.ClientTraffic{{Email: "bob__exit-a", Up: 600}}); err != nil {
		t.Fatalf("seed global traffic: %v", err)
	}

	// Force parent expiry into the past and disable children to test shared auto-renewal.
	if err := database.GetDB().Model(&model.ClientAccount{}).Where("id = ?", acc.Id).
		Update("expiry_time", past).Error; err != nil {
		t.Fatalf("set past expiry: %v", err)
	}
	if err := database.GetDB().Model(&xray.ClientTraffic{}).Where("email = ?", "bob__exit-a").
		Updates(map[string]any{"expiry_time": 0, "reset": 0, "enable": false}).Error; err != nil {
		t.Fatalf("clear child expiry: %v", err)
	}
	if err := database.GetDB().Model(&model.ClientRecord{}).Where("account_id = ?", acc.Id).
		Updates(map[string]any{"enable": false, "auto_disabled": true}).Error; err != nil {
		t.Fatalf("disable children: %v", err)
	}

	if _, _, err := inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{}, nil); err != nil {
		t.Fatalf("AddTraffic auto-renew tick: %v", err)
	}

	if err := database.GetDB().First(&refreshedAcc, acc.Id).Error; err != nil {
		t.Fatalf("reload renewed account: %v", err)
	}
	if refreshedAcc.ResetCount != 1 || refreshedAcc.ExpiryTime <= time.Now().UnixMilli() {
		t.Fatalf("expected account renewed (resetCount=1, future expiry), got %+v", refreshedAcc)
	}
	for _, email := range []string{"bob__exit-a", "bob__exit-b"} {
		rec, err := clientSvc.GetRecordByEmail(nil, email)
		if err != nil || !rec.Enable {
			t.Fatalf("%s: expected re-enabled after account renewal, got %+v", email, rec)
		}
		var tr xray.ClientTraffic
		if err := database.GetDB().Where("email = ?", email).First(&tr).Error; err != nil {
			t.Fatalf("reload %s traffic: %v", email, err)
		}
		if tr.Up != 0 || tr.Down != 0 {
			t.Fatalf("%s: expected counters zeroed after renewal, got up=%d down=%d", email, tr.Up, tr.Down)
		}
	}
	var nodeRows, globalRows, hourlyRows int64
	_ = database.GetDB().Model(&model.NodeClientTraffic{}).Where("email = ?", "bob__exit-a").Count(&nodeRows).Error
	_ = database.GetDB().Model(&model.ClientGlobalTraffic{}).Where("email = ?", "bob__exit-a").Count(&globalRows).Error
	_ = database.GetDB().Model(&model.TrafficHourly{}).Where("email = ?", "bob__exit-a").Count(&hourlyRows).Error
	if nodeRows != 0 || globalRows != 0 {
		t.Fatalf("expected node/global rows cleared on renewal, got node=%d global=%d", nodeRows, globalRows)
	}
	if hourlyRows == 0 {
		t.Fatal("traffic_hourlies must be preserved across renewal")
	}

	// Trip quota again, then test manual AccountService.ResetTraffic.
	if _, disabled, err := inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{
		{Email: "bob__exit-a", Up: 600, Down: 0},
		{Email: "bob__exit-b", Up: 500, Down: 0},
	}, nil); err != nil || !disabled {
		t.Fatalf("expected quota trip before manual reset, disabled=%v err=%v", disabled, err)
	}
	affected, _, err := accSvc.ResetTraffic(inboundSvc, clientSvc, acc.Id)
	if err != nil || affected != 2 {
		t.Fatalf("ResetTraffic = (%d, %v), want (2, nil)", affected, err)
	}
	for _, email := range []string{"bob__exit-a", "bob__exit-b"} {
		rec, _ := clientSvc.GetRecordByEmail(nil, email)
		if !rec.Enable {
			t.Fatalf("%s: expected re-enabled after manual account reset", email)
		}
	}
}

func TestAccountDelayedExpiryActivatesFromRemoteNodeTraffic(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "remote.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	installRecordingRuntime(t, &recordingLocalRuntime{})

	db := database.GetDB()
	node := &model.Node{Id: 1, Name: "edge-1", Address: "198.51.100.10", Port: 2053, ApiToken: "tok", Guid: "edge-guid-1", Enable: true}
	if err := db.Create(node).Error; err != nil {
		t.Fatalf("seed node: %v", err)
	}

	inboundSvc := &InboundService{}
	clientSvc := &ClientService{}
	accSvc := &AccountService{}

	// First remote snapshot adopts the node inbound and remote-only child with 0 traffic.
	mkSnap := func(up, down int64) *runtime.TrafficSnapshot {
		return &runtime.TrafficSnapshot{
			Inbounds: []*model.Inbound{{
				Id:          10,
				UserId:      1,
				Enable:      true,
				Remark:      "edge-ss",
				Listen:      "0.0.0.0",
				Port:        20010,
				Protocol:    model.Shadowsocks,
				Tag:         "inbound-20010",
				Settings:    `{"method":"2022-blake3-aes-256-gcm","password":"` + testSSKeyA + `","clients":[{"email":"remote__exit-a","password":"` + testClientSSKey + `","enable":true}]}`,
				ClientStats: []xray.ClientTraffic{{InboundId: 10, Email: "remote__exit-a", Enable: true, Up: up, Down: down}},
			}},
		}
	}
	if _, err := inboundSvc.SetRemoteTraffic(node.Id, mkSnap(0, 0), false, false); err != nil {
		t.Fatalf("SetRemoteTraffic initial: %v", err)
	}

	acc, err := accSvc.Create(ClientAccountMutation{
		Name:       "remote-user",
		ExpiryTime: -int64(2 * time.Hour / time.Millisecond),
	})
	if err != nil {
		t.Fatalf("create remote account: %v", err)
	}
	if _, _, err := accSvc.BindClients(inboundSvc, clientSvc, acc.Id, ClientAccountBindRequest{
		Emails: []string{"remote__exit-a"},
	}); err != nil {
		t.Fatalf("bind remote child: %v", err)
	}

	// Second remote snapshot reports positive traffic delta; account negative expiry must activate.
	if _, err := inboundSvc.SetRemoteTraffic(node.Id, mkSnap(1024, 2048), false, false); err != nil {
		t.Fatalf("SetRemoteTraffic delta: %v", err)
	}
	var refreshed model.ClientAccount
	if err := db.First(&refreshed, acc.Id).Error; err != nil {
		t.Fatalf("reload remote account: %v", err)
	}
	if refreshed.ExpiryTime <= 0 {
		t.Fatalf("expected remote traffic to activate negative account expiry, got %d", refreshed.ExpiryTime)
	}
}

func TestAccountRestorePreservesManuallyDisabledChildren(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "manual-disable.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	installRecordingRuntime(t, &recordingLocalRuntime{})

	ib1 := seedSS2022Inbound(t, 20002, "inbound-20002", testSSKeyA)
	ib2 := seedSS2022Inbound(t, 20003, "inbound-20003", testSSKeyB)

	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}

	for _, c := range []struct {
		email string
		ibID  int
	}{
		{"u__auto-a", ib1.Id},
		{"u__auto-b", ib2.Id},
		{"u__manual", ib2.Id},
	} {
		if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
			InboundIds: []int{c.ibID},
			Client:     model.Client{Email: c.email, Password: testClientSSKey, Enable: true},
		}); err != nil {
			t.Fatalf("create %s: %v", c.email, err)
		}
	}

	acc, err := accSvc.Create(ClientAccountMutation{Name: "u", TotalGB: 1000, Reset: 7})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	if _, _, err := accSvc.BindClients(inboundSvc, clientSvc, acc.Id, ClientAccountBindRequest{
		Emails: []string{"u__auto-a", "u__auto-b", "u__manual"},
	}); err != nil {
		t.Fatalf("bind: %v", err)
	}

	// Admin manually disables u__manual; auto_disabled must stay false.
	if _, _, err := clientSvc.BulkSetEnable(inboundSvc, []string{"u__manual"}, false); err != nil {
		t.Fatalf("manual disable u__manual: %v", err)
	}

	// 1) Shared quota depletion disables active children with auto_disabled=true.
	if _, disabled, err := inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{
		{Email: "u__auto-a", Up: 600, Down: 0},
		{Email: "u__auto-b", Up: 500, Down: 0},
	}, nil); err != nil || !disabled {
		t.Fatalf("expected quota depletion, disabled=%v err=%v", disabled, err)
	}
	assertState := func(step string, wantAutoEnable bool) {
		t.Helper()
		for _, email := range []string{"u__auto-a", "u__auto-b"} {
			rec, err := clientSvc.GetRecordByEmail(nil, email)
			if err != nil || rec.Enable != wantAutoEnable {
				t.Fatalf("%s: %s enable=%v (err=%v), want %v", step, email, rec.Enable, err, wantAutoEnable)
			}
		}
		manRec, err := clientSvc.GetRecordByEmail(nil, "u__manual")
		if err != nil || manRec.Enable || manRec.AutoDisabled {
			t.Fatalf("%s: u__manual must stay manually disabled (enable=false, autoDisabled=false), got %+v (err=%v)", step, manRec, err)
		}
		var manTr xray.ClientTraffic
		if err := database.GetDB().Where("email = ?", "u__manual").First(&manTr).Error; err != nil || manTr.Enable {
			t.Fatalf("%s: u__manual traffic row must stay disabled, got %+v (err=%v)", step, manTr, err)
		}
	}
	assertState("after quota trip", false)

	// 2) Raising totalGB via AccountService.Update restores only auto-disabled children.
	enableTrue := true
	if _, _, err := accSvc.Update(inboundSvc, clientSvc, acc.Id, ClientAccountMutation{
		Name:    "u",
		Enable:  &enableTrue,
		TotalGB: 2000,
		Reset:   7,
	}); err != nil {
		t.Fatalf("raise totalGB: %v", err)
	}
	assertState("after raising totalGB", true)

	// 3) Disabling then re-enabling parent restores only children disabled by parent.
	enableFalse := false
	if _, _, err := accSvc.Update(inboundSvc, clientSvc, acc.Id, ClientAccountMutation{
		Name:    "u",
		Enable:  &enableFalse,
		TotalGB: 2000,
		Reset:   7,
	}); err != nil {
		t.Fatalf("disable parent: %v", err)
	}
	assertState("after parent disable", false)
	if _, _, err := accSvc.Update(inboundSvc, clientSvc, acc.Id, ClientAccountMutation{
		Name:    "u",
		Enable:  &enableTrue,
		TotalGB: 2000,
		Reset:   7,
	}); err != nil {
		t.Fatalf("re-enable parent: %v", err)
	}
	assertState("after parent re-enable", true)

	// 4) ResetTraffic after quota trip restores only auto-disabled children.
	if _, disabled, err := inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{
		{Email: "u__auto-a", Up: 1000, Down: 0},
	}, nil); err != nil || !disabled {
		t.Fatalf("expected second quota trip, disabled=%v err=%v", disabled, err)
	}
	if _, _, err := accSvc.ResetTraffic(inboundSvc, clientSvc, acc.Id); err != nil {
		t.Fatalf("ResetTraffic: %v", err)
	}
	assertState("after ResetTraffic", true)

	// 5) Auto-renewal after expiry restores only auto-disabled children.
	past := time.Now().Add(-time.Hour).UnixMilli()
	if err := database.GetDB().Model(&model.ClientAccount{}).Where("id = ?", acc.Id).
		Update("expiry_time", past).Error; err != nil {
		t.Fatalf("set past expiry: %v", err)
	}
	if _, _, err := inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{}, nil); err != nil {
		t.Fatalf("AddTraffic auto-renew: %v", err)
	}
	assertState("after auto-renew", true)
}

func TestAccountExportImportRoundTrip(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "src.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	installRecordingRuntime(t, &recordingLocalRuntime{})

	ib1 := seedSS2022Inbound(t, 20002, "inbound-20002", testSSKeyA)
	clientSvc := &ClientService{}
	inboundSvc := &InboundService{}
	accSvc := &AccountService{}

	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ib1.Id},
		Client:     model.Client{Email: "standalone", Password: testSSKeyC, Enable: true},
	}); err != nil {
		t.Fatalf("create standalone: %v", err)
	}
	if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
		InboundIds: []int{ib1.Id},
		Client:     model.Client{Email: "carol__exit-a", Password: testClientSSKey, Enable: true},
	}); err != nil {
		t.Fatalf("create carol child: %v", err)
	}

	acc, err := accSvc.Create(ClientAccountMutation{
		Name:         "carol",
		TotalGB:      2048,
		TrafficReset: "monthly",
		Group:        "family",
		Comment:      "round-trip",
	})
	if err != nil {
		t.Fatalf("create carol account: %v", err)
	}
	if _, _, err := accSvc.BindClients(inboundSvc, clientSvc, acc.Id, ClientAccountBindRequest{
		Emails:     []string{"carol__exit-a"},
		LandingTag: "to-exit-a",
	}); err != nil {
		t.Fatalf("bind carol: %v", err)
	}

	exported, err := clientSvc.ExportAll()
	if err != nil {
		t.Fatalf("ExportAll: %v", err)
	}
	raw, err := json.Marshal(exported)
	if err != nil {
		t.Fatalf("marshal export: %v", err)
	}

	// Standalone item must omit account and landingTag keys.
	var rawList []map[string]any
	if err := json.Unmarshal(raw, &rawList); err != nil {
		t.Fatalf("unmarshal rawList: %v", err)
	}
	for _, item := range rawList {
		cMap := item["client"].(map[string]any)
		if cMap["email"] == "standalone" {
			if _, hasAcc := item["account"]; hasAcc {
				t.Fatalf("standalone export must omit account field: %+v", item)
			}
			if _, hasTag := item["landingTag"]; hasTag {
				t.Fatalf("standalone export must omit landingTag field: %+v", item)
			}
		}
	}

	// Import into a fresh DB and verify ClientAccount + account_id + landing_tag survive.
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "dst.db"))
	dstIb := seedSS2022Inbound(t, 20002, "inbound-20002", testSSKeyA)
	var decoded []ClientCreatePayload
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal decoded: %v", err)
	}
	for i := range decoded {
		decoded[i].InboundIds = []int{dstIb.Id}
	}
	res, _, err := clientSvc.ImportClients(inboundSvc, decoded)
	if err != nil || res.Created != 2 {
		t.Fatalf("ImportClients = (%+v, %v), want created=2", res, err)
	}

	carolRec, err := clientSvc.GetRecordByEmail(nil, "carol__exit-a")
	if err != nil {
		t.Fatalf("load imported carol child: %v", err)
	}
	if carolRec.AccountID == nil || carolRec.LandingTag != "to-exit-a" {
		t.Fatalf("imported child lost account binding: %+v", carolRec)
	}
	var dstAcc model.ClientAccount
	if err := database.GetDB().First(&dstAcc, *carolRec.AccountID).Error; err != nil {
		t.Fatalf("load imported account: %v", err)
	}
	if dstAcc.Name != "carol" || dstAcc.TotalGB != 2048 || dstAcc.TrafficReset != "monthly" || dstAcc.Group != "family" {
		t.Fatalf("imported account mismatch: %+v", dstAcc)
	}
	soloRec, err := clientSvc.GetRecordByEmail(nil, "standalone")
	if err != nil || soloRec.AccountID != nil || soloRec.LandingTag != "" {
		t.Fatalf("standalone client altered on import: %+v (err=%v)", soloRec, err)
	}
}
