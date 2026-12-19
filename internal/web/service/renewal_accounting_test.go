package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

const renewalMonth = int64(30 * 86400000)

func renewalFixture(t *testing.T, cap int, age time.Duration, nodes ...int) (model.Client, xray.ClientTraffic) {
	t.Helper()
	db := database.GetDB()
	c := model.Client{Email: "cycle", ID: "11111111-1111-1111-1111-111111111111", Group: "paid", Enable: true, ExpiryTime: time.Now().Add(-age).UnixMilli(), TotalGB: 1000, Reset: 30, ResetMax: cap}
	row := xray.ClientTraffic{Email: c.Email, Enable: true, Up: 80, Down: 20, ExpiryTime: c.ExpiryTime, Total: c.TotalGB, Reset: c.Reset, ResetMax: cap}
	for i, node := range nodes {
		ib := model.Inbound{UserId: 1, Tag: fmt.Sprintf("cycle-%d", i), Enable: true, Port: 36001 + i, Protocol: model.VLESS, Settings: clientsSettings(t, []model.Client{c}), StreamSettings: `{"network":"tcp","security":"none"}`}
		if node > 0 {
			ib.NodeID = &node
		}
		if err := db.Create(&ib).Error; err != nil {
			t.Fatal(err)
		}
		if err := (&ClientService{}).SyncInbound(db, ib.Id, []model.Client{c}); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			row.InboundId = ib.Id
			if err := db.Create(&row).Error; err != nil {
				t.Fatal(err)
			}
		}
	}
	return c, row
}

func renewalTick(t *testing.T) []trafficInboundUpdatePlan {
	t.Helper()
	_, _, _, plans, _, err := (&InboundService{}).maintainTrafficLocked()
	if err != nil {
		t.Fatal(err)
	}
	return plans
}

func assertCycleGroup(t *testing.T, want int64) {
	t.Helper()
	groups, err := (&ClientService{}).ListGroups()
	if err != nil || len(groups) != 1 || groups[0].TrafficUsed != want {
		t.Fatalf("groups=%+v, err=%v, want paid usage %d", groups, err, want)
	}
}

func TestRenewalAccountingRemoteOrders(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		cap, periods          int
		masterFirst, baseline bool
	}{
		{"master first", 1, 1, true, true}, {"node first", 2, 1, false, true}, {"no baseline after outage", 0, 3, true, false}, {"last prepaid period", 2, 2, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			svc := &InboundService{}
			c, old := renewalFixture(t, tc.cap, time.Minute+time.Duration(tc.periods-1)*30*24*time.Hour, 1)
			if tc.baseline {
				if err := db.Create(&model.NodeClientTraffic{NodeId: 1, Email: c.Email, Up: 80, Down: 20}).Error; err != nil {
					t.Fatal(err)
				}
			}
			if tc.masterFirst {
				if plans := renewalTick(t); len(plans) != 0 {
					t.Errorf("expiry-only disable queued %d pushes", len(plans))
				}
				if got := readClientTraffic(t, c.Email); got.ExpiryTime != old.ExpiryTime || got.ResetCount != 0 || got.Up != 80 {
					t.Fatalf("master spent a node allowance: %+v", got)
				}
			}
			next := old
			next.ExpiryTime += int64(tc.periods) * renewalMonth
			next.Up, next.Down, next.ResetCount = 7, 5, tc.periods
			c.ExpiryTime = next.ExpiryTime
			for range 2 {
				syncNodeWithSettings(t, svc, 1, "cycle-0", clientsSettings(t, []model.Client{c}), next)
				renewalTick(t)
			}
			got := readClientTraffic(t, c.Email)
			if !got.Enable || got.ExpiryTime != next.ExpiryTime || got.ResetCount != tc.periods || got.QuotaRevision != 1 || got.Up != 7 || got.Down != 5 {
				t.Fatalf("paid cycle lost or spent twice: %+v", got)
			}
			assertCycleGroup(t, 112)
		})
	}
}

func TestRenewalAccountingRealStops(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"quota", "UPDATE client_traffics SET up=980"},
		{"global quota", "INSERT INTO client_global_traffics(master_guid,email,up,down,updated_at) VALUES('parent','cycle',1000,0,9999999999999)"},
		{"exhausted", "UPDATE client_traffics SET reset_count=1"},
		{"invalid", "UPDATE client_traffics SET reset=36501"},
		{"account", "UPDATE clients SET account_id=42"},
		{"truncated catch-up", "UPDATE client_traffics SET expiry_time=expiry_time-2592000000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			c, _ := renewalFixture(t, 1, time.Minute, 1)
			if err := db.Exec(tc.sql).Error; err != nil {
				t.Fatal(err)
			}
			if plans := renewalTick(t); len(plans) != 1 || readClientTraffic(t, c.Email).Enable {
				t.Fatalf("stop not enforced, pushes=%d", len(plans))
			}
		})
	}
}

func TestRenewalAccountingSharedLocal(t *testing.T) {
	initTrafficTestDB(t)
	c, _ := renewalFixture(t, 1, time.Minute, 0, 0)
	for range 2 {
		renewalTick(t)
	}
	if got := readClientTraffic(t, c.Email); got.ResetCount != 1 || got.Up != 0 || got.Down != 0 || got.ExpiryTime != c.ExpiryTime+renewalMonth {
		t.Fatalf("local cycle: %+v", got)
	}
	assertCycleGroup(t, 100)
}

func TestRenewalAccountingMultiNode(t *testing.T) {
	for _, tc := range []struct {
		name             string
		mixed, nodeFirst bool
	}{
		{"mixed master first", true, false}, {"mixed node first", true, true}, {"remote peers", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			for _, id := range []int{1, 2} {
				seedNodeRow(t, db, &model.Node{Id: id, Name: fmt.Sprintf("n%d", id), Address: "127.0.0.1", Port: 2096 + id, Enable: true, Status: "offline"})
			}
			nodes := []int{1, 2}
			if tc.mixed {
				nodes = append(nodes, 0)
			}
			c, old := renewalFixture(t, 2, time.Minute, nodes...)
			for _, id := range []int{1, 2} {
				if err := db.Create(&model.NodeClientTraffic{NodeId: id, Email: c.Email, Up: 40, Down: 10, AccUp: 40, AccDown: 10}).Error; err != nil {
					t.Fatal(err)
				}
			}
			oldSettings := clientsSettings(t, []model.Client{c})
			c.ExpiryTime += renewalMonth
			settings := clientsSettings(t, []model.Client{c})
			next := old
			next.ExpiryTime, next.ResetCount, next.Up, next.Down = c.ExpiryTime, 1, 9, 3
			svc := &InboundService{}
			if tc.nodeFirst {
				syncNodeWithSettings(t, svc, 1, "cycle-0", settings, next)
			}
			renewalTick(t)
			for _, id := range []int{1, 2} {
				if id == 1 && !tc.mixed {
					continue
				}
				var n model.Node
				if err := db.First(&n, id).Error; err != nil || !n.ConfigDirty {
					t.Errorf("node %d not marked dirty: %v", id, err)
				}
			}
			if tc.mixed {
				var local model.Inbound
				if err := db.Where("node_id IS NULL").First(&local).Error; err != nil {
					t.Fatal(err)
				}
				if got, _ := settingsClient(t, local.Id, c.Email); got.ExpiryTime != c.ExpiryTime {
					t.Errorf("node-first missed local expiry: %d", got.ExpiryTime)
				}
			}
			// A retry still sees the old period while the other node is already serving new traffic.
			syncDirtyNode(t, svc, 2, "cycle-1", oldSettings, old)
			if err := db.Model(&model.Node{}).Where("id IN (1,2)").Update("config_dirty", false).Error; err != nil {
				t.Fatal(err)
			}
			syncNodeWithSettings(t, svc, 1, "cycle-0", settings, next)
			next.Up, next.Down = 13, 6
			syncNodeWithSettings(t, svc, 2, "cycle-1", settings, next)
			syncNodeWithSettings(t, svc, 2, "cycle-1", oldSettings, old)
			syncNodeWithSettings(t, svc, 2, "cycle-1", settings, next)
			got := readClientTraffic(t, c.Email)
			if got.ResetCount != 1 || got.QuotaRevision != 1 || got.ExpiryTime != c.ExpiryTime || got.Up != 22 || got.Down != 9 {
				t.Errorf("late or retried snapshot changed shared period: %+v", got)
			}
			assertCycleGroup(t, 131)
		})
	}
}

func TestRenewalAccountingStaleInboundPush(t *testing.T) {
	for _, cap := range []int{1, 2, 0} {
		t.Run(fmt.Sprint(cap), func(t *testing.T) {
			db := initTrafficTestDB(t)
			c, old := renewalFixture(t, cap, time.Minute, 0)
			var push model.Inbound
			if err := db.First(&push, old.InboundId).Error; err != nil {
				t.Fatal(err)
			}
			renewalTick(t)
			push.Remark = "unrelated"
			if _, _, err := (&InboundService{FromNodeSync: true}).UpdateInbound(&push); err != nil {
				t.Fatal(err)
			}
			renewalTick(t)
			got := readClientTraffic(t, c.Email)
			if got.ResetCount != 1 || !got.Enable || got.ExpiryTime != c.ExpiryTime+renewalMonth {
				t.Fatalf("stale push replayed renewal: %+v", got)
			}
		})
	}
}

func TestRenewalAccountingDirtyReconcile(t *testing.T) {
	initTrafficTestDB(t)
	var deployed model.Inbound
	pushed := make(chan string, 2)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var obj any
		if r.Method == http.MethodGet {
			obj = []model.Inbound{deployed}
		} else {
			pushed <- r.FormValue("settings")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "obj": obj})
	}))
	defer ts.Close()
	node := reconcileTestNode(t, ts, "renew", "all", nil)
	c, stats := renewalFixture(t, 1, time.Minute, node.Id)
	c.ExpiryTime += renewalMonth
	stats.ExpiryTime, stats.ResetCount, stats.Up = c.ExpiryTime, 1, 4
	deployed = model.Inbound{Id: 8, Tag: "cycle-0", Settings: clientsSettings(t, []model.Client{c}), ClientStats: []xray.ClientTraffic{stats}}
	if err := (&InboundService{}).ReconcileNode(context.Background(), runtime.NewRemote(node, nil), node); err != nil {
		t.Fatal(err)
	}
	select {
	case settings := <-pushed:
		if settingsClientAbsoluteExpiries(settings)[c.Email] != c.ExpiryTime {
			t.Fatalf("dirty reconcile sent an expired cycle: %s", settings)
		}
	default:
		t.Fatal("unrelated changes not delivered")
	}
}

func TestRenewalAccountingManualStop(t *testing.T) {
	db := initTrafficTestDB(t)
	c, old := renewalFixture(t, 2, time.Minute, 1)
	c.Enable = false
	if err := db.Model(&model.Inbound{}).Where("id = ?", old.InboundId).Update("settings", clientsSettings(t, []model.Client{c})).Error; err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"UPDATE clients SET enable = 0, auto_disabled = 0", "UPDATE client_traffics SET enable = 0"} {
		if err := db.Exec(sql).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Create(&model.NodeClientTraffic{NodeId: 1, Email: c.Email, Up: 80, Down: 20}).Error; err != nil {
		t.Fatal(err)
	}
	renewed := c
	renewed.Enable = true
	renewed.ExpiryTime += renewalMonth
	next := old
	next.ExpiryTime, next.ResetCount, next.Up, next.Down = renewed.ExpiryTime, 1, 7, 5
	svc := &InboundService{}
	syncNodeWithSettings(t, svc, 1, "cycle-0", clientsSettings(t, []model.Client{renewed}), next)
	next.Up, next.Down = 17, 15
	syncNodeWithSettings(t, svc, 1, "cycle-0", clientsSettings(t, []model.Client{renewed}), next)
	// A stopped client still rolls its period, as a local one does, but stays off.
	got := readClientTraffic(t, c.Email)
	if got.Enable || got.ExpiryTime != renewed.ExpiryTime || got.ResetCount != 1 || got.Up != 17 || got.Down != 15 {
		t.Fatalf("manual stop lifted or its period diverged: %+v", got)
	}
	if rec := lookupClientRecord(t, c.Email); rec.Enable || rec.AutoDisabled {
		t.Fatalf("manual stop lifted on the record: %+v", rec)
	}
	assertCycleGroup(t, 132)
}

func TestRenewalAccountingNodeSidePush(t *testing.T) {
	for _, tc := range []struct {
		name            string
		renewFirst      bool
		pushedEnable    bool
		pushedNextCycle bool
	}{
		{"expiry disable after own renewal", true, false, false},
		{"next cycle before own renewal", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initTrafficTestDB(t)
			c, old := renewalFixture(t, 2, time.Minute, 0)
			var push model.Inbound
			if err := database.GetDB().First(&push, old.InboundId).Error; err != nil {
				t.Fatal(err)
			}
			if tc.renewFirst {
				renewalTick(t)
			}
			pushed := c
			pushed.Enable = tc.pushedEnable
			if tc.pushedNextCycle {
				pushed.ExpiryTime += renewalMonth
			}
			push.Settings = clientsSettings(t, []model.Client{pushed})
			if _, _, err := (&InboundService{FromNodeSync: true}).UpdateInbound(&push); err != nil {
				t.Fatal(err)
			}
			renewalTick(t)
			got := readClientTraffic(t, c.Email)
			if !got.Enable || got.ResetCount != 1 || got.ExpiryTime != c.ExpiryTime+renewalMonth || got.Up != 0 || got.Down != 0 {
				t.Fatalf("pushed lifecycle replaced this node's own period: %+v", got)
			}
			assertCycleGroup(t, 100)
		})
	}
}

// A node still inside an earlier, unexpired deadline is not a late sample of a closed period.
func TestRenewalAccountingNodeBehindLiveDeadline(t *testing.T) {
	db := initTrafficTestDB(t)
	c, old := renewalFixture(t, 0, -time.Hour, 1)
	if err := db.Exec("UPDATE client_traffics SET expiry_time = expiry_time + ?, reset_count = 1, quota_revision = 1", renewalMonth).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.NodeClientTraffic{NodeId: 1, Email: c.Email, Up: 80, Down: 20}).Error; err != nil {
		t.Fatal(err)
	}
	old.Up, old.Down = 90, 25
	syncNodeWithSettings(t, &InboundService{}, 1, "cycle-0", clientsSettings(t, []model.Client{c}), old)
	if got := readClientTraffic(t, c.Email); got.Up != 90 || got.Down != 25 {
		t.Fatalf("usage under a live node deadline was dropped: %+v", got)
	}
}

type renewalNode struct {
	deployed model.Inbound
	pushed   chan url.Values
	node     *model.Node
}

func newRenewalNode(t *testing.T, name string) *renewalNode {
	t.Helper()
	n := &renewalNode{pushed: make(chan url.Values, 8)}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var obj any
		if r.Method == http.MethodGet {
			obj = []model.Inbound{n.deployed}
		} else {
			_ = r.ParseForm()
			n.pushed <- r.PostForm
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "obj": obj})
	}))
	t.Cleanup(ts.Close)
	n.node = reconcileTestNode(t, ts, name, "all", nil)
	return n
}

func (n *renewalNode) reconcile(t *testing.T) url.Values {
	t.Helper()
	if err := (&InboundService{}).ReconcileNode(context.Background(), runtime.NewRemote(n.node, nil), n.node); err != nil {
		t.Fatal(err)
	}
	select {
	case form := <-n.pushed:
		return form
	default:
		t.Fatal("reconcile pushed nothing")
		return nil
	}
}

func pushedClient(t *testing.T, form url.Values, email string) model.Client {
	t.Helper()
	clients, err := ParseInboundSettingsClients(form.Get("settings"))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range clients {
		if c.Email == email {
			return c
		}
	}
	t.Fatalf("%s missing from push %s", email, form.Get("settings"))
	return model.Client{}
}

func TestRenewalAccountingReconcileKeepsRealStops(t *testing.T) {
	for _, tc := range []struct{ name, sql string }{
		{"global quota", "INSERT INTO client_global_traffics(master_guid,email,up,down,updated_at) VALUES('parent','cycle',1000,0,9999999999999)"},
		{"truncated catch-up", "UPDATE client_traffics SET expiry_time=expiry_time-2592000000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			n := newRenewalNode(t, "stop")
			c, stats := renewalFixture(t, 1, time.Minute, n.node.Id)
			if err := db.Exec(tc.sql).Error; err != nil {
				t.Fatal(err)
			}
			cur := readClientTraffic(t, c.Email)
			c.ExpiryTime, stats.ExpiryTime = cur.ExpiryTime, cur.ExpiryTime
			if err := db.Model(&model.Inbound{}).Where("id = ?", cur.InboundId).Update("settings", clientsSettings(t, []model.Client{c})).Error; err != nil {
				t.Fatal(err)
			}
			n.deployed = model.Inbound{Id: 8, Tag: "cycle-0", Settings: clientsSettings(t, []model.Client{c}), ClientStats: []xray.ClientTraffic{stats}}
			if plans := renewalTick(t); len(plans) != 1 {
				t.Fatalf("real stop not queued, plans=%d", len(plans))
			}
			// The immediate push failed: the reconcile retry must still carry the stop.
			if got := pushedClient(t, n.reconcile(t), c.Email); got.Enable {
				t.Fatalf("reconcile lifted a real stop: %+v", got)
			}
		})
	}
}

func TestRenewalAccountingTruncatedCatchUp(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		t.Run(fmt.Sprintf("mixed=%v", mixed), func(t *testing.T) {
			db := initTrafficTestDB(t)
			nodes := []int{1}
			if mixed {
				nodes = append(nodes, 0)
			}
			c, old := renewalFixture(t, 1, 60*24*time.Hour, nodes...)
			if err := db.Create(&model.NodeClientTraffic{NodeId: 1, Email: c.Email, Up: 80, Down: 20, AccUp: 80, AccDown: 20}).Error; err != nil {
				t.Fatal(err)
			}
			// The cap ran out mid-catch-up: count and deadline moved, the counters did not.
			c.ExpiryTime += renewalMonth
			c.Enable = false
			stats := old
			stats.ExpiryTime, stats.ResetCount, stats.Enable = c.ExpiryTime, 1, false
			syncNodeWithSettings(t, &InboundService{}, 1, "cycle-0", clientsSettings(t, []model.Client{c}), stats)
			got := readClientTraffic(t, c.Email)
			if got.Up != 80 || got.Down != 20 || got.QuotaRevision != 0 || got.ExpiryTime != c.ExpiryTime || got.ResetCount != 1 {
				t.Fatalf("truncated catch-up opened or double-charged a window: %+v", got)
			}
			assertCycleGroup(t, 100)
		})
	}
}

func TestRenewalAccountingManualStopConverges(t *testing.T) {
	db := initTrafficTestDB(t)
	n := newRenewalNode(t, "stopped")
	c, old := renewalFixture(t, 2, time.Minute, n.node.Id)
	off := c
	off.Enable = false
	if err := db.Model(&model.Inbound{}).Where("id = ?", old.InboundId).Update("settings", clientsSettings(t, []model.Client{off})).Error; err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"UPDATE clients SET enable = 0, auto_disabled = 0", "UPDATE client_traffics SET enable = 0"} {
		if err := db.Exec(sql).Error; err != nil {
			t.Fatal(err)
		}
	}
	// The node renewed before the stop reached it.
	c.ExpiryTime += renewalMonth
	stats := old
	stats.ExpiryTime, stats.ResetCount = c.ExpiryTime, 1
	n.deployed = model.Inbound{Id: 8, Tag: "cycle-0", Settings: clientsSettings(t, []model.Client{c}), ClientStats: []xray.ClientTraffic{stats}}
	form := n.reconcile(t)
	if got := pushedClient(t, form, c.Email); got.Enable {
		t.Fatalf("reconcile lifted a manual stop: %+v", got)
	}
	stats.Enable = false
	if err := db.Model(&model.Node{}).Where("id = ?", n.node.Id).Update("config_dirty", false).Error; err != nil {
		t.Fatal(err)
	}
	syncNodeWithSettings(t, &InboundService{}, n.node.Id, "cycle-0", form.Get("settings"), stats)
	var after model.Node
	if err := db.First(&after, n.node.Id).Error; err != nil || after.ConfigDirty {
		t.Fatalf("manual stop keeps the node dirty: %v", err)
	}
	if got := readClientTraffic(t, c.Email); got.Enable || got.ExpiryTime != c.ExpiryTime {
		t.Fatalf("manual stop diverged from the node: %+v", got)
	}
}

func TestRenewalAccountingRemotePeerSettings(t *testing.T) {
	db := initTrafficTestDB(t)
	seedNodeRow(t, db, &model.Node{Id: 1, Name: "n1", Address: "127.0.0.1", Port: 2097, Enable: true, Status: "online"})
	peer := newRenewalNode(t, "peer")
	c, old := renewalFixture(t, 1, 3*time.Minute, 1, peer.node.Id)
	// Past the hold, the master retired its own listing on both inbounds.
	renewalTick(t)
	c.ExpiryTime += renewalMonth
	stats := old
	stats.ExpiryTime, stats.ResetCount, stats.Up, stats.Down = c.ExpiryTime, 1, 9, 3
	peer.deployed = model.Inbound{Id: 9, Tag: "cycle-1", Settings: clientsSettings(t, []model.Client{c}), ClientStats: []xray.ClientTraffic{stats}}
	syncNodeWithSettings(t, &InboundService{}, 1, "cycle-0", clientsSettings(t, []model.Client{c}), stats)
	var stored model.Inbound
	if err := db.Where("tag = ?", "cycle-1").First(&stored).Error; err != nil {
		t.Fatal(err)
	}
	if got, _ := settingsClient(t, stored.Id, c.Email); !got.Enable || got.ExpiryTime != c.ExpiryTime {
		t.Fatalf("peer inbound kept the closed period: %+v", got)
	}
	if got := pushedClient(t, peer.reconcile(t), c.Email); !got.Enable || got.ExpiryTime != c.ExpiryTime {
		t.Fatalf("peer reconcile pushed the closed period: %+v", got)
	}
	// Settings an earlier build left on the closed period are corrected on the way out.
	closed := c
	closed.Enable, closed.ExpiryTime = false, old.ExpiryTime
	if err := db.Model(&model.Inbound{}).Where("id = ?", stored.Id).Update("settings", clientsSettings(t, []model.Client{closed})).Error; err != nil {
		t.Fatal(err)
	}
	if got := pushedClient(t, peer.reconcile(t), c.Email); !got.Enable || got.ExpiryTime != c.ExpiryTime {
		t.Fatalf("peer reconcile pushed stale stored settings: %+v", got)
	}
}

func TestRenewalAccountingSiblingStopKeepsHold(t *testing.T) {
	db := initTrafficTestDB(t)
	node := 1
	held := model.Client{Email: "held", ID: "11111111-1111-1111-1111-111111111111", Enable: true, ExpiryTime: time.Now().Add(-3 * time.Minute).UnixMilli(), TotalGB: 1000, Reset: 30, ResetMax: 1}
	spent := model.Client{Email: "spent", ID: "22222222-2222-2222-2222-222222222222", Enable: true, ExpiryTime: time.Now().Add(24 * time.Hour).UnixMilli(), TotalGB: 100}
	ib := model.Inbound{UserId: 1, NodeID: &node, Tag: "shared", Enable: true, Port: 36010, Protocol: model.VLESS, Settings: clientsSettings(t, []model.Client{held, spent}), StreamSettings: `{"network":"tcp","security":"none"}`}
	if err := db.Create(&ib).Error; err != nil {
		t.Fatal(err)
	}
	if err := (&ClientService{}).SyncInbound(db, ib.Id, []model.Client{held, spent}); err != nil {
		t.Fatal(err)
	}
	for _, row := range []xray.ClientTraffic{
		{InboundId: ib.Id, Email: held.Email, Enable: true, Up: 10, Down: 10, Total: 1000, ExpiryTime: held.ExpiryTime, Reset: 30, ResetMax: 1},
		{InboundId: ib.Id, Email: spent.Email, Enable: true, Up: 100, Total: 100, ExpiryTime: spent.ExpiryTime},
	} {
		if err := db.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	plans := renewalTick(t)
	if len(plans) != 1 {
		t.Fatalf("plans=%d, want the sibling's stop", len(plans))
	}
	clients, err := ParseInboundSettingsClients(plans[0].newInbound.Settings)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range clients {
		if c.Enable != (c.Email == held.Email) {
			t.Fatalf("push carried %s enable=%v", c.Email, c.Enable)
		}
	}
}

func TestRenewalAccountingManualPathsClearAutoStop(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, inboundID int, email string)
	}{
		{"reset traffic", func(t *testing.T, inboundID int, email string) {
			if _, err := (&InboundService{}).ResetClientTraffic(inboundID, email); err != nil {
				t.Fatal(err)
			}
		}},
		{"set enable", func(t *testing.T, _ int, email string) {
			if _, _, err := (&ClientService{}).SetClientEnableByEmail(&InboundService{}, email, true); err != nil {
				t.Fatal(err)
			}
		}},
		{"toggle", func(t *testing.T, _ int, email string) {
			if _, _, err := (&ClientService{}).ToggleClientEnableByEmail(&InboundService{}, email); err != nil {
				t.Fatal(err)
			}
		}},
		{"set disable while off", func(t *testing.T, _ int, email string) {
			if _, _, err := (&ClientService{}).SetClientEnableByEmail(&InboundService{}, email, false); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			useTestRuntimeManager(t).SetLocalRuntimeOverride(&fakeNodeRuntime{})
			c, old := renewalFixture(t, 2, -time.Hour, 0)
			if err := db.Exec("UPDATE client_traffics SET up = 1000").Error; err != nil {
				t.Fatal(err)
			}
			renewalTick(t)
			if rec := lookupClientRecord(t, c.Email); rec.Enable || !rec.AutoDisabled {
				t.Fatalf("quota stop not marked automatic: %+v", rec)
			}
			tc.run(t, old.InboundId, c.Email)
			if rec := lookupClientRecord(t, c.Email); rec.AutoDisabled {
				t.Fatalf("operator action left the automatic mark: %+v", rec)
			}
		})
	}
}

func TestRenewalAccountingReconcileWithoutRecord(t *testing.T) {
	db := initTrafficTestDB(t)
	n := newRenewalNode(t, "orphan")
	c, stats := renewalFixture(t, 1, time.Minute, n.node.Id)
	if err := db.Exec("DELETE FROM clients").Error; err != nil {
		t.Fatal(err)
	}
	stats.ExpiryTime += renewalMonth
	stats.ResetCount = 1
	n.deployed = model.Inbound{Id: 8, Tag: "cycle-0", Settings: clientsSettings(t, []model.Client{c}), ClientStats: []xray.ClientTraffic{stats}}
	pushedClient(t, n.reconcile(t), c.Email)
}

func TestRenewalAccountingNodeHonorsStops(t *testing.T) {
	for _, tc := range []struct {
		name       string
		holds      map[string]bool
		backdate   bool
		wantEnable bool
		wantExpiry func(renewed, pushed int64) int64
	}{
		{"old master revocation", nil, true, false, func(_, pushed int64) int64 { return pushed }},
		{"new master stop", map[string]bool{}, false, false, func(renewed, _ int64) int64 { return renewed }},
		{"new master held expiry", map[string]bool{"cycle": true}, false, true, func(renewed, _ int64) int64 { return renewed }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			c, old := renewalFixture(t, 2, time.Minute, 0)
			renewalTick(t)
			renewed := readClientTraffic(t, c.Email)
			var push model.Inbound
			if err := db.First(&push, old.InboundId).Error; err != nil {
				t.Fatal(err)
			}
			pushed := c
			pushed.Enable = false
			if tc.backdate {
				pushed.ExpiryTime = time.Now().Add(-24 * time.Hour).UnixMilli()
			}
			push.Settings = clientsSettings(t, []model.Client{pushed})
			svc := &InboundService{FromNodeSync: true, MasterRenewalHolds: tc.holds}
			if _, _, err := svc.UpdateInbound(&push); err != nil {
				t.Fatal(err)
			}
			got := readClientTraffic(t, c.Email)
			if got.Enable != tc.wantEnable || got.ExpiryTime != tc.wantExpiry(renewed.ExpiryTime, pushed.ExpiryTime) || got.ResetCount != 1 {
				t.Fatalf("push lifecycle: %+v", got)
			}
		})
	}
}

func TestRenewalAccountingPushCarriesHolds(t *testing.T) {
	for _, tc := range []struct {
		name, sql, held, auto string
	}{
		{"expiry awaiting the node", "", `["cycle"]`, `[]`},
		{"quota stop", "UPDATE clients SET enable = 0, auto_disabled = 1; UPDATE client_traffics SET up = 1000", `[]`, `["cycle"]`},
		{"no allowance before expiry", "UPDATE clients SET enable = 0, auto_disabled = 1; UPDATE client_traffics SET reset_count = 1, expiry_time = expiry_time + 3600000", `[]`, `[]`},
		{"invalid plan", "UPDATE clients SET enable = 0, auto_disabled = 1; UPDATE client_traffics SET reset = 36501, expiry_time = expiry_time + 3600000", `[]`, `[]`},
		{"manual stop", "UPDATE clients SET enable = 0, auto_disabled = 0", `[]`, `[]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initTrafficTestDB(t)
			n := newRenewalNode(t, "holds")
			c, stats := renewalFixture(t, 1, time.Minute, n.node.Id)
			n.deployed = model.Inbound{Id: 8, Tag: "cycle-0", Settings: clientsSettings(t, []model.Client{c}), ClientStats: []xray.ClientTraffic{stats}}
			db := database.GetDB()
			if err := db.Model(&model.Inbound{}).Where("id = ?", stats.InboundId).Update("remark", "edited").Error; err != nil {
				t.Fatal(err)
			}
			if tc.sql != "" {
				for _, sql := range strings.Split(tc.sql, "; ") {
					if err := db.Exec(sql).Error; err != nil {
						t.Fatal(err)
					}
				}
			}
			form := n.reconcile(t)
			if held, auto := form.Get("renewalHeld"), form.Get("renewalAutoStopped"); held != tc.held || auto != tc.auto {
				t.Fatalf("renewalHeld=%q renewalAutoStopped=%q, want %q %q", held, auto, tc.held, tc.auto)
			}
		})
	}
}

// A stop the node's own lifecycle made is automatic, so its next renewal lifts it again.
func TestRenewalAccountingNodeStopIsAutomatic(t *testing.T) {
	db := initTrafficTestDB(t)
	c, old := renewalFixture(t, 0, -time.Hour, 1)
	if err := db.Create(&model.NodeClientTraffic{NodeId: 1, Email: c.Email, Up: 80, Down: 20}).Error; err != nil {
		t.Fatal(err)
	}
	svc := &InboundService{}
	spent := old
	spent.Up, spent.Enable = 980, false
	off := c
	off.Enable = false
	syncNodeWithSettings(t, svc, 1, "cycle-0", clientsSettings(t, []model.Client{off}), spent)
	if rec := lookupClientRecord(t, c.Email); rec.Enable || !rec.AutoDisabled {
		t.Fatalf("node quota stop recorded as manual: %+v", rec)
	}
	c.ExpiryTime += renewalMonth
	next := old
	next.ExpiryTime, next.ResetCount, next.Up, next.Down = c.ExpiryTime, 1, 4, 2
	syncNodeWithSettings(t, svc, 1, "cycle-0", clientsSettings(t, []model.Client{c}), next)
	if got := readClientTraffic(t, c.Email); !got.Enable || got.ExpiryTime != c.ExpiryTime {
		t.Fatalf("renewal after a node stop stayed off: %+v", got)
	}
}

// A node count beyond the master's prepaid cap is not a period the reconcile may keep.
func TestRenewalAccountingReconcileBoundsNodeCount(t *testing.T) {
	initTrafficTestDB(t)
	n := newRenewalNode(t, "capped")
	c, stats := renewalFixture(t, 1, time.Minute, n.node.Id)
	stats.ExpiryTime += 2 * renewalMonth
	stats.ResetCount = 2
	ahead := c
	ahead.ExpiryTime = stats.ExpiryTime
	n.deployed = model.Inbound{Id: 8, Tag: "cycle-0", Settings: clientsSettings(t, []model.Client{ahead}), ClientStats: []xray.ClientTraffic{stats}}
	if got := pushedClient(t, n.reconcile(t), c.Email); got.ExpiryTime != c.ExpiryTime {
		t.Fatalf("reconcile kept a period past the cap: %+v", got)
	}
}

// calendarRenewal rolls a node-local day or weekday plan once from offset past the boundary
// before now, returning the client as it stood and the renewed row.
func calendarRenewal(t *testing.T, weekly bool, offset time.Duration) (model.Client, xray.ClientTraffic) {
	t.Helper()
	db := database.GetDB()
	loc, err := (&SettingService{}).GetTimeLocation()
	if err != nil || loc == nil {
		loc = time.UTC
	}
	past := time.Now().Add(-72 * time.Hour).In(loc)
	c := model.Client{Email: "cycle", ID: "11111111-1111-1111-1111-111111111111", Group: "paid", Enable: true, TotalGB: 1000, ResetMax: 2}
	if weekly {
		c.ResetWeekday = int(past.Weekday())
		if c.ResetWeekday == 0 {
			c.ResetWeekday = 7
		}
	} else {
		c.ResetDay = past.Day()
	}
	next := nextClientRenewal(time.Now().UnixMilli(), 0, c.ResetDay, c.ResetWeekday, loc)
	c.ExpiryTime = nextClientRenewal(next-40*86400000, 0, c.ResetDay, c.ResetWeekday, loc)
	for n := nextClientRenewal(c.ExpiryTime, 0, c.ResetDay, c.ResetWeekday, loc); n < next; n = nextClientRenewal(n, 0, c.ResetDay, c.ResetWeekday, loc) {
		c.ExpiryTime = n
	}
	c.ExpiryTime += offset.Milliseconds()
	ib := model.Inbound{UserId: 1, Tag: "cycle-0", Enable: true, Port: 36001, Protocol: model.VLESS, Settings: clientsSettings(t, []model.Client{c}), StreamSettings: `{"network":"tcp","security":"none"}`}
	if err := db.Create(&ib).Error; err != nil {
		t.Fatal(err)
	}
	if err := (&ClientService{}).SyncInbound(db, ib.Id, []model.Client{c}); err != nil {
		t.Fatal(err)
	}
	row := xray.ClientTraffic{InboundId: ib.Id, Email: c.Email, Enable: true, ExpiryTime: c.ExpiryTime, Total: c.TotalGB, ResetDay: c.ResetDay, ResetWeekday: c.ResetWeekday, ResetMax: c.ResetMax}
	if err := db.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	renewalTick(t)
	renewed := readClientTraffic(t, c.Email)
	if renewed.ExpiryTime != next || renewed.ResetCount != 1 || !renewed.Enable {
		t.Fatalf("setup: node did not roll %d to %d: %+v", c.ExpiryTime, next, renewed)
	}
	return c, renewed
}

func TestRenewalAccountingCalendarStops(t *testing.T) {
	for _, weekly := range []bool{false, true} {
		for _, tc := range []struct {
			name        string
			holds       map[string]bool
			backdate    bool
			offset      time.Duration
			wantEnable  bool
			wantRenewed bool
		}{
			{"old master revocation", nil, true, 0, false, false},
			{"new master revocation", map[string]bool{}, true, 0, false, false},
			{"old master stale expiry stop", nil, false, 0, true, true},
			{"new master stop", map[string]bool{}, false, 0, false, true},
			{"new master held expiry", map[string]bool{"cycle": true}, false, 0, true, true},
			// A first period the operator ended mid-cycle: only the held list vouches for it.
			{"new master held unaligned first period", map[string]bool{"cycle": true}, false, time.Hour, true, true},
		} {
			t.Run(fmt.Sprintf("weekly=%v/%s", weekly, tc.name), func(t *testing.T) {
				db := initTrafficTestDB(t)
				c, renewed := calendarRenewal(t, weekly, tc.offset)
				now := time.Now().UnixMilli()
				pushed := c
				pushed.Enable, pushed.UpdatedAt = false, now
				if tc.backdate {
					// Mid-cycle: the next calendar boundary after it is the node's own deadline.
					pushed.ExpiryTime = c.ExpiryTime + (now-c.ExpiryTime)/2
				}
				var push model.Inbound
				if err := db.First(&push, renewed.InboundId).Error; err != nil {
					t.Fatal(err)
				}
				push.Settings = clientsSettings(t, []model.Client{pushed})
				if _, _, err := (&InboundService{FromNodeSync: true, MasterRenewalHolds: tc.holds}).UpdateInbound(&push); err != nil {
					t.Fatal(err)
				}
				wantExpiry := pushed.ExpiryTime
				if tc.wantRenewed {
					wantExpiry = renewed.ExpiryTime
				}
				got := readClientTraffic(t, c.Email)
				if got.Enable != tc.wantEnable || got.ExpiryTime != wantExpiry || got.ResetCount != 1 {
					t.Fatalf("push lifecycle %+v, want enable=%v expiry=%d", got, tc.wantEnable, wantExpiry)
				}
				if tc.holds == nil {
					return
				}
				// A newer master's stop survives the node's own next renewal.
				renewalTick(t)
				if got := readClientTraffic(t, c.Email); got.Enable != tc.wantEnable || got.ExpiryTime <= now {
					t.Fatalf("next tick: %+v, want enable=%v on a live period", got, tc.wantEnable)
				}
			})
		}
	}
}

func TestRenewalAccountingLaggingNodeStops(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mixed bool
		quota bool
	}{
		{"mixed manual stop", true, false},
		{"mixed quota stop", true, true},
		{"peer manual stop", false, false},
		{"peer quota stop", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			lagging := newRenewalNode(t, "lagging")
			var c model.Client
			var old xray.ClientTraffic
			if tc.mixed {
				c, old = renewalFixture(t, 2, time.Minute, lagging.node.Id, 0)
				renewalTick(t)
			} else {
				renewer := lagging.node.Id + 1
				seedNodeRow(t, db, &model.Node{Id: renewer, Name: "n1", Address: "127.0.0.1", Port: 2097, Enable: true, Status: "online"})
				c, old = renewalFixture(t, 2, time.Minute, lagging.node.Id, renewer)
				next := old
				next.ExpiryTime, next.ResetCount, next.Up, next.Down = c.ExpiryTime+renewalMonth, 1, 0, 0
				renewedClient := c
				renewedClient.ExpiryTime = next.ExpiryTime
				syncNodeWithSettings(t, &InboundService{}, renewer, "cycle-1", clientsSettings(t, []model.Client{renewedClient}), next)
			}
			master := readClientTraffic(t, c.Email)
			if master.ResetCount != 1 || master.ExpiryTime <= time.Now().UnixMilli() {
				t.Fatalf("setup: master did not take the new period: %+v", master)
			}
			if tc.quota {
				if err := db.Exec("UPDATE client_traffics SET up = 1000").Error; err != nil {
					t.Fatal(err)
				}
				renewalTick(t)
			} else {
				off := c
				off.Enable, off.ExpiryTime = false, master.ExpiryTime
				if err := db.Model(&model.Inbound{}).Where("1 = 1").Update("settings", clientsSettings(t, []model.Client{off})).Error; err != nil {
					t.Fatal(err)
				}
				for _, sql := range []string{"UPDATE clients SET enable = 0, auto_disabled = 0", "UPDATE client_traffics SET enable = 0"} {
					if err := db.Exec(sql).Error; err != nil {
						t.Fatal(err)
					}
				}
			}
			if readClientTraffic(t, c.Email).Enable {
				t.Fatal("setup: client not stopped")
			}
			lagging.deployed = model.Inbound{Id: 8, Tag: "cycle-0", Settings: clientsSettings(t, []model.Client{c}), ClientStats: []xray.ClientTraffic{old}}
			if got := pushedClient(t, lagging.reconcile(t), c.Email); got.Enable {
				t.Fatalf("reconcile put a lagging node's closed period live over a stop: %+v", got)
			}
		})
	}
}

func TestRenewalAccountingLaggingNodeKeepsStop(t *testing.T) {
	for _, tc := range []struct {
		name  string
		holds map[string]bool
	}{
		{"old master", nil},
		{"new master", map[string]bool{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			c, old := renewalFixture(t, 2, time.Minute, 0)
			var push model.Inbound
			if err := db.First(&push, old.InboundId).Error; err != nil {
				t.Fatal(err)
			}
			// The master already rolled the period and was stopped inside it.
			stopped := c
			stopped.Enable, stopped.ExpiryTime, stopped.UpdatedAt = false, c.ExpiryTime+renewalMonth, time.Now().UnixMilli()
			push.Settings = clientsSettings(t, []model.Client{stopped})
			if _, _, err := (&InboundService{FromNodeSync: true, MasterRenewalHolds: tc.holds}).UpdateInbound(&push); err != nil {
				t.Fatal(err)
			}
			renewalTick(t)
			if got := readClientTraffic(t, c.Email); got.Enable || got.ExpiryTime != stopped.ExpiryTime || got.ResetCount != 1 {
				t.Fatalf("node renewal lifted the master's stop: %+v", got)
			}
		})
	}
}

// A master's expiry stop is only a placeholder: the node's own renewal must lift it.
func TestRenewalAccountingPushedExpiryStopLifts(t *testing.T) {
	for _, tc := range []struct {
		name  string
		holds map[string]bool
	}{
		{"old master stamped after the deadline", nil},
		{"new master held", map[string]bool{"cycle": true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			c, old := renewalFixture(t, 2, time.Minute, 0)
			var push model.Inbound
			if err := db.First(&push, old.InboundId).Error; err != nil {
				t.Fatal(err)
			}
			stopped := c
			stopped.Enable, stopped.UpdatedAt = false, time.Now().UnixMilli()
			push.Settings = clientsSettings(t, []model.Client{stopped})
			if _, _, err := (&InboundService{FromNodeSync: true, MasterRenewalHolds: tc.holds}).UpdateInbound(&push); err != nil {
				t.Fatal(err)
			}
			renewalTick(t)
			if got := readClientTraffic(t, c.Email); !got.Enable || got.ExpiryTime <= time.Now().UnixMilli() || got.ResetCount != 1 {
				t.Fatalf("node renewal left the placeholder stop: %+v", got)
			}
		})
	}
}

// A held expiry is no stop: a node behind it still rolls its own periods from where it is.
func TestRenewalAccountingLaggingNodeUnderHold(t *testing.T) {
	db := initTrafficTestDB(t)
	lagging := newRenewalNode(t, "lagging")
	renewer := lagging.node.Id + 1
	seedNodeRow(t, db, &model.Node{Id: renewer, Name: "n1", Address: "127.0.0.1", Port: 2097, Enable: true, Status: "online"})
	c, old := renewalFixture(t, 3, 3*time.Minute+time.Duration(renewalMonth)*time.Millisecond, lagging.node.Id, renewer)
	// The renewer rolled one period that has itself run out since.
	next := old
	next.ExpiryTime, next.ResetCount = c.ExpiryTime+renewalMonth, 1
	rolled := c
	rolled.ExpiryTime = next.ExpiryTime
	syncNodeWithSettings(t, &InboundService{}, renewer, "cycle-1", clientsSettings(t, []model.Client{rolled}), next)
	renewalTick(t)
	if got := readClientTraffic(t, c.Email); got.Enable || got.ResetCount != 1 || got.ExpiryTime != next.ExpiryTime {
		t.Fatalf("setup: master not holding the rolled period: %+v", got)
	}
	lagging.deployed = model.Inbound{Id: 8, Tag: "cycle-0", Settings: clientsSettings(t, []model.Client{c}), ClientStats: []xray.ClientTraffic{old}}
	if got := pushedClient(t, lagging.reconcile(t), c.Email); got.ExpiryTime != old.ExpiryTime || !got.Enable {
		t.Fatalf("reconcile moved a lagging node off its own period under a hold: %+v", got)
	}
}

// A spent quota only explains a stop nobody recorded: a deliberate one stays off.
func TestRenewalAccountingSpentStopOwner(t *testing.T) {
	for _, tc := range []struct {
		name       string
		claim      bool
		wantEnable bool
	}{
		{"quota stop lifts", false, true},
		{"operator claims the stop", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			useTestRuntimeManager(t).SetLocalRuntimeOverride(&fakeNodeRuntime{})
			c, _ := renewalFixture(t, 2, -time.Hour, 0)
			if err := db.Exec("UPDATE client_traffics SET up = 1000").Error; err != nil {
				t.Fatal(err)
			}
			renewalTick(t)
			if tc.claim {
				if _, _, err := (&ClientService{}).SetClientEnableByEmail(&InboundService{}, c.Email, false); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Exec("UPDATE client_traffics SET expiry_time = ?", time.Now().Add(-time.Minute).UnixMilli()).Error; err != nil {
				t.Fatal(err)
			}
			renewalTick(t)
			if got := readClientTraffic(t, c.Email); got.Enable != tc.wantEnable || got.ResetCount != 1 {
				t.Fatalf("after renewal %+v, want enable=%v", got, tc.wantEnable)
			}
		})
	}
}

// A node spent in its closed period gets the master's stop of the next one: its renewal
// into that period must not lift it. Only an automatic stop of its own period lifts.
func TestRenewalAccountingNodeSpentPeriodStops(t *testing.T) {
	for _, tc := range []struct {
		name       string
		holds      map[string]bool
		autoStops  map[string]bool
		nextPeriod bool
		wantEnable bool
	}{
		{"new master manual stop of next period", map[string]bool{}, map[string]bool{}, true, false},
		{"new master quota stop of next period", map[string]bool{}, map[string]bool{"cycle": true}, true, false},
		{"old master stop of next period", nil, nil, true, false},
		{"new master manual stop of this period", map[string]bool{}, map[string]bool{}, false, false},
		{"new master quota stop of this period", map[string]bool{}, map[string]bool{"cycle": true}, false, true},
		{"old master stop of this spent period", nil, nil, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			age := -time.Hour
			if tc.nextPeriod {
				age = time.Minute
			}
			c, old := renewalFixture(t, 2, age, 0)
			if err := db.Exec("UPDATE client_traffics SET up = 1000").Error; err != nil {
				t.Fatal(err)
			}
			stopped := c
			stopped.Enable, stopped.UpdatedAt = false, time.Now().UnixMilli()
			if tc.nextPeriod {
				stopped.ExpiryTime += renewalMonth
			}
			var push model.Inbound
			if err := db.First(&push, old.InboundId).Error; err != nil {
				t.Fatal(err)
			}
			push.Settings = clientsSettings(t, []model.Client{stopped})
			svc := &InboundService{FromNodeSync: true, MasterRenewalHolds: tc.holds, MasterAutoStops: tc.autoStops}
			if _, _, err := svc.UpdateInbound(&push); err != nil {
				t.Fatal(err)
			}
			if !tc.nextPeriod {
				// The node's own period then closes.
				if err := db.Exec("UPDATE client_traffics SET expiry_time = ?", time.Now().Add(-time.Minute).UnixMilli()).Error; err != nil {
					t.Fatal(err)
				}
			}
			renewalTick(t)
			if got := readClientTraffic(t, c.Email); got.Enable != tc.wantEnable || got.ResetCount != 1 {
				t.Fatalf("after the node's renewal %+v, want enable=%v", got, tc.wantEnable)
			}
		})
	}
}
