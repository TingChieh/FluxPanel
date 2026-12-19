package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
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
	// The node's own period is not adopted, but what it carried is still usage.
	got := readClientTraffic(t, c.Email)
	if got.Enable || got.ExpiryTime != old.ExpiryTime || got.ResetCount != 0 || got.Up != 90 || got.Down != 30 {
		t.Fatalf("manual stop renewed or usage dropped: %+v", got)
	}
	if rec := lookupClientRecord(t, c.Email); rec.Enable {
		t.Fatalf("manual stop lifted on the record: %+v", rec)
	}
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
