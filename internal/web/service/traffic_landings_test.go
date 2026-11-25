package service

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

func TestTrafficLandings_EmptyWithoutAccountsLeavesRawClientsUntouched(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	if err := db.Create(&model.ClientRecord{Email: "solo", UUID: "u1", SubID: "s1", Enable: true}).Error; err != nil {
		t.Fatalf("seed client: %v", err)
	}
	if err := db.Create(&model.TrafficHourly{
		HourBucket: now.Truncate(time.Hour).Unix(), NodeId: 0, Email: "solo", Up: 400, Down: 600,
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	landings, err := svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatalf("GetLandingsPage: %v", err)
	}
	if landings.Total != 0 || landings.PeriodTotal != 0 || landings.HasUnattributedHistory {
		t.Fatalf("unexpected non-empty landings summary: %+v", landings)
	}
	if landings.Landings == nil || len(landings.Landings) != 0 {
		t.Fatalf("landings = %#v, want empty non-nil slice", landings.Landings)
	}
	if landings.Items == nil || len(landings.Items) != 0 {
		t.Fatalf("items = %#v, want empty non-nil slice", landings.Items)
	}

	rawPage, err := svc.GetClientsPage("day", "2026-11-20", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatalf("GetClientsPage: %v", err)
	}
	if rawPage.Total != 1 || rawPage.Items[0].Email != "solo" || rawPage.Items[0].Total != 1000 {
		t.Fatalf("raw clients page affected: %+v", rawPage)
	}
}

func TestTrafficLandings_MatrixAssignedZeroLegacyNoProrationAndNodes(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	if err := db.Create(&model.Node{
		Id: 1, Name: "HK-01", Address: "198.51.100.1", Port: 2053, ApiToken: "t1", Guid: "g1", Enable: true, Status: "online",
	}).Error; err != nil {
		t.Fatalf("seed node: %v", err)
	}

	accAlice := model.ClientAccount{Name: "alice", Enable: true}
	accBob := model.ClientAccount{Name: "bob", Enable: true}
	accIdle := model.ClientAccount{Name: "idle", Enable: true}
	for _, a := range []*model.ClientAccount{&accAlice, &accBob, &accIdle} {
		if err := db.Create(a).Error; err != nil {
			t.Fatalf("seed account %s: %v", a.Name, err)
		}
	}

	// alice has all 3 landings + legacy; bob lacks to-exit-c; idle has only to-exit-a with 0 traffic.
	clients := []model.ClientRecord{
		{Email: "alice", UUID: "ua0", SubID: "sa0", Enable: true, AccountID: &accAlice.Id, LandingTag: "legacy"},
		{Email: "alice__exit-a", UUID: "ua1", SubID: "sa1", Enable: true, AccountID: &accAlice.Id, LandingTag: "to-exit-a"},
		{Email: "alice__exit-b", UUID: "ua2", SubID: "sa2", Enable: true, AccountID: &accAlice.Id, LandingTag: "to-exit-b"},
		{Email: "alice__exit-c", UUID: "ua3", SubID: "sa3", Enable: true, AccountID: &accAlice.Id, LandingTag: "to-exit-c"},
		{Email: "bob__exit-a", UUID: "ub1", SubID: "sb1", Enable: true, AccountID: &accBob.Id, LandingTag: "to-exit-a"},
		{Email: "bob__exit-b", UUID: "ub2", SubID: "sb2", Enable: true, AccountID: &accBob.Id, LandingTag: "to-exit-b"},
		{Email: "idle__exit-a", UUID: "ui1", SubID: "si1", Enable: true, AccountID: &accIdle.Id, LandingTag: "to-exit-a"},
		{Email: "unbound", UUID: "uu1", SubID: "su1", Enable: true},
	}
	if err := db.Create(&clients).Error; err != nil {
		t.Fatalf("seed clients: %v", err)
	}

	h := now.Truncate(time.Hour).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, NodeId: 0, Email: "alice", Up: 100, Down: 300},         // legacy = 400
		{HourBucket: h, NodeId: 0, Email: "alice__exit-a", Up: 200, Down: 400}, // 600
		{HourBucket: h, NodeId: 1, Email: "alice__exit-a", Up: 100, Down: 200}, // +300 on HK-01 -> exit-a = 900
		{HourBucket: h, NodeId: 0, Email: "alice__exit-b", Up: 50, Down: 150},  // 200
		{HourBucket: h, NodeId: 1, Email: "bob__exit-b", Up: 300, Down: 700},   // 1000
		{HourBucket: h, NodeId: 0, Email: "unbound", Up: 5000, Down: 5000},     // excluded from logical accounts matrix
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}
	// Unflushed in-memory delta on node 0 for alice__exit-b (+100 -> exit-b = 300).
	RecordTrafficDelta(now, 0, "alice__exit-b", "", 40, 60)

	UpdateLocalLiveSpeeds(
		now,
		1,
		nil,
		[]*xray.ClientTraffic{
			{Email: "alice__exit-a", Up: 100, Down: 300},
			{Email: "alice__exit-b", Up: 50, Down: 150},
		},
	)

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	res, err := svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatalf("GetLandingsPage: %v", err)
	}

	// alice = 400 (legacy) + 900 (exit-a) + 300 (exit-b) + 0 (exit-c) = 1600; bob = 1000; idle = 0 => periodTotal = 2600.
	if res.PeriodTotal != 2600 || res.Total != 3 || !res.HasUnattributedHistory {
		t.Fatalf("summary mismatch: total=%d periodTotal=%d hasUnattr=%v", res.Total, res.PeriodTotal, res.HasUnattributedHistory)
	}

	wantTags := []string{"to-exit-a", "to-exit-b", "to-exit-c"}
	wantLabels := []string{"exit-a", "exit-b", "exit-c"}
	wantColTotals := []int64{900, 1300, 0}
	if len(res.Landings) != 3 {
		t.Fatalf("landings len = %d, want 3: %+v", len(res.Landings), res.Landings)
	}
	for i := range wantTags {
		col := res.Landings[i]
		if col.Tag != wantTags[i] || col.Label != wantLabels[i] || col.Total != wantColTotals[i] {
			t.Fatalf("landing[%d] = %+v, want tag=%s label=%s total=%d", i, col, wantTags[i], wantLabels[i], wantColTotals[i])
		}
	}

	// Order by traffic DESC: alice (1600), bob (1000), idle (0).
	if res.Items[0].Name != "alice" || res.Items[1].Name != "bob" || res.Items[2].Name != "idle" {
		t.Fatalf("item order = [%s, %s, %s], want [alice, bob, idle]", res.Items[0].Name, res.Items[1].Name, res.Items[2].Name)
	}

	alice := res.Items[0]
	if alice.Total != 1600 || alice.LegacyTotal != 400 || alice.LegacyUp != 100 || alice.LegacyDown != 300 {
		t.Fatalf("alice totals = %+v, want total=1600 legacy=(100,300,400)", alice)
	}
	if alice.UpSpeed != 150 || alice.DownSpeed != 450 {
		t.Fatalf("alice live speed = (%d, %d), want (150, 450)", alice.UpSpeed, alice.DownSpeed)
	}
	// Legacy traffic must NEVER be prorated into landing cells.
	if c := alice.ByLanding["to-exit-a"]; !c.Assigned || c.Total != 900 || c.Up != 300 || c.Down != 600 {
		t.Fatalf("alice exit-a cell = %+v, want assigned=true (300,600,900)", c)
	}
	if c := alice.ByLanding["to-exit-b"]; !c.Assigned || c.Total != 300 || c.Up != 90 || c.Down != 210 {
		t.Fatalf("alice exit-b cell = %+v, want assigned=true (90,210,300)", c)
	}
	if c := alice.ByLanding["to-exit-c"]; !c.Assigned || c.Total != 0 {
		t.Fatalf("alice exit-c cell = %+v, want assigned=true total=0", c)
	}
	// Node breakdown for alice: Local = 400 (legacy) + 600 (exit-a) + 300 (exit-b) = 1300; HK-01 = 300.
	if len(alice.Nodes) != 2 || alice.Nodes[0].NodeId != 0 || alice.Nodes[0].Total != 1300 || alice.Nodes[1].NodeId != 1 || alice.Nodes[1].Total != 300 {
		t.Fatalf("alice nodes = %+v, want Local=1300 HK-01=300", alice.Nodes)
	}

	bob := res.Items[1]
	if bob.LegacyTotal != 0 || bob.Total != 1000 {
		t.Fatalf("bob totals = %+v, want total=1000 legacy=0", bob)
	}
	if c := bob.ByLanding["to-exit-a"]; !c.Assigned || c.Total != 0 {
		t.Fatalf("bob exit-a cell = %+v, want assigned=true total=0", c)
	}
	if c := bob.ByLanding["to-exit-b"]; !c.Assigned || c.Total != 1000 {
		t.Fatalf("bob exit-b cell = %+v, want assigned=true total=1000", c)
	}
	if c := bob.ByLanding["to-exit-c"]; c.Assigned || c.Total != 0 {
		t.Fatalf("bob exit-c cell = %+v, want assigned=false total=0", c)
	}
	if len(bob.Nodes) != 1 || bob.Nodes[0].NodeId != 1 || bob.Nodes[0].NodeName != "HK-01" || bob.Nodes[0].Total != 1000 {
		t.Fatalf("bob nodes = %+v, want [HK-01=1000]", bob.Nodes)
	}

	idle := res.Items[2]
	if idle.Nodes == nil || len(idle.Nodes) != 0 {
		t.Fatalf("idle nodes = %#v, want empty non-nil slice", idle.Nodes)
	}
	if c := idle.ByLanding["to-exit-a"]; !c.Assigned || c.Total != 0 {
		t.Fatalf("idle exit-a = %+v, want assigned=true total=0", c)
	}
	if c := idle.ByLanding["to-exit-b"]; c.Assigned {
		t.Fatalf("idle exit-b = %+v, want assigned=false", c)
	}
}

func TestTrafficLandings_DayWeekMonthAnchorAndCutoffBoundaries(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "Asia/Shanghai")

	loc, _ := time.LoadLocation("Asia/Shanghai")
	now := time.Date(2026, 11, 20, 15, 0, 0, 0, loc)
	// cutoffDate = 2026-08-22. Week of 2026-08-22 is 2026-08-17..2026-08-23.
	acc := model.ClientAccount{Name: "alice", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatalf("seed account: %v", err)
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice", UUID: "u0", SubID: "s0", Enable: true, AccountID: &acc.Id, LandingTag: "legacy"},
		{Email: "alice__exit-a", UUID: "u1", SubID: "s1", Enable: true, AccountID: &acc.Id, LandingTag: "to-exit-a"},
	}).Error; err != nil {
		t.Fatalf("seed clients: %v", err)
	}

	// Daily rows before cutoff (2026-08-21) + an overlapping stale daily on cutoff (2026-08-22) that must be ignored.
	if err := db.Create(&[]model.TrafficDaily{
		{Date: "2026-08-05", NodeId: 0, Email: "alice", Up: 50, Down: 50},             // same month, earlier week
		{Date: "2026-08-21", NodeId: 0, Email: "alice", Up: 100, Down: 200},           // in week (< cutoff)
		{Date: "2026-08-22", NodeId: 0, Email: "alice__exit-a", Up: 9999, Down: 9999}, // stale overlap on cutoff: must NOT be double counted
	}).Error; err != nil {
		t.Fatalf("seed daily: %v", err)
	}
	hCutoff := time.Date(2026, 8, 22, 10, 0, 0, 0, loc).Unix()
	if err := db.Create(&model.TrafficHourly{
		HourBucket: hCutoff, NodeId: 0, Email: "alice__exit-a", Up: 300, Down: 400,
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}

	// Day on 2026-08-22: only hourly exit-a = 700, no legacy in this day window.
	dayRes, err := svc.GetLandingsPage("day", "2026-08-22", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatalf("day: %v", err)
	}
	if dayRes.PeriodTotal != 700 || dayRes.HasUnattributedHistory || dayRes.Items[0].ByLanding["to-exit-a"].Total != 700 {
		t.Fatalf("day mismatch: %+v", dayRes)
	}

	// Week of 2026-08-22: daily 08-21 legacy (300) + hourly 08-22 exit-a (700) = 1000.
	weekRes, err := svc.GetLandingsPage("week", "2026-08-22", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatalf("week: %v", err)
	}
	if weekRes.PeriodTotal != 1000 || !weekRes.HasUnattributedHistory || weekRes.Items[0].LegacyTotal != 300 || weekRes.Items[0].ByLanding["to-exit-a"].Total != 700 {
		t.Fatalf("week mismatch: %+v", weekRes)
	}

	// Month of 2026-08: daily 08-05 legacy (100) + daily 08-21 legacy (300) + hourly 08-22 exit-a (700) = 1100.
	monthRes, err := svc.GetLandingsPage("month", "2026-08-22", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatalf("month: %v", err)
	}
	if monthRes.PeriodTotal != 1100 || monthRes.Items[0].LegacyTotal != 400 || monthRes.Items[0].ByLanding["to-exit-a"].Total != 700 {
		t.Fatalf("month mismatch: %+v", monthRes)
	}
}

func TestTrafficLandings_SearchSortActiveOnlyPaginationAndZeroNPlusOne(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	h := now.Truncate(time.Hour).Unix()

	// Seed 12 logical accounts * 3 landings = 36 child emails.
	for i := range 12 {
		acc := model.ClientAccount{Name: fmt.Sprintf("user-%02d", i), Enable: true}
		if err := db.Create(&acc).Error; err != nil {
			t.Fatalf("seed account %d: %v", i, err)
		}
		for _, tag := range []string{"to-exit-a", "to-exit-b", "to-exit-c"} {
			em := fmt.Sprintf("user-%02d__%s", i, strings.TrimPrefix(tag, "to-"))
			if err := db.Create(&model.ClientRecord{
				Email: em, UUID: em, SubID: em, Enable: true, AccountID: &acc.Id, LandingTag: tag,
			}).Error; err != nil {
				t.Fatalf("seed client %s: %v", em, err)
			}
			// Keep user-10 and user-11 at 0 traffic to test activeOnly.
			if i < 10 {
				if err := db.Create(&model.TrafficHourly{
					HourBucket: h, NodeId: 0, Email: em, Up: int64((i + 1) * 10), Down: int64((i + 1) * 20),
				}).Error; err != nil {
					t.Fatalf("seed hourly %s: %v", em, err)
				}
			}
		}
	}
	// Give user-10 live speed so sort=speed puts it first and activeOnly=true includes it.
	UpdateNodeLiveSpeeds(
		now,
		map[int]LiveSpeed{1: {Up: 500, Down: 1500}},
		map[int]map[string]LiveSpeed{1: {"user-10__exit-a": {Up: 500, Down: 1500}}},
	)

	var hourlyQueries atomic.Int32
	const cbName = "test:count_landings_hourly_queries"
	countHourly := func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "traffic_hourlies") {
			hourlyQueries.Add(1)
		}
	}
	if err := db.Callback().Query().After("gorm:query").Register(cbName, countHourly); err != nil {
		t.Fatalf("register query callback: %v", err)
	}
	if err := db.Callback().Row().After("gorm:row").Register(cbName, countHourly); err != nil {
		t.Fatalf("register row callback: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Callback().Query().Remove(cbName)
		_ = db.Callback().Row().Remove(cbName)
	})

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	page1, err := svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 4)
	if err != nil {
		t.Fatalf("page1: %v", err)
	}
	if got := hourlyQueries.Load(); got != 1 {
		t.Fatalf("traffic_hourlies query count for 12 accounts (36 children) = %d, want 1 (zero N+1)", got)
	}
	if page1.Total != 12 || len(page1.Items) != 4 || page1.Items[0].Name != "user-09" {
		t.Fatalf("page1 = total:%d len:%d top:%s, want total:12 len:4 top:user-09", page1.Total, len(page1.Items), page1.Items[0].Name)
	}

	speedActive, err := svc.GetLandingsPage("day", "2026-11-20", "", "speed", true, 1, 5)
	if err != nil {
		t.Fatalf("speedActive: %v", err)
	}
	if speedActive.Total != 11 || speedActive.Items[0].Name != "user-10" || speedActive.Items[0].DownSpeed != 1500 {
		t.Fatalf("speedActive = total:%d top:%+v, want total:11 top:user-10", speedActive.Total, speedActive.Items[0])
	}

	searched, err := svc.GetLandingsPage("day", "2026-11-20", "USER-11", "traffic", false, 1, 10)
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if searched.Total != 1 || len(searched.Items) != 1 || searched.Items[0].Name != "user-11" {
		t.Fatalf("search result = %+v, want [user-11]", searched.Items)
	}
	// PeriodTotal stays full-window total even when filtered by search.
	if searched.PeriodTotal != page1.PeriodTotal {
		t.Fatalf("searched PeriodTotal = %d, want full-window %d", searched.PeriodTotal, page1.PeriodTotal)
	}
}

func TestTrafficAccountDetail_SeriesLandingsNodesChildrenQuotaGlobalMaxAndZeroNPlusOne(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	if err := db.Create(&model.Node{
		Id: 1, Name: "HK-01", Address: "198.51.100.1", Port: 2053, ApiToken: "t1", Guid: "g1", Enable: true, Status: "online",
	}).Error; err != nil {
		t.Fatalf("seed node: %v", err)
	}

	accAlice := model.ClientAccount{
		Name:       "alice",
		Enable:     true,
		TotalGB:    10000,
		ExpiryTime: now.Add(48 * time.Hour).UnixMilli(),
		Group:      "vip",
		Comment:    "Primary user",
	}
	accBob := model.ClientAccount{Name: "bob", Enable: true}
	if err := db.Create(&accAlice).Error; err != nil {
		t.Fatalf("seed alice: %v", err)
	}
	if err := db.Create(&accBob).Error; err != nil {
		t.Fatalf("seed bob: %v", err)
	}

	cLegacy := model.ClientRecord{Email: "alice", UUID: "u0", SubID: "s0", Enable: true, AccountID: &accAlice.Id, LandingTag: "legacy"}
	cExitA := model.ClientRecord{Email: "alice__exit-a", UUID: "u1", SubID: "s1", Enable: true, AccountID: &accAlice.Id, LandingTag: "to-exit-a"}
	cExitB := model.ClientRecord{Email: "alice__exit-b", UUID: "u2", SubID: "s2", Enable: true, AccountID: &accAlice.Id, LandingTag: "to-exit-b"}
	cBobC := model.ClientRecord{Email: "bob__exit-c", UUID: "u3", SubID: "s3", Enable: true, AccountID: &accBob.Id, LandingTag: "to-exit-c"}
	for _, c := range []*model.ClientRecord{&cLegacy, &cExitA, &cExitB, &cBobC} {
		if err := db.Create(c).Error; err != nil {
			t.Fatalf("seed client %s: %v", c.Email, err)
		}
	}
	if err := db.Create(&[]model.ClientInbound{
		{ClientId: cExitA.Id, InboundId: 1},
		{ClientId: cExitB.Id, InboundId: 2},
	}).Error; err != nil {
		t.Fatalf("seed client_inbounds: %v", err)
	}

	// Cumulative quota rows + client_global_traffics MAX overlay (fresh wins, stale ignored).
	if err := db.Create(&[]xray.ClientTraffic{
		{Email: "alice", Enable: true, Up: 100, Down: 200},
		{Email: "alice__exit-a", Enable: true, Up: 400, Down: 600},
		{Email: "alice__exit-b", Enable: true, Up: 300, Down: 500},
	}).Error; err != nil {
		t.Fatalf("seed client_traffics: %v", err)
	}
	if err := db.Create(&[]model.ClientGlobalTraffic{
		{MasterGuid: "master-1", Email: "alice__exit-a", Up: 1000, Down: 2000, UpdatedAt: time.Now().UnixMilli()},
		{MasterGuid: "master-stale", Email: "alice__exit-b", Up: 99999, Down: 99999, UpdatedAt: 1},
	}).Error; err != nil {
		t.Fatalf("seed client_global_traffics: %v", err)
	}

	h1 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC).Unix()
	h2 := time.Date(2026, 11, 20, 11, 0, 0, 0, time.UTC).Unix()
	prevH := time.Date(2026, 11, 19, 10, 0, 0, 0, time.UTC).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h1, NodeId: 0, Email: "alice", Up: 50, Down: 150},             // 200 legacy
		{HourBucket: h1, NodeId: 0, Email: "alice__exit-a", Up: 100, Down: 200},    // 300 exit-a
		{HourBucket: h2, NodeId: 1, Email: "alice__exit-a", Up: 200, Down: 300},    // 500 exit-a on HK-01
		{HourBucket: h2, NodeId: 0, Email: "alice__exit-b", Up: 100, Down: 100},    // 200 exit-b
		{HourBucket: prevH, NodeId: 0, Email: "alice__exit-a", Up: 250, Down: 250}, // prev = 500
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}
	RecordTrafficDelta(time.Date(2026, 11, 20, 11, 30, 0, 0, time.UTC), 1, "alice__exit-b", "", 50, 50) // +100 exit-b on HK-01

	UpdateNodeLiveSpeeds(
		now,
		map[int]LiveSpeed{1: {Up: 200, Down: 600}},
		map[int]map[string]LiveSpeed{1: {"alice__exit-a": {Up: 200, Down: 600}}},
	)

	var hourlyQueries atomic.Int32
	const cbName = "test:count_account_detail_hourly_queries"
	countHourly := func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "traffic_hourlies") {
			hourlyQueries.Add(1)
		}
	}
	if err := db.Callback().Query().After("gorm:query").Register(cbName, countHourly); err != nil {
		t.Fatalf("register query callback: %v", err)
	}
	if err := db.Callback().Row().After("gorm:row").Register(cbName, countHourly); err != nil {
		t.Fatalf("register row callback: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Callback().Query().Remove(cbName)
		_ = db.Callback().Row().Remove(cbName)
	})

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	detail, err := svc.GetAccountDetail(accAlice.Id, "day", "2026-11-20")
	if err != nil {
		t.Fatalf("GetAccountDetail: %v", err)
	}
	// Current bucket+email (1) + prev scalar (1) + by-node (1) = 3 queries regardless of child count.
	if got := hourlyQueries.Load(); got != 3 {
		t.Fatalf("traffic_hourlies query count = %d, want 3", got)
	}

	// Current total: 200 (legacy) + 800 (exit-a) + 300 (exit-b) = 1300; prev = 500 => +160%.
	if detail.Name != "alice" || detail.Summary.Total != 1300 || detail.Summary.PrevTotal != 500 {
		t.Fatalf("summary mismatch: %+v", detail.Summary)
	}
	if detail.Summary.ChangePct == nil || *detail.Summary.ChangePct != 160 {
		t.Fatalf("changePct = %v, want 160", detail.Summary.ChangePct)
	}
	if !detail.HasUnattributedHistory || detail.LegacyTotal != 200 {
		t.Fatalf("legacy mismatch: has=%v total=%d", detail.HasUnattributedHistory, detail.LegacyTotal)
	}
	if detail.UpSpeed != 200 || detail.DownSpeed != 600 {
		t.Fatalf("live speed = (%d, %d), want (200, 600)", detail.UpSpeed, detail.DownSpeed)
	}

	// Landing breakdown includes assigned to-exit-a (800), to-exit-b (300), and unassigned to-exit-c (0).
	if len(detail.Landings) != 3 {
		t.Fatalf("landings len = %d, want 3: %+v", len(detail.Landings), detail.Landings)
	}
	if detail.Landings[0].Tag != "to-exit-a" || !detail.Landings[0].Assigned || detail.Landings[0].Total != 800 || detail.Landings[0].DownSpeed != 600 {
		t.Fatalf("landing[0] = %+v", detail.Landings[0])
	}
	if detail.Landings[1].Tag != "to-exit-b" || !detail.Landings[1].Assigned || detail.Landings[1].Total != 300 {
		t.Fatalf("landing[1] = %+v", detail.Landings[1])
	}
	if detail.Landings[2].Tag != "to-exit-c" || detail.Landings[2].Assigned || detail.Landings[2].Total != 0 {
		t.Fatalf("landing[2] = %+v, want unassigned to-exit-c", detail.Landings[2])
	}

	// Bucket-by-bucket sum across LandingSeries must equal total Series.
	if len(detail.Series) != 24 || len(detail.LandingSeries) != 3 {
		t.Fatalf("series len=%d landingSeries len=%d, want 24 and 3 (exit-a, exit-b, legacy)", len(detail.Series), len(detail.LandingSeries))
	}
	for i := range detail.Series {
		var sumUp, sumDown, sumTotal int64
		for _, ls := range detail.LandingSeries {
			sumUp += ls.Series[i].Up
			sumDown += ls.Series[i].Down
			sumTotal += ls.Series[i].Total
		}
		if sumUp != detail.Series[i].Up || sumDown != detail.Series[i].Down || sumTotal != detail.Series[i].Total {
			t.Fatalf("bucket %d sum (%d,%d,%d) != total series (%d,%d,%d)",
				i, sumUp, sumDown, sumTotal, detail.Series[i].Up, detail.Series[i].Down, detail.Series[i].Total)
		}
	}

	// Node breakdown: Local = 200 + 300 + 200 = 700; HK-01 = 500 + 100 = 600.
	if len(detail.Nodes) != 2 || detail.Nodes[0].NodeId != 0 || detail.Nodes[0].Total != 700 || detail.Nodes[1].NodeId != 1 || detail.Nodes[1].Total != 600 {
		t.Fatalf("nodes = %+v, want Local=700 HK-01=600", detail.Nodes)
	}

	// Shared quota uses MAX overlay: legacy(100,200) + exit-a(max(400,1000)=1000, max(600,2000)=2000) + exit-b(300,500; stale ignored)
	// => UsedUp=1400, UsedDown=2700, UsedTotal=4100, Remaining=5900, Depleted=false.
	if detail.Quota.UsedUp != 1400 || detail.Quota.UsedDown != 2700 || detail.Quota.UsedTotal != 4100 || detail.Quota.Remaining != 5900 || detail.Quota.Depleted {
		t.Fatalf("quota summary = %+v, want used=(1400,2700,4100) remaining=5900 depleted=false", detail.Quota)
	}

	if len(detail.Children) != 3 {
		t.Fatalf("children len = %d, want 3", len(detail.Children))
	}
	byChild := make(map[string]TrafficAccountChildItem, len(detail.Children))
	for _, ch := range detail.Children {
		byChild[ch.Email] = ch
	}
	if ch := byChild["alice__exit-a"]; ch.PeriodTotal != 800 || ch.QuotaTotal != 3000 || !reflect.DeepEqual(ch.InboundIds, []int{1}) {
		t.Fatalf("child alice__exit-a = %+v, want periodTotal=800 quotaTotal=3000 inboundIds=[1]", ch)
	}
	if ch := byChild["alice"]; !ch.IsLegacy || ch.PeriodTotal != 200 || ch.QuotaTotal != 300 {
		t.Fatalf("child alice legacy = %+v, want isLegacy=true periodTotal=200 quotaTotal=300", ch)
	}

	// Account with zero bound children still returns a valid detail response without SQL errors.
	accEmpty := model.ClientAccount{Name: "empty-acc", Enable: true, TotalGB: 2048}
	if err := db.Create(&accEmpty).Error; err != nil {
		t.Fatalf("seed empty-acc: %v", err)
	}
	emptyDetail, err := svc.GetAccountDetail(accEmpty.Id, "week", "2026-11-20")
	if err != nil {
		t.Fatalf("GetAccountDetail(empty): %v", err)
	}
	if emptyDetail.Summary.Total != 0 || len(emptyDetail.Series) != 7 || len(emptyDetail.Children) != 0 || emptyDetail.Quota.Remaining != 2048 {
		t.Fatalf("unexpected empty account detail: %+v", emptyDetail)
	}
	if len(emptyDetail.Landings) != 3 || emptyDetail.Landings[0].Assigned {
		t.Fatalf("empty account landings = %+v, want 3 unassigned landings", emptyDetail.Landings)
	}
}

func TestTrafficLandings_RejectsReassigningLegacyChildWithHistoryToConcreteLanding(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	acc := model.ClientAccount{Name: "alice", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatalf("seed account: %v", err)
	}
	if err := db.Create(&model.ClientRecord{
		Email: "alice", UUID: "u0", SubID: "s0", Enable: true, AccountID: &acc.Id, LandingTag: "legacy",
	}).Error; err != nil {
		t.Fatalf("seed legacy client: %v", err)
	}
	if err := db.Create(&model.TrafficHourly{
		HourBucket: now.Truncate(time.Hour).Unix(), NodeId: 0, Email: "alice", Up: 40, Down: 60,
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	accSvc := &AccountService{}
	_, _, err := accSvc.BindClients(nil, nil, acc.Id, ClientAccountBindRequest{
		Emails:     []string{"alice"},
		LandingTag: "to-exit-a",
	})
	if !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
		t.Fatalf("BindClients(legacy with history -> to-exit-a) err = %v, want ErrLandingTagReassignmentWithHistory", err)
	}

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	res, err := svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatalf("GetLandingsPage: %v", err)
	}
	if !res.HasUnattributedHistory || res.Items[0].LegacyTotal != 100 || len(res.Landings) != 0 {
		t.Fatalf("historical traffic was reclassified: %+v", res)
	}
}

func TestTrafficLandings_ProtectsConcreteLandingToLegacyAndClearUnbindTransitions(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	h := now.Truncate(time.Hour).Unix()
	acc := model.ClientAccount{Name: "alice", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatalf("seed account: %v", err)
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice__exit-a", UUID: "u1", SubID: "s1", Enable: true, AccountID: &acc.Id, LandingTag: "to-exit-a"},
		{Email: "alice__exit-zero", UUID: "u2", SubID: "s2", Enable: true, AccountID: &acc.Id, LandingTag: "to-exit-b"},
		{Email: "alice", UUID: "u0", SubID: "s0", Enable: true, AccountID: &acc.Id, LandingTag: "legacy"},
	}).Error; err != nil {
		t.Fatalf("seed clients: %v", err)
	}
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, NodeId: 0, Email: "alice__exit-a", Up: 40, Down: 60},
		{HourBucket: h, NodeId: 0, Email: "alice", Up: 10, Down: 20},
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	accSvc := &AccountService{}

	// 1) Concrete landing with history -> legacy / empty via BindClients must be rejected.
	for _, targetTag := range []string{"legacy", ""} {
		_, _, err := accSvc.BindClients(nil, nil, acc.Id, ClientAccountBindRequest{
			Emails:         []string{"alice__exit-a"},
			LandingByEmail: map[string]string{" alice__exit-a ": targetTag},
		})
		if !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
			t.Fatalf("BindClients(to-exit-a -> %q) err = %v, want ErrLandingTagReassignmentWithHistory", targetTag, err)
		}
	}
	if _, _, err := accSvc.BindClients(nil, nil, acc.Id, ClientAccountBindRequest{
		Emails:     []string{"alice__exit-a"},
		LandingTag: "legacy",
	}); !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
		t.Fatalf("BindClients(default LandingTag=legacy) err = %v, want ErrLandingTagReassignmentWithHistory", err)
	}

	// 2) UnbindClients with ClearLandingTag=true on concrete landing with history must be rejected.
	if _, err := accSvc.UnbindClients(acc.Id, ClientAccountUnbindRequest{
		Emails:          []string{"alice__exit-a"},
		ClearLandingTag: true,
	}); !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
		t.Fatalf("UnbindClients(ClearLandingTag=true on exit-a with history) err = %v, want ErrLandingTagReassignmentWithHistory", err)
	}

	// Verify exact attribution remained intact after rejected mutations.
	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	res, err := svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatalf("GetLandingsPage: %v", err)
	}
	if c := res.Items[0].ByLanding["to-exit-a"]; !c.Assigned || c.Total != 100 {
		t.Fatalf("exit-a attribution lost: %+v", c)
	}
	if res.Items[0].LegacyTotal != 30 {
		t.Fatalf("legacyTotal = %d, want 30 (exit-a must not leak into legacy)", res.Items[0].LegacyTotal)
	}

	// 3) Permitted unbind paths:
	// (a) Unbind concrete child with ClearLandingTag=false preserves landing_tag, and re-bind restores attribution.
	affected, err := accSvc.UnbindClients(acc.Id, ClientAccountUnbindRequest{
		Emails:          []string{"alice__exit-a"},
		ClearLandingTag: false,
	})
	if err != nil || affected != 1 {
		t.Fatalf("UnbindClients(ClearLandingTag=false) = (%d, %v), want (1, nil)", affected, err)
	}
	var recAfterUnbind model.ClientRecord
	if err := db.Where("email = ?", "alice__exit-a").First(&recAfterUnbind).Error; err != nil {
		t.Fatal(err)
	}
	if recAfterUnbind.AccountID != nil || recAfterUnbind.LandingTag != "to-exit-a" {
		t.Fatalf("after unbind(keep tag) = accountId:%v landingTag:%q, want nil / to-exit-a", recAfterUnbind.AccountID, recAfterUnbind.LandingTag)
	}
	if _, _, err := accSvc.BindClients(nil, nil, acc.Id, ClientAccountBindRequest{
		Emails: []string{"alice__exit-a"},
	}); err != nil {
		t.Fatalf("re-bind alice__exit-a preserving tag failed: %v", err)
	}
	resAfterRebind, err := svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatal(err)
	}
	if c := resAfterRebind.Items[0].ByLanding["to-exit-a"]; !c.Assigned || c.Total != 100 {
		t.Fatalf("re-bound exit-a = %+v, want assigned=true total=100", c)
	}

	// (b) Unbind zero-traffic concrete child with ClearLandingTag=true is allowed.
	if affected, err := accSvc.UnbindClients(acc.Id, ClientAccountUnbindRequest{
		Emails:          []string{"alice__exit-zero"},
		ClearLandingTag: true,
	}); err != nil || affected != 1 {
		t.Fatalf("UnbindClients(ClearLandingTag=true on zero-traffic child) = (%d, %v), want (1, nil)", affected, err)
	}
	var zeroRec model.ClientRecord
	if err := db.Where("email = ?", "alice__exit-zero").First(&zeroRec).Error; err != nil {
		t.Fatal(err)
	}
	if zeroRec.AccountID != nil || zeroRec.LandingTag != "" {
		t.Fatalf("zero-traffic child after clear unbind = accountId:%v landingTag:%q, want nil / empty", zeroRec.AccountID, zeroRec.LandingTag)
	}

	// (c) Unbind legacy child with history and ClearLandingTag=true stays in legacy bucket, so allowed.
	if affected, err := accSvc.UnbindClients(acc.Id, ClientAccountUnbindRequest{
		Emails:          []string{"alice"},
		ClearLandingTag: true,
	}); err != nil || affected != 1 {
		t.Fatalf("UnbindClients(ClearLandingTag=true on legacy child) = (%d, %v), want (1, nil)", affected, err)
	}
}

func TestTrafficLandings_ConcurrentFlushAndLandingReassignStayConsistent(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	StartTrafficWriter()
	t.Cleanup(StopTrafficWriter)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	acc := model.ClientAccount{Name: "alice", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatalf("seed account: %v", err)
	}
	if err := db.Create(&model.ClientRecord{
		Email: "alice__exit-a", UUID: "u1", SubID: "s1", Enable: true, AccountID: &acc.Id, LandingTag: "to-exit-a",
	}).Error; err != nil {
		t.Fatalf("seed client: %v", err)
	}

	accSvc := &AccountService{}
	for round := range 5 {
		// Seed unflushed in-memory delta and race FlushTrafficLedger against landing reassignment attempts.
		RecordTrafficDelta(now.Add(time.Duration(round)*time.Hour), 0, "alice__exit-a", "", 50, 50)

		var wg sync.WaitGroup
		var bindErrs [4]error
		wg.Add(5)
		go func() {
			defer wg.Done()
			_ = FlushTrafficLedger()
		}()
		for i := range 4 {
			go func(idx int) {
				defer wg.Done()
				if idx%2 == 0 {
					_, _, bindErrs[idx] = accSvc.BindClients(nil, nil, acc.Id, ClientAccountBindRequest{
						Emails:         []string{"alice__exit-a"},
						LandingByEmail: map[string]string{"alice__exit-a": "legacy"},
					})
				} else {
					_, bindErrs[idx] = accSvc.UnbindClients(acc.Id, ClientAccountUnbindRequest{
						Emails:          []string{"alice__exit-a"},
						ClearLandingTag: true,
					})
				}
			}(i)
		}
		wg.Wait()

		for i, err := range bindErrs {
			if !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
				t.Fatalf("round %d concurrent op %d err = %v, want ErrLandingTagReassignmentWithHistory", round, i, err)
			}
		}
	}
	var rec model.ClientRecord
	if err := db.Where("email = ?", "alice__exit-a").First(&rec).Error; err != nil {
		t.Fatal(err)
	}
	if rec.AccountID == nil || *rec.AccountID != acc.Id || rec.LandingTag != "to-exit-a" {
		t.Fatalf("record mutated under concurrency: accountId=%v landingTag=%q", rec.AccountID, rec.LandingTag)
	}
}

func TestTrafficLandings_HugePageNumberDoesNotOverflowOrPanic(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	acc := model.ClientAccount{Name: "alice", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatalf("seed account: %v", err)
	}

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	for _, page := range []int{math.MaxInt/25 + 2, math.MaxInt} {
		res, err := svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, page, 25)
		if err != nil {
			t.Fatalf("GetLandingsPage(page=%d): %v", page, err)
		}
		if res.Total != 1 || len(res.Items) != 0 {
			t.Fatalf("page=%d result = total:%d items:%d, want total:1 items:0", page, res.Total, len(res.Items))
		}
	}
}

func TestTrafficLandings_RejectsCaseOnlyLandingTagRewriteWithHistory(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	h := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC).Unix()

	acc := model.ClientAccount{Name: "alice", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatalf("seed account: %v", err)
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice__exit-a", UUID: "u1", SubID: "s1", Enable: true, AccountID: &acc.Id, LandingTag: "to-exit-a"},
		{Email: "alice__exit-zero", UUID: "u2", SubID: "s2", Enable: true, AccountID: &acc.Id, LandingTag: "to-exit-b"},
	}).Error; err != nil {
		t.Fatalf("seed clients: %v", err)
	}
	if err := db.Create(&model.TrafficHourly{
		HourBucket: h, NodeId: 0, Email: "alice__exit-a", Up: 40, Down: 60,
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	accSvc := &AccountService{}
	_, _, err := accSvc.BindClients(nil, nil, acc.Id, ClientAccountBindRequest{
		Emails:         []string{"alice__exit-a"},
		LandingByEmail: map[string]string{"alice__exit-a": "to-Exit-a"},
	})
	if !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
		t.Fatalf("BindClients(to-exit-a -> to-Exit-a) err = %v, want ErrLandingTagReassignmentWithHistory", err)
	}

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	res, err := svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatal(err)
	}
	if c := res.Items[0].ByLanding["to-exit-a"]; !c.Assigned || c.Total != 100 {
		t.Fatalf("to-exit-a attribution altered: %+v", res.Items[0].ByLanding)
	}
	if _, exists := res.Items[0].ByLanding["to-Exit-a"]; exists {
		t.Fatalf("unexpected case-variant column to-Exit-a: %+v", res.Items[0].ByLanding)
	}

	// Zero-traffic child may still update casing freely.
	if _, _, err := accSvc.BindClients(nil, nil, acc.Id, ClientAccountBindRequest{
		Emails:         []string{"alice__exit-zero"},
		LandingByEmail: map[string]string{"alice__exit-zero": "to-Exit-b"},
	}); err != nil {
		t.Fatalf("zero-traffic case update failed: %v", err)
	}
}

func TestTrafficLandings_HistoryProbeUsesEmailIndex(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	var plans []struct {
		Detail string `gorm:"column:detail"`
	}
	if err := db.Raw("EXPLAIN QUERY PLAN SELECT 1 FROM traffic_hourlies WHERE email = ? AND (up > 0 OR down > 0) LIMIT 1", "alice__exit-a").Scan(&plans).Error; err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN: %v", err)
	}
	usedIdx := false
	for _, p := range plans {
		if strings.Contains(p.Detail, "idx_traffic_hourly_email") {
			usedIdx = true
		}
	}
	if !usedIdx {
		t.Fatalf("expected idx_traffic_hourly_email in query plan, got %+v", plans)
	}
}
