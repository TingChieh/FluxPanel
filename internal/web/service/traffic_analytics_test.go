package service

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/gorm"
)

func setPanelTimeLocationForTest(t *testing.T, tz string) {
	t.Helper()
	var s SettingService
	if err := s.saveSetting("timeLocation", tz); err != nil {
		t.Fatalf("saveSetting(timeLocation, %q): %v", tz, err)
	}
}

func TestTrafficAnalytics_DayPeriodHandlesDST23hAnd25h(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "America/New_York")

	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("load tz: %v", err)
	}

	// 2026-03-08 is US spring-forward (23 hours); 2026-11-01 is fall-back (25 hours).
	springHour := time.Date(2026, 3, 8, 3, 0, 0, 0, loc).UTC().Unix()
	fallFirst1AM := time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC).Unix()  // 01:00 EDT
	fallSecond1AM := time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC).Unix() // 01:00 EST

	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: springHour, NodeId: 0, Email: "alice", Up: 100, Down: 200},
		{HourBucket: fallFirst1AM, NodeId: 0, Email: "alice", Up: 300, Down: 400},
		{HourBucket: fallSecond1AM, NodeId: 0, Email: "alice", Up: 500, Down: 600},
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	svc := TrafficAnalyticsService{
		nowFn: func() time.Time { return time.Date(2026, 3, 10, 12, 0, 0, 0, loc) },
	}
	springRes, err := svc.GetOverview("day", "2026-03-08")
	if err != nil {
		t.Fatalf("spring overview: %v", err)
	}
	if len(springRes.Series) != 23 {
		t.Fatalf("spring-forward day buckets = %d, want 23", len(springRes.Series))
	}
	if springRes.Summary.TotalUp != 100 || springRes.Summary.TotalDown != 200 {
		t.Fatalf("spring total = (%d, %d), want (100, 200)", springRes.Summary.TotalUp, springRes.Summary.TotalDown)
	}

	svc.nowFn = func() time.Time { return time.Date(2026, 11, 5, 12, 0, 0, 0, loc) }
	fallRes, err := svc.GetOverview("day", "2026-11-01")
	if err != nil {
		t.Fatalf("fall overview: %v", err)
	}
	if len(fallRes.Series) != 25 {
		t.Fatalf("fall-back day buckets = %d, want 25", len(fallRes.Series))
	}
	if fallRes.Summary.TotalUp != 800 || fallRes.Summary.TotalDown != 1000 {
		t.Fatalf("fall total = (%d, %d), want (800, 1000)", fallRes.Summary.TotalUp, fallRes.Summary.TotalDown)
	}
}

func TestTrafficAnalytics_WeekAndMonthCross90DayCutoffNoDoubleCount(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "Asia/Shanghai")

	loc, _ := time.LoadLocation("Asia/Shanghai")
	now := time.Date(2026, 11, 20, 15, 0, 0, 0, loc)
	// cutoffDate = 2026-08-22 (Saturday). Natural week containing 2026-08-22 is 2026-08-17 (Mon) .. 2026-08-23 (Sun).
	cutoffDate, _ := TrafficHourlyCutoffDate(now, loc)
	if cutoffDate != "2026-08-22" {
		t.Fatalf("unexpected cutoff %s", cutoffDate)
	}

	// Put 2026-08-21 in traffic_dailies, and ALSO a stale overlapping row for 2026-08-22 in dailies
	// plus real hourly data for 2026-08-22 in traffic_hourlies — cutoff rule must strictly read 2026-08-22 from hourlies only.
	if err := db.Create(&[]model.TrafficDaily{
		{Date: "2026-08-21", NodeId: 0, Email: "alice", Up: 100, Down: 200},
		{Date: "2026-08-22", NodeId: 0, Email: "alice", Up: 9999, Down: 9999},
		// Previous week 2026-08-10..2026-08-16 for changePct check (prevTotal = 1000).
		{Date: "2026-08-12", NodeId: 0, Email: "alice", Up: 400, Down: 600},
	}).Error; err != nil {
		t.Fatalf("seed daily: %v", err)
	}
	hCutoff := time.Date(2026, 8, 22, 10, 0, 0, 0, loc).Unix()
	if err := db.Create(&model.TrafficHourly{
		HourBucket: hCutoff, NodeId: 0, Email: "alice", Up: 300, Down: 400,
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}
	// Unflushed in-memory delta on 2026-08-23 (within week, >= cutoffDate).
	RecordTrafficDelta(time.Date(2026, 8, 23, 9, 15, 0, 0, loc), 0, "alice", "", 200, 300)

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	res, err := svc.GetOverview("week", "2026-08-22")
	if err != nil {
		t.Fatalf("week overview: %v", err)
	}
	if len(res.Series) != 7 {
		t.Fatalf("week series len = %d, want 7", len(res.Series))
	}
	// Total = (100+200) + (300+400) + (200+300) = 1500. Prev = 1000 => +50%.
	if res.Summary.Total != 1500 {
		t.Fatalf("week total = %d, want 1500", res.Summary.Total)
	}
	if res.Summary.PrevTotal != 1000 || res.Summary.ChangePct == nil || *res.Summary.ChangePct != 50 {
		t.Fatalf("prev/changePct = (%d, %v), want (1000, 50)", res.Summary.PrevTotal, res.Summary.ChangePct)
	}

	// Zero previous period yields nil ChangePct.
	zeroPrev, err := svc.GetOverview("week", "2026-08-12")
	if err != nil {
		t.Fatalf("prev week overview: %v", err)
	}
	if zeroPrev.Summary.ChangePct != nil {
		t.Fatalf("expected nil changePct when prevTotal == 0, got %v", *zeroPrev.Summary.ChangePct)
	}
}

func TestTrafficAnalytics_ClientsPageSearchSortActiveOnlyAndDeleted(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice", UUID: "u1", SubID: "s1", Enable: true},
		{Email: "bob", UUID: "u2", SubID: "s2", Enable: true},
		{Email: "idle", UUID: "u3", SubID: "s3", Enable: true},
	}).Error; err != nil {
		t.Fatalf("seed clients: %v", err)
	}
	h := now.Truncate(time.Hour).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, NodeId: 0, Email: "alice", Up: 100, Down: 900},
		{HourBucket: h, NodeId: 0, Email: "ghost", Up: 50, Down: 150},
		{HourBucket: h, NodeId: 0, Email: "", Up: 5000, Down: 5000}, // unattributed: never in client rank
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}
	UpdateNodeLiveSpeeds(
		now,
		map[int]LiveSpeed{1: {Up: 500, Down: 1500}},
		map[int]map[string]LiveSpeed{1: {"bob": {Up: 500, Down: 1500}}},
	)

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}

	// Default traffic sort, activeOnly=false: alice (1000), ghost (200, deleted), bob (0), idle (0).
	allPage, err := svc.GetClientsPage("day", "2026-11-20", "", "traffic", false, 1, 10)
	if err != nil {
		t.Fatalf("GetClientsPage all: %v", err)
	}
	if allPage.Total != 4 {
		t.Fatalf("all total = %d, want 4 (alice, ghost, bob, idle; no empty email)", allPage.Total)
	}
	if allPage.Items[0].Email != "alice" || allPage.Items[1].Email != "ghost" || !allPage.Items[1].Deleted {
		t.Fatalf("unexpected top items: %+v", allPage.Items[:2])
	}

	// Speed sort, activeOnly=true: bob (speed 2000), alice (1000 traffic), ghost (200 traffic); idle excluded.
	speedPage, err := svc.GetClientsPage("day", "2026-11-20", "", "speed", true, 1, 2)
	if err != nil {
		t.Fatalf("GetClientsPage speed: %v", err)
	}
	if speedPage.Total != 3 || len(speedPage.Items) != 2 {
		t.Fatalf("speed active total/len = (%d, %d), want (3, 2)", speedPage.Total, len(speedPage.Items))
	}
	if speedPage.Items[0].Email != "bob" || speedPage.Items[0].DownSpeed != 1500 {
		t.Fatalf("expected bob first by live speed, got %+v", speedPage.Items[0])
	}

	// Search finds zero-traffic existing client when activeOnly=false.
	searchPage, err := svc.GetClientsPage("day", "2026-11-20", "IDL", "traffic", false, 1, 10)
	if err != nil {
		t.Fatalf("GetClientsPage search: %v", err)
	}
	if searchPage.Total != 1 || searchPage.Items[0].Email != "idle" {
		t.Fatalf("search result = %+v, want [idle]", searchPage.Items)
	}
}

func TestTrafficAnalytics_ClientAndNodeDetailsAndRetentionExpiry(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	if err := db.Create(&model.Node{
		Id: 1, Name: "HK-01", Address: "198.51.100.1", Port: 2053, ApiToken: "t", Guid: "g1", Enable: true, Status: "online",
	}).Error; err != nil {
		t.Fatalf("create node: %v", err)
	}
	if err := db.Create(&model.ClientRecord{Email: "alice", UUID: "u1", SubID: "s1", Enable: true}).Error; err != nil {
		t.Fatalf("create client: %v", err)
	}
	h := now.Truncate(time.Hour).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, NodeId: 0, Email: "alice", Up: 100, Down: 300},
		{HourBucket: h, NodeId: 0, Email: "", Up: 50, Down: 50},
		{HourBucket: h, NodeId: 1, Email: "alice", Up: 200, Down: 400},
		{HourBucket: h, NodeId: 99, Email: "alice", Up: 10, Down: 90}, // deleted node
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	clientDetail, err := svc.GetClientDetail("alice", "day", "2026-11-20")
	if err != nil {
		t.Fatalf("GetClientDetail: %v", err)
	}
	if clientDetail.Summary.Total != 1100 || len(clientDetail.Nodes) != 3 {
		t.Fatalf("clientDetail total/nodes = (%d, %d), want (1100, 3)", clientDetail.Summary.Total, len(clientDetail.Nodes))
	}
	var sawDeletedNode bool
	for _, n := range clientDetail.Nodes {
		if n.NodeId == 99 && n.Deleted && n.NodeName == "Node #99" {
			sawDeletedNode = true
		}
	}
	if !sawDeletedNode {
		t.Fatalf("expected deleted node 99 fallback in client detail: %+v", clientDetail.Nodes)
	}

	nodeDetail, err := svc.GetNodeDetail(0, "day", "2026-11-20", "", 1, 10)
	if err != nil {
		t.Fatalf("GetNodeDetail(0): %v", err)
	}
	if nodeDetail.Summary.Total != 500 || nodeDetail.ClientsTotal != 2 {
		t.Fatalf("node 0 total/clients = (%d, %d), want (500, 2)", nodeDetail.Summary.Total, nodeDetail.ClientsTotal)
	}
	var sawUnattr bool
	for _, c := range nodeDetail.Clients {
		if c.Unattributed && c.Total == 100 {
			sawUnattr = true
		}
	}
	if !sawUnattr {
		t.Fatalf("expected unattributed row in node 0 detail: %+v", nodeDetail.Clients)
	}

	expiredDay, err := svc.GetOverview("day", "2026-01-01")
	if err != nil {
		t.Fatalf("expired day overview: %v", err)
	}
	if !expiredDay.Summary.HourlyExpired {
		t.Fatalf("expected HourlyExpired=true for day older than 90d cutoff")
	}
}

func TestTrafficAnalytics_HalfHourTimezoneIncludesFinalHalfHour(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "Asia/Kolkata")

	loc, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Fatalf("load Asia/Kolkata: %v", err)
	}
	// 2026-11-22 is Sunday (last day of week 2026-11-16..2026-11-22).
	// 23:45 +05:30 is 18:15 UTC -> HourBucket = 18:00 UTC (which maps to 23:30 +05:30 on 2026-11-22).
	lateSunday := time.Date(2026, 11, 22, 23, 45, 0, 0, loc)
	if err := db.Create(&model.TrafficHourly{
		HourBucket: lateSunday.UTC().Truncate(time.Hour).Unix(),
		NodeId:     0,
		Email:      "kolkata",
		Up:         111,
		Down:       222,
	}).Error; err != nil {
		t.Fatalf("seed kolkata hourly: %v", err)
	}

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return time.Date(2026, 11, 23, 10, 0, 0, 0, loc) }}
	res, err := svc.GetOverview("week", "2026-11-22")
	if err != nil {
		t.Fatalf("week overview: %v", err)
	}
	if res.Summary.TotalUp != 111 || res.Summary.TotalDown != 222 {
		t.Fatalf("kolkata late Sunday total = (%d, %d), want (111, 222)", res.Summary.TotalUp, res.Summary.TotalDown)
	}
}

func TestTrafficAnalytics_ActiveClientsNeverExceedsTotalClients(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	if err := db.Create(&model.ClientRecord{Email: "alive", UUID: "u1", SubID: "s1", Enable: true}).Error; err != nil {
		t.Fatalf("create client: %v", err)
	}
	h := now.Truncate(time.Hour).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, NodeId: 0, Email: "alive", Up: 10, Down: 20},
		{HourBucket: h, NodeId: 0, Email: "deleted1", Up: 30, Down: 40},
		{HourBucket: h, NodeId: 0, Email: "deleted2", Up: 50, Down: 60},
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	res, err := svc.GetOverview("day", "2026-11-20")
	if err != nil {
		t.Fatalf("overview: %v", err)
	}
	if res.Summary.ActiveClients != 1 || res.Summary.TotalClients != 1 {
		t.Fatalf("active/total clients = (%d, %d), want (1, 1)", res.Summary.ActiveClients, res.Summary.TotalClients)
	}
}

func TestTrafficAnalytics_ClientsPageNodeBreakdownMatchesDetailAndAvoidsNPlusOne(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	if err := db.Create(&[]model.Node{
		{Id: 1, Name: "HK-01", Address: "198.51.100.1", Port: 2053, ApiToken: "t1", Guid: "g1", Enable: true, Status: "online"},
		{Id: 2, Name: "JP-02", Address: "198.51.100.2", Port: 2053, ApiToken: "t2", Guid: "g2", Enable: false, Status: "offline"},
	}).Error; err != nil {
		t.Fatalf("seed nodes: %v", err)
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice", UUID: "u1", SubID: "s1", Enable: true},
		{Email: "bob", UUID: "u2", SubID: "s2", Enable: true},
		{Email: "idle", UUID: "u3", SubID: "s3", Enable: true},
	}).Error; err != nil {
		t.Fatalf("seed clients: %v", err)
	}

	h1 := now.Truncate(time.Hour).Unix()
	h2 := now.Add(-time.Hour).Truncate(time.Hour).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h1, NodeId: 0, Email: "alice", Up: 100, Down: 300},
		{HourBucket: h2, NodeId: 1, Email: "alice", Up: 200, Down: 400},
		{HourBucket: h1, NodeId: 2, Email: "alice", Up: 0, Down: 0},    // zero traffic: excluded
		{HourBucket: h1, NodeId: 99, Email: "alice", Up: 25, Down: 75}, // deleted node
		{HourBucket: h1, NodeId: 2, Email: "bob", Up: 50, Down: 150},
		{HourBucket: h1, NodeId: 0, Email: "ghost", Up: 30, Down: 70}, // deleted client
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}
	// Unflushed in-memory delta on node 1 for alice must be merged identically.
	RecordTrafficDelta(now, 1, "alice", "", 50, 50)

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	page, err := svc.GetClientsPage("day", "2026-11-20", "", "traffic", false, 1, 10)
	if err != nil {
		t.Fatalf("GetClientsPage: %v", err)
	}
	if page.Total != 4 || len(page.Items) != 4 {
		t.Fatalf("page total/len = (%d, %d), want (4, 4)", page.Total, len(page.Items))
	}

	byEmail := make(map[string]TrafficClientRankItem, len(page.Items))
	for _, item := range page.Items {
		byEmail[item.Email] = item
		if item.Nodes == nil {
			t.Fatalf("client %q has nil Nodes slice; want non-nil slice for JSON []", item.Email)
		}
		var sumUp, sumDown, sumTotal int64
		for _, n := range item.Nodes {
			if n.Total <= 0 {
				t.Fatalf("client %q returned zero-traffic node %+v", item.Email, n)
			}
			sumUp += n.Up
			sumDown += n.Down
			sumTotal += n.Total
		}
		if sumUp != item.Up || sumDown != item.Down || sumTotal != item.Total {
			t.Fatalf("client %q node sums (%d, %d, %d) != client totals (%d, %d, %d)",
				item.Email, sumUp, sumDown, sumTotal, item.Up, item.Down, item.Total)
		}
	}

	alice := byEmail["alice"]
	detail, err := svc.GetClientDetail("alice", "day", "2026-11-20")
	if err != nil {
		t.Fatalf("GetClientDetail(alice): %v", err)
	}
	if !reflect.DeepEqual(alice.Nodes, detail.Nodes) {
		t.Fatalf("alice rank nodes != detail nodes:\nrank:   %+v\ndetail: %+v", alice.Nodes, detail.Nodes)
	}
	if len(alice.Nodes) != 3 {
		t.Fatalf("alice nodes len = %d, want 3 (HK-01, Local, Node #99; zero node 2 excluded)", len(alice.Nodes))
	}
	if alice.Nodes[0].NodeId != 1 || alice.Nodes[0].NodeName != "HK-01" || alice.Nodes[0].Status != "online" || alice.Nodes[0].Total != 700 {
		t.Fatalf("unexpected alice top node: %+v", alice.Nodes[0])
	}
	if alice.Nodes[1].NodeId != 0 || alice.Nodes[1].NodeName != "Local" || alice.Nodes[1].Total != 400 {
		t.Fatalf("unexpected alice second node: %+v", alice.Nodes[1])
	}
	if alice.Nodes[2].NodeId != 99 || alice.Nodes[2].NodeName != "Node #99" || !alice.Nodes[2].Deleted || alice.Nodes[2].Status != "deleted" {
		t.Fatalf("unexpected alice deleted node: %+v", alice.Nodes[2])
	}

	bob := byEmail["bob"]
	if len(bob.Nodes) != 1 || bob.Nodes[0].NodeId != 2 || bob.Nodes[0].NodeName != "JP-02" || bob.Nodes[0].Status != "offline" {
		t.Fatalf("unexpected bob nodes: %+v", bob.Nodes)
	}

	idle := byEmail["idle"]
	if len(idle.Nodes) != 0 {
		t.Fatalf("expected idle client to have 0 nodes, got %+v", idle.Nodes)
	}

	// Verify pagination, search, and activeOnly still return exact per-node data.
	paged, err := svc.GetClientsPage("day", "2026-11-20", "", "traffic", true, 2, 2)
	if err != nil {
		t.Fatalf("GetClientsPage page 2: %v", err)
	}
	if paged.Total != 3 || len(paged.Items) != 1 || paged.Items[0].Email != "ghost" {
		t.Fatalf("page 2 activeOnly = %+v, want [ghost]", paged.Items)
	}
	if len(paged.Items[0].Nodes) != 1 || paged.Items[0].Nodes[0].NodeId != 0 || paged.Items[0].Nodes[0].Total != 100 {
		t.Fatalf("ghost nodes on page 2 = %+v", paged.Items[0].Nodes)
	}

	// Verify batched query count does not scale per client (no N+1).
	for i := 0; i < 12; i++ {
		em := fmt.Sprintf("bulk-%02d", i)
		if err := db.Create(&model.TrafficHourly{
			HourBucket: h1, NodeId: 1, Email: em, Up: 10, Down: 20,
		}).Error; err != nil {
			t.Fatalf("seed bulk client %s: %v", em, err)
		}
	}
	var hourlyQueries atomic.Int32
	const cbName = "test:count_traffic_hourly_queries"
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

	bulkPage, err := svc.GetClientsPage("day", "2026-11-20", "", "traffic", true, 1, 25)
	if err != nil {
		t.Fatalf("GetClientsPage bulk: %v", err)
	}
	if len(bulkPage.Items) != 15 {
		t.Fatalf("bulk page len = %d, want 15", len(bulkPage.Items))
	}
	// Expected traffic_hourlies queries: 1 scalar total + 1 by-email + 1 batched by-email-and-node = 3.
	if got := hourlyQueries.Load(); got != 3 {
		t.Fatalf("traffic_hourlies query count for 15 clients = %d, want 3 (no N+1)", got)
	}
}

func TestTrafficAnalytics_ClientsPageNodeBreakdownAcrossCutoffAndHalfHourTZ(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "Asia/Kolkata")

	loc, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Fatalf("load tz: %v", err)
	}
	now := time.Date(2026, 11, 20, 15, 0, 0, 0, loc)
	// Week containing cutoff 2026-08-22 is 2026-08-17..2026-08-23.
	if err := db.Create(&model.Node{
		Id: 1, Name: "SG-01", Address: "198.51.100.5", Port: 2053, ApiToken: "t", Guid: "g5", Enable: true, Status: "online",
	}).Error; err != nil {
		t.Fatalf("seed node: %v", err)
	}
	if err := db.Create(&[]model.TrafficDaily{
		{Date: "2026-08-20", NodeId: 0, Email: "alice", Up: 100, Down: 200},
		{Date: "2026-08-21", NodeId: 1, Email: "alice", Up: 150, Down: 250},
	}).Error; err != nil {
		t.Fatalf("seed daily: %v", err)
	}
	// Hourly on 2026-08-22 (>= cutoff) plus boundary hour on 2026-08-16 23:30 +05:30 (outside week).
	inWeekHour := time.Date(2026, 8, 22, 10, 0, 0, 0, loc).UTC().Truncate(time.Hour).Unix()
	prevDayBoundaryHour := time.Date(2026, 8, 16, 23, 45, 0, 0, loc).UTC().Truncate(time.Hour).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: inWeekHour, NodeId: 1, Email: "alice", Up: 50, Down: 50},
		{HourBucket: prevDayBoundaryHour, NodeId: 0, Email: "alice", Up: 9999, Down: 9999},
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}
	RecordTrafficDelta(time.Date(2026, 8, 23, 23, 45, 0, 0, loc), 0, "alice", "", 20, 80)

	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	page, err := svc.GetClientsPage("week", "2026-08-22", "", "traffic", true, 1, 10)
	if err != nil {
		t.Fatalf("GetClientsPage week: %v", err)
	}
	detail, err := svc.GetClientDetail("alice", "week", "2026-08-22")
	if err != nil {
		t.Fatalf("GetClientDetail week: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].Total != 900 || detail.Summary.Total != 900 {
		t.Fatalf("week totals mismatch: page=%+v detail=%+v", page.Items, detail.Summary)
	}
	if !reflect.DeepEqual(page.Items[0].Nodes, detail.Nodes) {
		t.Fatalf("week rank nodes != detail nodes:\nrank:   %+v\ndetail: %+v", page.Items[0].Nodes, detail.Nodes)
	}
}

// The Traffic page shows each user's landing split from the ledger alone, across local and
// node rows and unflushed deltas; unattributed bytes keep their own entry so shares add up.
func TestTrafficAnalytics_ClientsPageAndDetailLandingBreakdown(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	if err := db.Create(&model.ClientRecord{Email: "alice", UUID: "u1", SubID: "s1", Enable: true}).Error; err != nil {
		t.Fatal(err)
	}
	h := now.Truncate(time.Hour).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, NodeId: 0, Email: "alice", LandingTag: "to-exit-a", Up: 100, Down: 500},
		{HourBucket: h, NodeId: 1, Email: "alice", LandingTag: "to-exit-a", Up: 50, Down: 50},
		{HourBucket: h, NodeId: 1, Email: "alice", LandingTag: "to-exit-b", Up: 10, Down: 90},
		{HourBucket: h, NodeId: 0, Email: "alice", LandingTag: "", Up: 20, Down: 30},
	}).Error; err != nil {
		t.Fatal(err)
	}
	RecordTrafficDelta(now, 0, "alice", "to-exit-b", 0, 100)

	want := []TrafficClientLandingItem{
		{Tag: "to-exit-a", Label: "exit-a", Up: 150, Down: 550, Total: 700, SharePct: 73.68},
		{Tag: "to-exit-b", Label: "exit-b", Up: 10, Down: 190, Total: 200, SharePct: 21.05},
		{Tag: "", Label: "", Up: 20, Down: 30, Total: 50, SharePct: 5.26},
	}
	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	page, err := svc.GetClientsPage("day", "2026-11-20", "", "traffic", false, 1, 10)
	if err != nil {
		t.Fatalf("GetClientsPage: %v", err)
	}
	if len(page.Items) != 1 || !slices.Equal(page.Items[0].Landings, want) {
		t.Fatalf("clients page landings = %+v, want %+v", page.Items, want)
	}
	detail, err := svc.GetClientDetail("alice", "day", "2026-11-20")
	if err != nil {
		t.Fatalf("GetClientDetail: %v", err)
	}
	if !slices.Equal(detail.Landings, want) {
		t.Fatalf("client detail landings = %+v, want %+v", detail.Landings, want)
	}
}
