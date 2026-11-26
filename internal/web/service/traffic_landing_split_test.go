package service

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
)

func exportKey(since int64, r entity.TrafficLandingExportRow) string {
	return strconv.FormatInt((r.HourBucket-since)/3600, 10) + " " + r.Email + " " + r.LandingTag
}

// A master splits node traffic by what the node itself booked, so the export must hold
// the node's own client rows, flushed or still pending, and nothing it relays for others.
func TestExportLandingTrafficCoversOwnFlushedAndPendingRows(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	since := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	h10 := since.Unix()
	seed := []model.TrafficHourly{
		{HourBucket: h10, Email: "alice", LandingTag: "to-exit-a", Up: 10, Down: 100},
		{HourBucket: h10, Email: "alice", LandingTag: "", Up: 1, Down: 2},
		{HourBucket: h10, Email: "", LandingTag: "", Up: 99, Down: 99},
		{HourBucket: h10, NodeId: 3, Email: "alice", LandingTag: "to-exit-b", Up: 5, Down: 5},
		{HourBucket: h10 - 3600, Email: "alice", LandingTag: "to-exit-a", Up: 7, Down: 7},
	}
	if err := db.Create(&seed).Error; err != nil {
		t.Fatal(err)
	}
	RecordTrafficDelta(since.Add(5*time.Minute), 0, "alice", "to-exit-a", 3, 30)
	RecordTrafficDelta(since.Add(70*time.Minute), 0, "alice", "to-exit-b", 4, 40)

	exp, err := (&TrafficAnalyticsService{}).ExportLandingTraffic(h10)
	if err != nil {
		t.Fatalf("ExportLandingTraffic: %v", err)
	}
	got := map[string][2]int64{}
	for _, r := range exp.Rows {
		got[exportKey(h10, r)] = [2]int64{r.Up, r.Down}
	}
	want := map[string][2]int64{
		"0 alice to-exit-a": {13, 130},
		"0 alice ":          {1, 2},
		"1 alice to-exit-b": {4, 40},
	}
	keys := slices.Sorted(maps.Keys(got))
	if exp.SinceHour != h10 || len(got) != len(want) {
		t.Fatalf("export since %d rows %s, want since %d rows %v", exp.SinceHour, strings.Join(keys, " | "), h10, want)
	}
	for k, w := range want {
		if got[k] != w {
			t.Fatalf("export row %q = %v, want %v (all %v)", k, got[k], w, got)
		}
	}
}

func nodeHourRows(t *testing.T, nodeID int, hour int64, email string) map[string][2]int64 {
	t.Helper()
	var rows []model.TrafficHourly
	if err := database.GetDB().Where("node_id = ? AND hour_bucket = ? AND email = ?", nodeID, hour, email).Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	out := map[string][2]int64{}
	for _, r := range rows {
		out[r.LandingTag] = [2]int64{r.Up, r.Down}
	}
	return out
}

// The split borrows only the node's shares: it must conserve bytes, keep the node's own
// unattributed share, skip unreported hours and clients, and give the same rows twice.
func TestApplyNodeLandingSplitRedistributesByNodeShares(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	h10 := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC).Unix()
	h11 := h10 + 3600
	seed := []model.TrafficHourly{
		{HourBucket: h10, NodeId: 1, Email: "alice", LandingTag: "", Up: 995, Down: 1995},
		{HourBucket: h10, NodeId: 1, Email: "alice", LandingTag: "to-exit-a", Up: 5, Down: 5},
		{HourBucket: h10, NodeId: 1, Email: "bob", LandingTag: "", Up: 50, Down: 50},
		{HourBucket: h11, NodeId: 1, Email: "alice", LandingTag: "", Up: 10, Down: 10},
		{HourBucket: h10, NodeId: 2, Email: "alice", LandingTag: "", Up: 7, Down: 7},
	}
	if err := db.Create(&seed).Error; err != nil {
		t.Fatal(err)
	}
	exp := entity.TrafficLandingExport{SinceHour: h10, Rows: []entity.TrafficLandingExportRow{
		{HourBucket: h10, Email: "alice", LandingTag: "to-exit-a", Up: 30, Down: 100},
		{HourBucket: h10, Email: "alice", LandingTag: "to-exit-b", Up: 10, Down: 300},
		{HourBucket: h10, Email: "alice", LandingTag: "", Up: 0, Down: 100},
	}}

	svc := &TrafficAnalyticsService{}
	want := map[string][2]int64{"to-exit-a": {750, 400}, "to-exit-b": {250, 1200}, "": {0, 400}}
	for round := 1; round <= 2; round++ {
		if err := svc.ApplyNodeLandingSplit(1, exp); err != nil {
			t.Fatalf("round %d: ApplyNodeLandingSplit: %v", round, err)
		}
		if got := nodeHourRows(t, 1, h10, "alice"); !maps.Equal(got, want) {
			t.Fatalf("round %d: alice h10 on node 1 = %v, want %v", round, got, want)
		}
	}
	untouched := []struct {
		node  int
		hour  int64
		email string
		want  map[string][2]int64
	}{
		{1, h10, "bob", map[string][2]int64{"": {50, 50}}},
		{1, h11, "alice", map[string][2]int64{"": {10, 10}}},
		{2, h10, "alice", map[string][2]int64{"": {7, 7}}},
	}
	for _, u := range untouched {
		if got := nodeHourRows(t, u.node, u.hour, u.email); len(got) != 1 || got[""] != u.want[""] {
			t.Fatalf("node %d hour %d %s = %v, want untouched %v", u.node, u.hour, u.email, got, u.want)
		}
	}
}

// A node answers the master's pulls; an unbounded window would let one request scan
// the whole 90-day hourly table.
func TestExportLandingTrafficRejectsWindowsBeyondAWeek(t *testing.T) {
	initTrafficLedgerTestDB(t)
	svc := &TrafficAnalyticsService{}
	for _, since := range []int64{0, time.Now().Add(-8 * 24 * time.Hour).Unix()} {
		if _, err := svc.ExportLandingTraffic(since); !errors.Is(err, ErrInvalidTrafficQuery) {
			t.Fatalf("ExportLandingTraffic(%d) error = %v, want ErrInvalidTrafficQuery", since, err)
		}
	}
}

// landingExportNode serves a node's landing export over real HTTP, so the master's Remote,
// node-sync auth path and PullNodeLandingSplits all run for real.
type landingExportNode struct {
	mu   sync.Mutex
	rows []entity.TrafficLandingExportRow
	node *model.Node
}

func newLandingExportNode(t *testing.T) *landingExportNode {
	t.Helper()
	f := &landingExportNode{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/traffic/landingExport") {
			http.NotFound(w, r)
			return
		}
		since, _ := strconv.ParseInt(r.URL.Query().Get("sinceHour"), 10, 64)
		f.mu.Lock()
		body, _ := json.Marshal(map[string]any{"success": true, "obj": entity.TrafficLandingExport{SinceHour: since, Rows: f.rows}})
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	host, portStr, _ := strings.Cut(strings.TrimPrefix(srv.URL, "http://"), ":")
	port, _ := strconv.Atoi(portStr)
	f.node = &model.Node{
		Name: "landing-node", Scheme: "http", Address: host, Port: port, BasePath: "/", ApiToken: "tok",
		Enable: true, Status: "online", AllowPrivateAddress: true, TlsVerifyMode: "verify",
	}
	if err := database.GetDB().Create(f.node).Error; err != nil {
		t.Fatal(err)
	}
	prev := runtime.GetManager()
	runtime.SetManager(runtime.NewManager(runtime.LocalDeps{}))
	t.Cleanup(func() { runtime.SetManager(prev) })
	return f
}

func (f *landingExportNode) setRows(rows ...entity.TrafficLandingExportRow) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows = rows
}

// A node can report the second exit of an hour after the master already split that hour
// onto the first; later pulls must re-split it from the fresh shares, not freeze it.
func TestPullNodeLandingSplitsRefreshesAnHourTheNodeReportsLate(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	node := newLandingExportNode(t)
	hour := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour).Unix()
	if err := db.Create(&model.TrafficHourly{HourBucket: hour, NodeId: node.node.Id, Email: "alice", Up: 100, Down: 1000}).Error; err != nil {
		t.Fatal(err)
	}
	svc := &TrafficAnalyticsService{}

	node.setRows(entity.TrafficLandingExportRow{HourBucket: hour, Email: "alice", LandingTag: "to-exit-a", Up: 60, Down: 600})
	svc.PullNodeLandingSplits(context.Background())
	if got, want := nodeHourRows(t, node.node.Id, hour, "alice"), map[string][2]int64{"to-exit-a": {100, 1000}}; !maps.Equal(got, want) {
		t.Fatalf("after the first report: %v, want %v", got, want)
	}

	node.setRows(
		entity.TrafficLandingExportRow{HourBucket: hour, Email: "alice", LandingTag: "to-exit-a", Up: 60, Down: 600},
		entity.TrafficLandingExportRow{HourBucket: hour, Email: "alice", LandingTag: "to-exit-b", Up: 40, Down: 400},
	)
	svc.PullNodeLandingSplits(context.Background())
	want := map[string][2]int64{"to-exit-a": {60, 600}, "to-exit-b": {40, 400}}
	if got := nodeHourRows(t, node.node.Id, hour, "alice"); !maps.Equal(got, want) {
		t.Fatalf("after the late report: %v, want %v (total kept at 100/1000)", got, want)
	}

	var before []uint
	if err := db.Model(&model.TrafficHourly{}).Where("node_id = ?", node.node.Id).Order("id").Pluck("id", &before).Error; err != nil {
		t.Fatal(err)
	}
	svc.PullNodeLandingSplits(context.Background())
	var after []uint
	if err := db.Model(&model.TrafficHourly{}).Where("node_id = ?", node.node.Id).Order("id").Pluck("id", &after).Error; err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(before, after) {
		t.Fatalf("an unchanged split rewrote its rows: ids %v -> %v", before, after)
	}
}
