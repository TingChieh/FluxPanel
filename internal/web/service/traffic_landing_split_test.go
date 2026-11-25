package service

import (
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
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
