package service

import (
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

func saveLandingAliasesForTest(t *testing.T, aliases ...model.LandingAlias) {
	t.Helper()
	if _, err := (&TrafficAnalyticsService{}).SaveLandingAliases(aliases); err != nil {
		t.Fatalf("SaveLandingAliases(%+v): %v", aliases, err)
	}
}

// Two relay lines into one exit must read as one landing: bytes summed, shares
// recomputed and order taken from the merged totals, flushed and pending alike.
func TestLandingAliases_MergeClientLandings(t *testing.T) {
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
		{HourBucket: h, NodeId: 0, Email: "alice", LandingTag: "to-exit-a", Up: 100, Down: 200},
		{HourBucket: h, NodeId: 0, Email: "alice", LandingTag: "to-exit-b", Up: 100, Down: 400},
		{HourBucket: h, NodeId: 0, Email: "alice", LandingTag: "", Up: 20, Down: 30},
		{HourBucket: h, NodeId: 0, Email: "alice", LandingTag: "direct", Up: 50, Down: 50},
	}).Error; err != nil {
		t.Fatal(err)
	}
	RecordTrafficDelta(now, 0, "alice", "to-relay-exit-a", 50, 250)
	saveLandingAliasesForTest(t, model.LandingAlias{OutboundTag: "to-relay-exit-a", LandingTag: "to-exit-a", Label: "Exit A"})

	want := []TrafficClientLandingItem{
		{Tag: "to-exit-a", Label: "Exit A", Up: 150, Down: 450, Total: 600, SharePct: 48},
		{Tag: "to-exit-b", Label: "exit-b", Up: 100, Down: 400, Total: 500, SharePct: 40},
		{Tag: "direct", Label: "direct", Up: 50, Down: 50, Total: 100, SharePct: 8},
		{Tag: "", Label: "", Up: 20, Down: 30, Total: 50, SharePct: 4},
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

// A node reports raw exit tags and never sees the master's alias table, so the rows
// the master splits from its export must stay raw on disk and merge only when read.
func TestLandingAliases_MergeNodeLandingExportRows(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	h := now.Truncate(time.Hour).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, NodeId: 0, Email: "alice", LandingTag: "to-exit-a", Up: 100, Down: 100},
		{HourBucket: h, NodeId: 1, Email: "alice", LandingTag: "", Up: 600, Down: 600},
	}).Error; err != nil {
		t.Fatal(err)
	}
	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	if err := svc.ApplyNodeLandingSplit(1, entity.TrafficLandingExport{SinceHour: h, Rows: []entity.TrafficLandingExportRow{
		{HourBucket: h, Email: "alice", LandingTag: "to-relay-exit-a", Up: 1, Down: 1},
		{HourBucket: h, Email: "alice", LandingTag: "to-exit-b", Up: 1, Down: 1},
	}}); err != nil {
		t.Fatalf("ApplyNodeLandingSplit: %v", err)
	}
	saveLandingAliasesForTest(t, model.LandingAlias{OutboundTag: "to-relay-exit-a", LandingTag: "to-exit-a"})

	detail, err := svc.GetClientDetail("alice", "day", "2026-11-20")
	if err != nil {
		t.Fatalf("GetClientDetail: %v", err)
	}
	want := []TrafficClientLandingItem{
		{Tag: "to-exit-a", Label: "exit-a", Up: 400, Down: 400, Total: 800, SharePct: 57.14},
		{Tag: "to-exit-b", Label: "exit-b", Up: 300, Down: 300, Total: 600, SharePct: 42.86},
	}
	if !slices.Equal(detail.Landings, want) {
		t.Fatalf("client detail landings = %+v, want %+v", detail.Landings, want)
	}
	stored := nodeHourRows(t, 1, h, "alice")
	wantStored := map[string][2]int64{"to-relay-exit-a": {300, 300}, "to-exit-b": {300, 300}}
	if !maps.Equal(stored, wantStored) {
		t.Fatalf("node 1 rows on disk = %v, want raw tags %v", stored, wantStored)
	}
}

// seedAliasedAccounts gives alice one child on each of two relay lines into exit-a plus one
// on exit-b, and bob a child only on the relay line.
func seedAliasedAccounts(t *testing.T, db *gorm.DB) (aliceID int, now time.Time) {
	t.Helper()
	now = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	alice := model.ClientAccount{Name: "alice", Enable: true}
	bob := model.ClientAccount{Name: "bob", Enable: true}
	for _, a := range []*model.ClientAccount{&alice, &bob} {
		if err := db.Create(a).Error; err != nil {
			t.Fatalf("seed account %s: %v", a.Name, err)
		}
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice__a", UUID: "u1", SubID: "s1", Enable: true, AccountID: &alice.Id, LandingTag: "to-exit-a"},
		{Email: "alice__ra", UUID: "u2", SubID: "s2", Enable: true, AccountID: &alice.Id, LandingTag: "to-relay-exit-a"},
		{Email: "alice__b", UUID: "u3", SubID: "s3", Enable: true, AccountID: &alice.Id, LandingTag: "to-exit-b"},
		{Email: "bob__ra", UUID: "u4", SubID: "s4", Enable: true, AccountID: &bob.Id, LandingTag: "to-relay-exit-a"},
	}).Error; err != nil {
		t.Fatalf("seed clients: %v", err)
	}
	h10 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC).Unix()
	h11 := time.Date(2026, 11, 20, 11, 0, 0, 0, time.UTC).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h10, NodeId: 0, Email: "alice__a", LandingTag: "to-exit-a", Up: 100, Down: 100},
		{HourBucket: h11, NodeId: 1, Email: "alice__ra", LandingTag: "to-relay-exit-a", Up: 50, Down: 250},
		{HourBucket: h10, NodeId: 0, Email: "alice__b", LandingTag: "to-exit-b", Up: 0, Down: 500},
		{HourBucket: h11, NodeId: 0, Email: "bob__ra", LandingTag: "to-relay-exit-a", Up: 100, Down: 300},
	}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}
	UpdateLocalLiveSpeeds(now, 1, nil, []*xray.ClientTraffic{
		{Email: "alice__a", Up: 10, Down: 20},
		{Email: "alice__ra", Up: 5, Down: 5},
	})
	return alice.Id, now
}

// The account matrix and drawer key landings by the children's exits; a relay child must
// fill its landing's column and cell, so no relay-only column survives the alias.
func TestLandingAliases_MergeAccountMatrixAndDetail(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")
	aliceID, now := seedAliasedAccounts(t, db)
	saveLandingAliasesForTest(t, model.LandingAlias{OutboundTag: "to-relay-exit-a", LandingTag: "to-exit-a", Label: "Exit A"})
	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}

	page, err := svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatalf("GetLandingsPage: %v", err)
	}
	wantCols := []TrafficLandingColumn{
		{Tag: "to-exit-a", Label: "Exit A", Up: 250, Down: 650, Total: 900, SharePct: 64.29},
		{Tag: "to-exit-b", Label: "exit-b", Up: 0, Down: 500, Total: 500, SharePct: 35.71},
	}
	if page.PeriodTotal != 1400 || !slices.Equal(page.Landings, wantCols) {
		t.Fatalf("columns = %+v (period %d), want %+v (period 1400)", page.Landings, page.PeriodTotal, wantCols)
	}
	if len(page.Items) != 2 || page.Items[0].Name != "alice" || page.Items[1].Name != "bob" {
		t.Fatalf("items = %+v, want alice then bob", page.Items)
	}
	wantCells := []map[string]TrafficLandingCell{
		{
			"to-exit-a": {Up: 150, Down: 350, Total: 500, SharePct: 50, Assigned: true},
			"to-exit-b": {Up: 0, Down: 500, Total: 500, SharePct: 50, Assigned: true},
		},
		{
			"to-exit-a": {Up: 100, Down: 300, Total: 400, SharePct: 100, Assigned: true},
			"to-exit-b": {},
		},
	}
	for i, want := range wantCells {
		if got := page.Items[i].ByLanding; !maps.Equal(got, want) {
			t.Fatalf("%s cells = %+v, want %+v", page.Items[i].Name, got, want)
		}
	}

	detail, err := svc.GetAccountDetail(aliceID, "day", "2026-11-20")
	if err != nil {
		t.Fatalf("GetAccountDetail: %v", err)
	}
	wantLandings := []TrafficLandingBreakdownItem{
		{Tag: "to-exit-a", Label: "Exit A", Up: 150, Down: 350, Total: 500, SharePct: 50, Assigned: true, UpSpeed: 15, DownSpeed: 25},
		{Tag: "to-exit-b", Label: "exit-b", Up: 0, Down: 500, Total: 500, SharePct: 50, Assigned: true},
	}
	if !slices.Equal(detail.Landings, wantLandings) {
		t.Fatalf("account landings = %+v, want %+v", detail.Landings, wantLandings)
	}
	type seriesSum struct {
		tag, label    string
		atTen, atElev int64
	}
	var gotSeries []seriesSum
	for _, s := range detail.LandingSeries {
		sum := seriesSum{tag: s.Tag, label: s.Label}
		for _, p := range s.Series {
			switch p.Label {
			case "10:00":
				sum.atTen = p.Total
			case "11:00":
				sum.atElev = p.Total
			}
		}
		gotSeries = append(gotSeries, sum)
	}
	wantSeries := []seriesSum{{"to-exit-a", "Exit A", 200, 300}, {"to-exit-b", "exit-b", 500, 0}}
	if !slices.Equal(gotSeries, wantSeries) {
		t.Fatalf("landing series = %+v, want %+v", gotSeries, wantSeries)
	}
	childLandings := map[string]string{}
	for _, c := range detail.Children {
		childLandings[c.Email] = c.LandingTag
	}
	wantChildren := map[string]string{"alice__a": "to-exit-a", "alice__ra": "to-exit-a", "alice__b": "to-exit-b"}
	if !maps.Equal(childLandings, wantChildren) {
		t.Fatalf("children landings = %v, want %v", childLandings, wantChildren)
	}
}

// Aliases are applied only when reading, so clearing them must give back the exact split
// views the panel served before any alias existed, from the same untouched rows.
func TestLandingAliases_ClearingRestoresTheSplitViews(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")
	aliceID, now := seedAliasedAccounts(t, db)
	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}

	type views struct {
		Matrix  *TrafficLandingsResponse
		Account *TrafficAccountDetailResponse
		Client  *TrafficClientDetailResponse
		Clients *TrafficClientsPageResponse
	}
	read := func() views {
		t.Helper()
		var v views
		var err error
		if v.Matrix, err = svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 25); err != nil {
			t.Fatalf("GetLandingsPage: %v", err)
		}
		if v.Account, err = svc.GetAccountDetail(aliceID, "day", "2026-11-20"); err != nil {
			t.Fatalf("GetAccountDetail: %v", err)
		}
		if v.Client, err = svc.GetClientDetail("alice__ra", "day", "2026-11-20"); err != nil {
			t.Fatalf("GetClientDetail: %v", err)
		}
		if v.Clients, err = svc.GetClientsPage("day", "2026-11-20", "", "traffic", false, 1, 25); err != nil {
			t.Fatalf("GetClientsPage: %v", err)
		}
		return v
	}

	before := read()
	if len(before.Matrix.Landings) != 3 || before.Client.Landings[0].Tag != "to-relay-exit-a" {
		t.Fatalf("baseline is not the split view: columns %+v, client landings %+v", before.Matrix.Landings, before.Client.Landings)
	}
	saveLandingAliasesForTest(t, model.LandingAlias{OutboundTag: "to-relay-exit-a", LandingTag: "to-exit-a", Label: "Exit A"})
	if merged := read(); len(merged.Matrix.Landings) != 2 || merged.Client.Landings[0].Tag != "to-exit-a" {
		t.Fatalf("alias not applied: columns %+v, client landings %+v", merged.Matrix.Landings, merged.Client.Landings)
	}
	saveLandingAliasesForTest(t)
	if after := read(); !reflect.DeepEqual(after, before) {
		t.Fatalf("views after clearing aliases differ from before:\nbefore %+v\nafter  %+v", before, after)
	}
}

// Xray records exit tags verbatim while the editor offers and saves them trimmed, so a tag in
// the table must catch its padded spellings too; tags outside the table keep their exact rows.
func TestLandingAliases_PaddedTagsJoinTheirLanding(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	h := now.Truncate(time.Hour).Unix()
	acc := model.ClientAccount{Name: "alice", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "carol", UUID: "u1", SubID: "s1", Enable: true},
		{Email: "alice__r", UUID: "u2", SubID: "s2", Enable: true, AccountID: &acc.Id, LandingTag: " to-relay "},
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, Email: "carol", LandingTag: " to-relay ", Up: 100, Down: 200},
		{HourBucket: h, Email: "carol", LandingTag: "to-relay", Up: 10, Down: 20},
		{HourBucket: h, Email: "carol", LandingTag: " to-end ", Up: 30, Down: 40},
		{HourBucket: h, Email: "carol", LandingTag: "to-end", Up: 50, Down: 60},
		{HourBucket: h, Email: "carol", LandingTag: " to-other ", Up: 1, Down: 2},
		{HourBucket: h, Email: "carol", LandingTag: "to-other", Up: 3, Down: 4},
		{HourBucket: h, Email: "alice__r", LandingTag: " to-relay ", Up: 5, Down: 5},
	}).Error; err != nil {
		t.Fatal(err)
	}
	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}

	type views struct {
		Carol, Child *TrafficClientDetailResponse
		Clients      *TrafficClientsPageResponse
		Matrix       *TrafficLandingsResponse
	}
	read := func() views {
		t.Helper()
		var v views
		var err error
		if v.Carol, err = svc.GetClientDetail("carol", "day", "2026-11-20"); err != nil {
			t.Fatalf("GetClientDetail(carol): %v", err)
		}
		if v.Child, err = svc.GetClientDetail("alice__r", "day", "2026-11-20"); err != nil {
			t.Fatalf("GetClientDetail(alice__r): %v", err)
		}
		if v.Clients, err = svc.GetClientsPage("day", "2026-11-20", "", "traffic", false, 1, 25); err != nil {
			t.Fatalf("GetClientsPage: %v", err)
		}
		if v.Matrix, err = svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 25); err != nil {
			t.Fatalf("GetLandingsPage: %v", err)
		}
		return v
	}

	before := read()
	if len(before.Carol.Landings) != 6 {
		t.Fatalf("baseline must keep all six raw spellings apart, got %+v", before.Carol.Landings)
	}
	saveLandingAliasesForTest(t, model.LandingAlias{OutboundTag: " to-relay ", LandingTag: " to-end "})
	merged := read()

	wantCarol := []TrafficClientLandingItem{
		{Tag: "to-end", Label: "end", Up: 190, Down: 320, Total: 510, SharePct: 98.08},
		{Tag: "to-other", Label: "other", Up: 3, Down: 4, Total: 7, SharePct: 1.35},
		{Tag: " to-other ", Label: "other", Up: 1, Down: 2, Total: 3, SharePct: 0.58},
	}
	if !slices.Equal(merged.Carol.Landings, wantCarol) {
		t.Fatalf("carol detail landings = %+v, want %+v", merged.Carol.Landings, wantCarol)
	}
	if items := merged.Clients.Items; len(items) != 2 || items[0].Email != "carol" || !slices.Equal(items[0].Landings, wantCarol) {
		t.Fatalf("clients page = %+v, want carol first with landings %+v", items, wantCarol)
	}
	wantChild := []TrafficClientLandingItem{{Tag: "to-end", Label: "end", Up: 5, Down: 5, Total: 10, SharePct: 100}}
	if !slices.Equal(merged.Child.Landings, wantChild) {
		t.Fatalf("child detail landings = %+v, want %+v", merged.Child.Landings, wantChild)
	}
	wantCols := []TrafficLandingColumn{{Tag: "to-end", Label: "end", Up: 5, Down: 5, Total: 10, SharePct: 100}}
	if !slices.Equal(merged.Matrix.Landings, wantCols) {
		t.Fatalf("matrix columns = %+v, want the child's client landing %+v", merged.Matrix.Landings, wantCols)
	}

	saveLandingAliasesForTest(t)
	if after := read(); !reflect.DeepEqual(after, before) {
		t.Fatalf("views after deleting the alias differ from before:\nbefore %+v\nafter  %+v", before, after)
	}
}

// The drawer labels each child by looking its landingTag up among the landings, so a child
// bound to a padded spelling of a landing must report that landing's key, and only while aliased.
func TestLandingAliases_PaddedDestinationChildTakesItsLanding(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	h := now.Truncate(time.Hour).Unix()
	acc := model.ClientAccount{Name: "alice", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice__a", UUID: "u1", SubID: "s1", Enable: true, AccountID: &acc.Id, LandingTag: " to-exit-a "},
		{Email: "alice__ra", UUID: "u2", SubID: "s2", Enable: true, AccountID: &acc.Id, LandingTag: "to-relay-exit-a"},
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, Email: "alice__a", LandingTag: " to-exit-a ", Up: 100, Down: 100},
		{HourBucket: h, Email: "alice__ra", LandingTag: "to-relay-exit-a", Up: 50, Down: 250},
	}).Error; err != nil {
		t.Fatal(err)
	}
	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}
	read := func() *TrafficAccountDetailResponse {
		t.Helper()
		detail, err := svc.GetAccountDetail(acc.Id, "day", "2026-11-20")
		if err != nil {
			t.Fatalf("GetAccountDetail: %v", err)
		}
		return detail
	}

	before := read()
	saveLandingAliasesForTest(t, model.LandingAlias{OutboundTag: "to-relay-exit-a", LandingTag: "to-exit-a", Label: "Exit A"})
	merged := read()
	labelOf := map[string]string{}
	for _, l := range merged.Landings {
		labelOf[l.Tag] = l.Label
	}
	wantLandings := []TrafficLandingBreakdownItem{
		{Tag: "to-exit-a", Label: "Exit A", Up: 150, Down: 350, Total: 500, SharePct: 100, Assigned: true},
	}
	if !slices.Equal(merged.Landings, wantLandings) {
		t.Fatalf("account landings = %+v, want %+v", merged.Landings, wantLandings)
	}
	for _, c := range merged.Children {
		if c.LandingTag != "to-exit-a" || labelOf[c.LandingTag] != "Exit A" {
			t.Fatalf("child %s landingTag = %q (label %q), want to-exit-a labelled Exit A", c.Email, c.LandingTag, labelOf[c.LandingTag])
		}
	}

	saveLandingAliasesForTest(t)
	if after := read(); !reflect.DeepEqual(after, before) {
		t.Fatalf("account detail after clearing differs from before:\nbefore %+v\nafter  %+v", before, after)
	}
}

// Matrix columns, drawer landings and series keep the landing-key order they had before
// aliases existed; only a client's breakdown is ranked by its merged traffic.
func TestLandingAliases_AccountViewsKeepLandingKeyOrder(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	ResetLiveSpeedsForTest()
	t.Cleanup(ResetLiveSpeedsForTest)
	setPanelTimeLocationForTest(t, "UTC")

	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	h := now.Truncate(time.Hour).Unix()
	acc := model.ClientAccount{Name: "alice", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice__a", UUID: "u1", SubID: "s1", Enable: true, AccountID: &acc.Id, LandingTag: "to-a"},
		{Email: "alice__z", UUID: "u2", SubID: "s2", Enable: true, AccountID: &acc.Id, LandingTag: "to-relay-z"},
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: h, Email: "alice__a", LandingTag: "to-a", Up: 5, Down: 5},
		{HourBucket: h, Email: "alice__a", LandingTag: "to-relay-z", Up: 0, Down: 40},
		{HourBucket: h, Email: "alice__z", LandingTag: "to-relay-z", Up: 100, Down: 900},
	}).Error; err != nil {
		t.Fatal(err)
	}
	saveLandingAliasesForTest(t, model.LandingAlias{OutboundTag: "to-relay-z", LandingTag: "to-z"})
	svc := TrafficAnalyticsService{nowFn: func() time.Time { return now }}

	type tagTotal struct {
		tag   string
		total int64
	}
	keyOrder := []tagTotal{{"to-a", 50}, {"to-z", 1000}}
	page, err := svc.GetLandingsPage("day", "2026-11-20", "", "traffic", false, 1, 25)
	if err != nil {
		t.Fatalf("GetLandingsPage: %v", err)
	}
	var cols []tagTotal
	for _, c := range page.Landings {
		cols = append(cols, tagTotal{c.Tag, c.Total})
	}
	if !slices.Equal(cols, keyOrder) {
		t.Fatalf("matrix columns = %v, want key order %v", cols, keyOrder)
	}
	detail, err := svc.GetAccountDetail(acc.Id, "day", "2026-11-20")
	if err != nil {
		t.Fatalf("GetAccountDetail: %v", err)
	}
	var landings []tagTotal
	for _, l := range detail.Landings {
		landings = append(landings, tagTotal{l.Tag, l.Total})
	}
	var series []string
	for _, s := range detail.LandingSeries {
		series = append(series, s.Tag)
	}
	if !slices.Equal(landings, keyOrder) || !slices.Equal(series, []string{"to-a", "to-z"}) {
		t.Fatalf("account landings = %v, series = %v; want key order %v", landings, series, keyOrder)
	}
	client, err := svc.GetClientDetail("alice__a", "day", "2026-11-20")
	if err != nil {
		t.Fatalf("GetClientDetail: %v", err)
	}
	var ranked []tagTotal
	for _, l := range client.Landings {
		ranked = append(ranked, tagTotal{l.Tag, l.Total})
	}
	if want := []tagTotal{{"to-z", 40}, {"to-a", 10}}; !slices.Equal(ranked, want) {
		t.Fatalf("client landings = %v, want ranked by merged total %v", ranked, want)
	}
}

// SQLite lets a non-integer primary key hold NULL unless the column says NOT NULL.
func TestLandingAliases_SchemaRefusesNullSource(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	err := db.Exec("INSERT INTO landing_aliases (outbound_tag, landing_tag) VALUES (NULL, 'to-exit-a')").Error
	if err == nil || err.Error() != "NOT NULL constraint failed: landing_aliases.outbound_tag" {
		t.Fatalf("insert with NULL outbound_tag: err = %v, want the NOT NULL constraint", err)
	}
}

func TestLandingAliases_SaveValidation(t *testing.T) {
	initTrafficLedgerTestDB(t)
	svc := &TrafficAnalyticsService{}
	stored := []model.LandingAlias{{OutboundTag: "to-relay-exit-a", LandingTag: "to-exit-a", Label: "Exit A"}}
	if _, err := svc.SaveLandingAliases(stored); err != nil {
		t.Fatalf("seed save: %v", err)
	}
	alias := func(from, to, label string) model.LandingAlias {
		return model.LandingAlias{OutboundTag: from, LandingTag: to, Label: label}
	}
	cases := []struct {
		name    string
		aliases []model.LandingAlias
		wantErr string
	}{
		{
			"self",
			[]model.LandingAlias{alias("to-exit-a", "to-exit-a", "")},
			`invalid landing alias: "to-exit-a" is mapped to itself`,
		},
		{
			"duplicate source",
			[]model.LandingAlias{alias("to-relay-a", "to-exit-a", ""), alias(" to-relay-a ", "to-exit-b", "")},
			`invalid landing alias: "to-relay-a" is mapped more than once`,
		},
		{
			"chain",
			[]model.LandingAlias{alias("to-relay2-a", "to-relay-a", ""), alias("to-relay-a", "to-exit-a", "")},
			`invalid landing alias: "to-relay2-a" maps to "to-relay-a", which is itself mapped to "to-exit-a"; chained aliases are not allowed`,
		},
		{
			"cycle",
			[]model.LandingAlias{alias("to-a", "to-b", ""), alias("to-b", "to-a", "")},
			`invalid landing alias: "to-a" maps to "to-b", which is itself mapped to "to-a"; chained aliases are not allowed`,
		},
		{
			"direct source",
			[]model.LandingAlias{alias("direct", "to-exit-a", "")},
			`invalid landing alias: "direct" is a reserved tag and cannot be mapped`,
		},
		{
			"blocked source",
			[]model.LandingAlias{alias("blocked", "to-exit-a", "")},
			`invalid landing alias: "blocked" is a reserved tag and cannot be mapped`,
		},
		{
			"legacy source",
			[]model.LandingAlias{alias("Legacy", "to-exit-a", "")},
			`invalid landing alias: "Legacy" is a reserved tag and cannot be mapped`,
		},
		{
			"empty source",
			[]model.LandingAlias{alias("to-relay-a", "to-exit-a", ""), alias("  ", "to-exit-a", "")},
			`invalid landing alias: row 2 has no outbound tag`,
		},
		{
			"empty landing",
			[]model.LandingAlias{alias("to-relay-a", " ", "")},
			`invalid landing alias: "to-relay-a" has no landing`,
		},
		{
			"reserved landing",
			[]model.LandingAlias{alias("to-relay-a", "direct", "")},
			`invalid landing alias: "to-relay-a" cannot be mapped into reserved tag "direct"`,
		},
		{
			"legacy landing",
			[]model.LandingAlias{alias("to-relay-a", "LEGACY", "")},
			`invalid landing alias: "to-relay-a" cannot be mapped into reserved tag "LEGACY"`,
		},
		{
			"prototype key landing",
			[]model.LandingAlias{alias("to-relay-a", "__proto__", "")},
			`invalid landing alias: "to-relay-a" cannot be mapped into "__proto__": the traffic page cannot show a landing by that name`,
		},
		{
			"conflicting labels",
			[]model.LandingAlias{alias("to-relay-a", "to-exit-a", "A"), alias("to-relay2-a", "to-exit-a", "Exit A")},
			`invalid landing alias: landing "to-exit-a" has conflicting labels "A" and "Exit A"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := svc.SaveLandingAliases(tc.aliases)
			if !errors.Is(err, ErrInvalidLandingAlias) || err.Error() != tc.wantErr {
				t.Fatalf("SaveLandingAliases error = %v, want %q", err, tc.wantErr)
			}
			cfg, err := svc.GetLandingAliases()
			if err != nil {
				t.Fatalf("GetLandingAliases: %v", err)
			}
			if !slices.Equal(cfg.Aliases, stored) {
				t.Fatalf("rejected save changed the table: %+v, want %+v", cfg.Aliases, stored)
			}
		})
	}

	// Xray tags are case-sensitive, so only the exact direct and blocked are reserved.
	saved, err := svc.SaveLandingAliases([]model.LandingAlias{
		alias(" to-relay2-a ", " to-exit-a ", " Exit A "),
		alias("to-relay-a", "to-exit-a", ""),
		alias("to-relay-b", "to-exit-b", ""),
		alias("DIRECT", "Blocked", ""),
	})
	want := []model.LandingAlias{
		alias("DIRECT", "Blocked", ""),
		alias("to-relay-a", "to-exit-a", ""),
		alias("to-relay-b", "to-exit-b", ""),
		alias("to-relay2-a", "to-exit-a", "Exit A"),
	}
	if err != nil || !slices.Equal(saved, want) {
		t.Fatalf("SaveLandingAliases = %+v, %v; want trimmed, sorted %+v", saved, err, want)
	}
}

// The editor offers every exit an admin may want to fold: what the running core routes
// to, what carried traffic lately on any node, and what account children are bound to.
func TestLandingAliases_GetListsKnownTags(t *testing.T) {
	db := initTrafficLedgerTestDB(t)
	previousProcess, previousResult := xrayState.snapshot()
	xrayState.replace(xray.NewTestProcess(&xray.Config{
		OutboundConfigs: []byte(`[{"tag":"direct","protocol":"freedom"},{"tag":"to-exit-a"},{"tag":"blocked"},{"protocol":"freedom"}]`),
		RouterConfig:    []byte(`{"balancers":[{"tag":"pool-a","selector":["to-"]}],"rules":[]}`),
	}, ""))
	t.Cleanup(func() {
		xrayState.mu.Lock()
		xrayState.process = previousProcess
		xrayState.result = previousResult
		xrayState.mu.Unlock()
	})

	recent := time.Now().UTC().Truncate(time.Hour).Unix()
	stale := time.Now().Add(-8 * 24 * time.Hour).UTC().Truncate(time.Hour).Unix()
	if err := db.Create(&[]model.TrafficHourly{
		{HourBucket: recent, NodeId: 2, Email: "alice", LandingTag: "to-node-exit", Up: 1},
		{HourBucket: recent, NodeId: 0, Email: "alice", LandingTag: "", Up: 1},
		{HourBucket: stale, NodeId: 0, Email: "alice", LandingTag: "to-retired", Up: 1},
	}).Error; err != nil {
		t.Fatal(err)
	}
	acc := model.ClientAccount{Name: "alice", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&[]model.ClientRecord{
		{Email: "alice__c", UUID: "u1", SubID: "s1", Enable: true, AccountID: &acc.Id, LandingTag: "to-child-exit"},
		{Email: "alice", UUID: "u2", SubID: "s2", Enable: true, AccountID: &acc.Id, LandingTag: "legacy"},
	}).Error; err != nil {
		t.Fatal(err)
	}
	saveLandingAliasesForTest(t, model.LandingAlias{OutboundTag: "to-relay-exit-a", LandingTag: "to-exit-a"})

	cfg, err := (&TrafficAnalyticsService{}).GetLandingAliases()
	if err != nil {
		t.Fatalf("GetLandingAliases: %v", err)
	}
	wantAliases := []model.LandingAlias{{OutboundTag: "to-relay-exit-a", LandingTag: "to-exit-a"}}
	wantTags := []string{"pool-a", "to-child-exit", "to-exit-a", "to-node-exit"}
	if !slices.Equal(cfg.Aliases, wantAliases) || !slices.Equal(cfg.KnownTags, wantTags) {
		t.Fatalf("GetLandingAliases = %+v, want aliases %+v and known tags %v", cfg, wantAliases, wantTags)
	}
}
