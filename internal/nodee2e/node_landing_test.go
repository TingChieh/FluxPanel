package nodee2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
)

// seedHourlies writes traffic history rows as if the panel's own ledger had flushed
// them; it must not run against a live panel.
func (p *panel) seedHourlies(rows []model.TrafficHourly) {
	p.t.Helper()
	if p.cmd != nil {
		p.t.Fatalf("%s: seedHourlies on a running panel", p.name)
	}
	sharedDBMu.Lock()
	defer sharedDBMu.Unlock()
	if err := database.InitDB(filepath.Join(p.dir, "db", "x-ui.db")); err != nil {
		p.t.Fatalf("%s: open db: %v", p.name, err)
	}
	defer func() { _ = database.CloseDB() }()
	if err := database.GetDB().Create(&rows).Error; err != nil {
		p.t.Fatalf("%s: seed hourlies: %v", p.name, err)
	}
}

// hourlyByLanding reads a running panel's history for one node, hour and client
// through a separate read-only connection.
func (p *panel) hourlyByLanding(nodeID int, hour int64, email string) (map[string][2]int64, error) {
	conn, err := gorm.Open(sqlite.Open("file:"+filepath.Join(p.dir, "db", "x-ui.db")+"?mode=ro"), &gorm.Config{})
	if err != nil {
		return nil, err
	}
	sqlDB, err := conn.DB()
	if err != nil {
		return nil, err
	}
	defer sqlDB.Close()
	var rows []model.TrafficHourly
	if err := conn.Where("node_id = ? AND hour_bucket = ? AND email = ?", nodeID, hour, email).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := map[string][2]int64{}
	for _, r := range rows {
		out[r.LandingTag] = [2]int64{r.Up, r.Down}
	}
	return out, nil
}

// The master books node traffic per client but cannot see the node's routing; across
// ticks it must pull the node's landing shares and split its own unattributed rows.
func TestNodeLandingSplit(t *testing.T) {
	bin := panelBinary(t)
	master := newPanel(t, bin, "master")
	node := newPanel(t, bin, "node")
	hour := time.Now().UTC().Truncate(time.Hour).Unix()
	node.seedHourlies([]model.TrafficHourly{
		{HourBucket: hour, Email: "hk@e2e", LandingTag: "to-exit-a", Up: 30, Down: 300},
		{HourBucket: hour, Email: "hk@e2e", LandingTag: "to-exit-b", Up: 10, Down: 100},
	})
	// The first node the master adds gets id 1.
	master.seedHourlies([]model.TrafficHourly{{HourBucket: hour, NodeId: 1, Email: "hk@e2e", Up: 4000, Down: 8000}})
	linkToken := node.mintToken("master-link", "node-sync")
	master.start()
	node.start()

	var nodeView struct {
		Id int `json:"id"`
	}
	obj := master.call(http.MethodPost, "/panel/api/nodes/add", map[string]any{
		"name": "hk", "scheme": "http", "address": "127.0.0.1", "port": node.port, "basePath": "/",
		"apiToken": linkToken, "enable": true, "allowPrivateAddress": true,
	})
	if err := json.Unmarshal(obj, &nodeView); err != nil || nodeView.Id != 1 {
		t.Fatalf("node add = %s (%v), want id 1 to match the seeded history", obj, err)
	}

	want := map[string][2]int64{"to-exit-a": {3000, 6000}, "to-exit-b": {1000, 2000}}
	// The split rides the 60s ledger flush, so allow two of them.
	eventually(t, 150*time.Second, "the master splits the node's unattributed hour by landing", func() (bool, string) {
		got, err := master.hourlyByLanding(1, hour, "hk@e2e")
		if err != nil {
			return false, err.Error()
		}
		ok := len(got) == len(want) && got["to-exit-a"] == want["to-exit-a"] && got["to-exit-b"] == want["to-exit-b"]
		return ok, fmt.Sprintf("rows by landing = %v, want %v", got, want)
	})
}
