package database

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database/model"
)

// An upgrade restarts the core without the disabled clients, whose names the old build never
// stored; only names of this host's own inbounds belong in the table.
func TestCoreClientNamesBackfillCoversDisabledLocalClients(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "x-ui.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = CloseDB() })
	for _, q := range []string{
		`DELETE FROM history_of_seeders WHERE seeder_name = 'CoreClientNamesBackfill'`,
		`INSERT INTO inbounds(id,user_id,port,protocol,tag,settings,node_id) VALUES(1,1,1001,'vless','local-in','{"clients":[]}',NULL),(2,1,1002,'vless','node-in','{"clients":[]}',7)`,
		`INSERT INTO clients(id,email,enable) VALUES(1,'on',1),(2,'off',0)`,
		`INSERT INTO client_inbounds(client_id,inbound_id) VALUES(1,1),(2,1),(1,2)`,
	} {
		if err := db.Exec(q).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := runSeeders(false); err != nil {
		t.Fatal(err)
	}
	var got []model.CoreClientName
	if err := db.Order("email").Find(&got).Error; err != nil {
		t.Fatal(err)
	}
	want := []model.CoreClientName{{Email: "off", InboundTag: "local-in"}, {Email: "on", InboundTag: "local-in"}}
	if !slices.Equal(got, want) {
		t.Fatalf("backfilled %v, want %v", got, want)
	}
}
