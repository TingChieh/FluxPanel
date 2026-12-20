package database

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestLifecycleFreshMarkerAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "panel.db")
	t.Cleanup(func() { _ = CloseDB() })
	var first string
	for range 2 {
		if err := InitDB(path); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := db.Raw("SELECT count(*) FROM history_of_seeders WHERE seeder_name='ClientLifecycleV1'").Scan(&n).Error; err != nil || n != 1 {
			t.Fatalf("fresh marker count = %d, %v", n, err)
		}
		var id string
		if err := db.Raw("SELECT panel_id FROM lifecycle_installation").Scan(&id).Error; err != nil || len(id) != 36 || first != "" && first != id {
			t.Fatalf("installation changed %q -> %q: %v", first, id, err)
		}
		first = id
		if err := db.Raw("SELECT count(*) FROM cutover_unit").Scan(&n).Error; err != nil || n != 0 {
			t.Fatalf("seeded units = %d, %v", n, err)
		}
	}
}

func TestLifecycleLegacyAndUnknownReader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "panel.db")
	old, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = old.Exec("CREATE TABLE legacy(id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if err = old.Close(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = CloseDB() })
	for range 2 {
		if err = InitDB(path); err != nil {
			t.Fatal(err)
		}
		var n int
		if err = db.Raw("SELECT count(*) FROM history_of_seeders WHERE seeder_name='ClientLifecycleV1'").Scan(&n).Error; err != nil || n != 0 {
			t.Fatalf("legacy marker = %d, %v", n, err)
		}
	}
	if err = db.Exec("UPDATE lifecycle_installation SET schema_version=2").Error; err != nil {
		t.Fatal(err)
	}
	for _, open := range []func(string) error{PrepareSQLiteForMigration, InitDB} {
		if err = open(path); err == nil || err.Error() != "unsupported lifecycle schema or missing installation" {
			t.Fatalf("future schema accepted: %v", err)
		}
	}
}

func TestLifecycleBackupPreservesTombstonesAndRejectsCutover(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "live.db")
	if err := InitDB(path); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = CloseDB() })
	var old string
	for _, kind := range []string{"client", "contract", "inbound"} {
		id, err := AllocateLifecycleID(db, kind, 7)
		if err != nil {
			t.Fatal(err)
		}
		if err = RetireLifecycleID(db, id); err != nil {
			t.Fatal(err)
		}
		next, err := AllocateLifecycleID(db, kind, 7)
		if err != nil || next == id {
			t.Fatalf("reused %q: %v", id, err)
		}
		if err = db.Exec("UPDATE lifecycle_identity SET retired=0,row_id=9 WHERE id=?", id).Error; err == nil || err.Error() != "retired or rebound lifecycle identity" {
			t.Fatalf("resurrected identity %v", err)
		}
		old = id
	}
	if err := db.Exec("INSERT INTO cutover_unit VALUES('u','seeded','hash','barrier','{}','deny','[]'); INSERT INTO desired_inbound VALUES('node','i',1,x'616263','digest',0,'',0,0)").Error; err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(dir, "backup.db")
	dump := filepath.Join(dir, "backup.sql")
	restored := filepath.Join(dir, "restored.db")
	if err := BackupSQLite(backup); err != nil {
		t.Fatal(err)
	}
	if err := DumpSQLite(backup, dump); err != nil {
		t.Fatal(err)
	}
	if err := RestoreSQLite(dump, restored); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{path, backup, restored} {
		for _, open := range []func(string) error{PrepareSQLiteForMigration, InitDB} {
			if err := open(file); !errors.Is(err, errLifecycleReader) {
				t.Fatalf("legacy writer admitted: %v", err)
			}
		}
		check, err := sql.Open("sqlite3", file)
		if err != nil {
			t.Fatal(err)
		}
		var mode, content string
		var retired int
		err = check.QueryRow("SELECT mode,hex(content),retired FROM cutover_unit,desired_inbound,lifecycle_identity WHERE id=?", old).Scan(&mode, &content, &retired)
		check.Close()
		if err != nil || mode != "seeded" || retired != 1 || content != "616263" {
			t.Fatalf("lost restore state %q %d %q %v", mode, retired, content, err)
		}
	}
}

func TestLifecycleJournalRetryPrecedesRevisionCheck(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "panel.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = CloseDB() })
	c := LifecycleCommand{AuthorityID: "M", Epoch: 4, CommandID: "stop-1", ContractID: "p", ClientID: "c", Actor: "operator", ExpectedRevision: 5, ExpectedMemberRevision: 7, Request: []byte(`{"mask":["enable"],"enable":false}`)}
	for _, change := range []func(*LifecycleCommand){
		func(c *LifecycleCommand) { c.CommandID = "" },
		func(c *LifecycleCommand) { c.ExpectedRevision = 0 },
		func(c *LifecycleCommand) { c.ExpectedMemberRevision = 0 },
		func(c *LifecycleCommand) { c.Request = []byte(`{"enable":false}`) },
		func(c *LifecycleCommand) { c.Request = []byte(`{"mask":["enable","enable"]}`) },
	} {
		bad := c
		change(&bad)
		if _, err := bad.Check(db, bad.ExpectedRevision, bad.ExpectedMemberRevision); !errors.Is(err, ErrLifecycleConflict) {
			t.Fatalf("accepted malformed command: %+v", bad)
		}
	}
	if _, err := c.Check(db, 5, 8); !errors.Is(err, ErrLifecycleConflict) {
		t.Fatalf("accepted stale edit: %v", err)
	}
	if saved, err := c.Check(db, 5, 7); err != nil || saved != nil {
		t.Fatalf("fresh command: %s %v", saved, err)
	}
	e := LifecycleEvent{AtMS: 100, Before: "{}", After: "{}", Result: `{"changed":false}`}
	if err := c.Append(db, e); err != nil {
		t.Fatal(err)
	}
	if saved, err := c.Check(db, 6, 8); err != nil || string(saved) != e.Result {
		t.Fatalf("lost no-op retry: %s %v", saved, err)
	}
	changed := c
	changed.Request = []byte(`{"mask":["enable"],"enable":true}`)
	if _, err := changed.Check(db, 5, 7); !errors.Is(err, ErrLifecycleConflict) {
		t.Fatal("command ID reused with changed intent")
	}
	c.Actor = "other"
	if _, err := c.Check(db, 5, 7); !errors.Is(err, ErrLifecycleConflict) {
		t.Fatalf("actor substitution: %v", err)
	}
	c.CommandID = "renew-1"
	old := int64(8)
	e.OldPeriod = &old
	if err := c.Append(db, e); err != nil {
		t.Fatal(err)
	}
	c.CommandID = "renew-2"
	if err := c.Append(db, e); err == nil || err.Error() != "duplicate lifecycle purchase" {
		t.Fatalf("double purchase: %v", err)
	}
	if err := db.Exec("DELETE FROM lifecycle_event").Error; err == nil || err.Error() != "retain lifecycle history" {
		t.Fatalf("erased history: %v", err)
	}
}

func TestLifecyclePassiveRestoreAndLostMarker(t *testing.T) {
	dir := t.TempDir()
	live, backup, dump, restored := filepath.Join(dir, "panel.db"), filepath.Join(dir, "backup.db"), filepath.Join(dir, "dump.sql"), filepath.Join(dir, "restored.db")
	t.Cleanup(func() { _ = CloseDB() })
	if err := InitDB(live); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO clients(email,enable,auto_disabled,expiry_time,updated_at) VALUES('paused',0,1,1000,1001)`).Error; err != nil {
		t.Fatal(err)
	}
	var id string
	if err := db.Raw("SELECT panel_id FROM lifecycle_installation").Scan(&id).Error; err != nil {
		t.Fatal(err)
	}
	if err := BackupSQLite(backup); err != nil {
		t.Fatal(err)
	}
	if err := DumpSQLite(backup, dump); err != nil {
		t.Fatal(err)
	}
	if err := RestoreSQLite(dump, restored); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{backup, restored} {
		if err := PrepareSQLiteForMigration(path); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			if err := InitDB(path); err != nil {
				t.Fatal(err)
			}
			var n int
			if err := db.Raw(`SELECT count(*) FROM clients,lifecycle_installation WHERE panel_id=? AND email='paused' AND enable=0 AND auto_disabled=1 AND expiry_time=1000 AND updated_at=1001 AND NOT EXISTS(SELECT 1 FROM lifecycle_member) AND NOT EXISTS(SELECT 1 FROM lifecycle_contract)`, id).Scan(&n).Error; err != nil || n != 1 {
				t.Fatalf("legacy stop changed or seeded: %d %v", n, err)
			}
			if err := db.Raw("SELECT count(*) FROM history_of_seeders WHERE seeder_name='ClientLifecycleV1'").Scan(&n).Error; err != nil || n != 1-i {
				t.Fatalf("restore marker count = %d, want %d: %v", n, 1-i, err)
			}
			if err := db.Exec("DELETE FROM history_of_seeders WHERE seeder_name='ClientLifecycleV1'").Error; err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestLifecycleRejectsAmbiguousStoredStopsAndReplacedIdentities(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "panel.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = CloseDB() })
	if err := db.Exec("INSERT OR REPLACE INTO lifecycle_installation VALUES(1,?,1)", "00000000-0000-0000-0000-000000000000").Error; err == nil || err.Error() != "immutable lifecycle installation" {
		t.Errorf("replaced installation: %v", err)
	}
	for _, bad := range []string{
		`[{"reason":"manual","scope":"member","since":1}]`,
		`[{"reason":"auto_disabled","scope":"member","since":1,"actor":"job"}]`,
		`[{"reason":"quota","scope":"member","since":1,"actor":"job"}]`,
		`[{"reason":"expiry","scope":"member","since":2,"actor":"job"}]`,
	} {
		if err := db.Exec("INSERT INTO lifecycle_member VALUES('c',1,'a',1,1,0,'null',?,'[]',0)", bad).Error; err == nil || err.Error() != "invalid lifecycle stop set" {
			t.Fatalf("stored %s: %v", bad, err)
		}
	}
	if err := db.Exec(`INSERT INTO lifecycle_member VALUES('c',1,'a',1,1,0,'null','[{"reason":"manual","scope":"member","since":1,"actor":"admin"},{"reason":"quota","scope":"member","since":1,"actor":"job","window":0}]','[]',0)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE lifecycle_member SET stops='[{}]'").Error; err == nil || err.Error() != "invalid lifecycle stop set" {
		t.Fatalf("invalid stop update: %v", err)
	}
}

func TestLifecyclePassiveReaderRejectsIsolatedHistory(t *testing.T) {
	for _, tc := range []struct{ table, insert string }{
		{"lifecycle_identity", "INSERT INTO lifecycle_identity VALUES('c','client',NULL,1)"},
		{"lifecycle_event", "INSERT INTO lifecycle_event VALUES('M',4,'stop-1','p',NULL,lower(hex(zeroblob(32))),'admin',1,NULL,10,'{}','{}','{}',NULL)"},
	} {
		t.Run(tc.table, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "panel.db")
			t.Cleanup(func() { _ = CloseDB() })
			if err := InitDB(path); err != nil {
				t.Fatal(err)
			}
			if err := db.Exec(tc.insert).Error; err != nil {
				t.Fatal(err)
			}
			if err := CloseDB(); err != nil {
				t.Fatal(err)
			}
			if err := PrepareSQLiteForMigration(path); !errors.Is(err, errLifecycleReader) {
				t.Errorf("restore admitted %s alone: %v", tc.table, err)
			}
			if err := InitDB(path); !errors.Is(err, errLifecycleReader) {
				t.Errorf("startup admitted %s alone: %v", tc.table, err)
			}
		})
	}
}

func seedLifecycleBinding(t *testing.T) {
	t.Helper()
	if err := db.Exec(`INSERT INTO lifecycle_contract VALUES(
		'a','u','M',1,'master','master','account','account1',1,1,0,0,NULL,0,0,
		'none',0,'UTC',0,100,0,'[]',0,1,0,0);
		INSERT INTO lifecycle_member VALUES('c',4,'a',1,1,0,'null','[]','[]',0)`).Error; err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleTerminalBindings(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "panel.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = CloseDB() })
	seedLifecycleBinding(t)
	reject := func(query, want string) {
		t.Helper()
		if err := db.Exec(query).Error; err == nil || err.Error() != want {
			t.Errorf("%s: got %v, want %s", query, err, want)
		}
	}
	reject("UPDATE lifecycle_member SET client_row_id=5", "retired or rebound lifecycle member")
	if err := db.Exec(`UPDATE lifecycle_member SET deleted=1,client_row_id=NULL;
		UPDATE lifecycle_contract SET deleted=1`).Error; err != nil {
		t.Fatal(err)
	}
	reject("UPDATE lifecycle_contract SET deleted=0", "retired lifecycle contract")
	reject("UPDATE lifecycle_member SET deleted=0,client_row_id=99", "retired or rebound lifecycle member")
}

func TestLifecycleStopNumbers(t *testing.T) {
	if err := InitDB(filepath.Join(t.TempDir(), "panel.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = CloseDB() })
	seedLifecycleBinding(t)
	const member = "UPDATE lifecycle_member SET stops=?"
	const contract = "UPDATE lifecycle_contract SET stops=?"
	for _, tc := range []struct{ query, stops string }{
		{member, `[{"reason":"manual","scope":"member","actor":"admin","since":true}]`},
		{member, `[{"reason":"quota","scope":"member","actor":"job","since":1,"window":false}]`},
		{contract, `[{"reason":"quota","scope":"parent","actor":"job","since":1,"period":true}]`},
		{member, `[{"reason":"quota","scope":"member","actor":"job","since":1,"window":9223372036854775808}]`},
		{contract, `[{"reason":"quota","scope":"parent","actor":"job","since":1,"period":9223372036854775808}]`},
	} {
		if err := db.Exec(tc.query, tc.stops).Error; err == nil || err.Error() != "invalid lifecycle stop set" {
			t.Errorf("stored %s: %v", tc.stops, err)
		}
	}
	if err := db.Exec(contract, `[{"reason":"quota","scope":"parent","actor":"job","since":1,"period":1}]`).Error; err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleReopenUpgradesStopView(t *testing.T) {
	path := filepath.Join(t.TempDir(), "panel.db")
	t.Cleanup(func() { _ = CloseDB() })
	if err := InitDB(path); err != nil {
		t.Fatal(err)
	}
	// An earlier passive schema used the SQL type after boolean coercion.
	if err := db.Exec(`DROP VIEW lifecycle_invalid_stops;
		CREATE VIEW lifecycle_invalid_stops AS
		SELECT 'member' AS kind, client_id AS id FROM lifecycle_member,json_each(stops) AS entry
		WHERE typeof(entry.value->>'since')<>'integer'`).Error; err != nil {
		t.Fatal(err)
	}
	if err := InitDB(path); err != nil {
		t.Fatal(err)
	}
	seedLifecycleBinding(t)
	if err := db.Exec(`UPDATE lifecycle_member SET stops='[{"reason":"manual","scope":"member","actor":"admin","since":true}]'`).Error; err == nil || err.Error() != "invalid lifecycle stop set" {
		t.Fatalf("reopened stale stop view: %v", err)
	}
}
