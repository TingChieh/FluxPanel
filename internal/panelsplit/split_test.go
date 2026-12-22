package panelsplit

import (
	"bytes"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/crypto/nodetoken"
	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/util/crypto"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/web/service"

	"github.com/google/uuid"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func key(t *testing.T, path string) *nodetoken.Codec {
	t.Helper()
	k := make([]byte, 32)
	_, err := rand.Read(k)
	must(t, err)
	must(t, os.WriteFile(path, fmt.Appendf(nil, `{"active":"k","keys":{"k":"%s"}}`, base64.StdEncoding.EncodeToString(k)), 0o600))
	ring, err := (nodetoken.FileKeySource{Path: path}).Load()
	must(t, err)
	c, err := nodetoken.NewCodec(nodetoken.ModeRequired, ring)
	must(t, err)
	return c
}

const sourceNamesSince = "2026-01-02T03:04:05.000000006Z"

func fixture(t *testing.T) (Options, *nodetoken.Codec, *nodetoken.Codec) {
	t.Helper()
	dir := t.TempDir()
	o := Options{Source: filepath.Join(dir, "master.db"), Seed: filepath.Join(dir, "seed.db"), ControllerKey: filepath.Join(dir, "src.key"), NodeKey: filepath.Join(dir, "node.key"), Name: "edge", Address: "edge.example.org", Pin: strings.Repeat("ab", 32)}
	src, dst := key(t, o.ControllerKey), key(t, o.NodeKey)
	old := nodetoken.Active()
	t.Cleanup(func() { nodetoken.Init(old) })
	nodetoken.Init(src)
	dbtest.InitDB(t, o.Source)
	db := database.GetDB()
	must(t, db.Exec("ALTER TABLE clients ADD COLUMN limit_hwid integer default 0").Error)
	must(t, db.Exec(`DELETE FROM settings WHERE key IN ('panelGuid','xrayTemplateConfig')`).Error)
	must(t, db.Exec(`INSERT INTO settings(key,value) VALUES ('panelGuid',?),('xrayTemplateConfig','{"routing":{"rules":[]},"outbounds":[{"protocol":"freedom","tag":"exit"}]}')`, uuid.NewString()).Error)
	body, err := src.EncryptBound([]byte("inbounds/settings"), `{"clients":[{"email":"alice","enable":true,"id":"4ff4b766-ff9a-4ac7-b5ed-44f856f23506"}],"decryption":"none"}`)
	must(t, err)
	stream, err := src.EncryptBound([]byte("inbounds/stream_settings"), `{"network":"tcp"}`)
	must(t, err)
	must(t, db.Exec(`INSERT INTO settings(key,value) VALUES ('xrayInboundNamesSince',?),('restartXrayOnClientDisable','false')`, sourceNamesSince).Error)
	must(t, db.Exec(`INSERT INTO core_client_names(email,inbound_tag) VALUES ('removed','edge-in')`).Error)
	must(t, db.Exec(`INSERT INTO nodes(id,name,address,enable) VALUES(1,'existing','old.example.org',1)`).Error)
	must(t, db.Exec(`INSERT INTO inbounds(id,user_id,port,protocol,tag,settings,stream_settings,node_id,enable,up,down) VALUES(2,1,12345,'vless','edge-in',?,?,NULL,1,60,140),(3,1,12345,'vless','old-in',?,?,1,1,40,60)`, body, stream, body, stream).Error)
	must(t, db.Exec(`INSERT INTO client_accounts(id,name) VALUES(1,'account')`).Error)
	must(t, db.Exec(`INSERT INTO clients(id,email,account_id,uuid,enable) VALUES(1,'alice',1,'4ff4b766-ff9a-4ac7-b5ed-44f856f23506',1)`).Error)
	must(t, db.Exec(`INSERT INTO client_inbounds(client_id,inbound_id) VALUES(1,2),(1,3)`).Error)
	must(t, db.Exec(`INSERT INTO client_traffics(inbound_id,email,enable,up,down,total,expiry_time,quota_revision) VALUES(3,'alice',1,100,200,10000,4102444800000,7)`).Error)
	must(t, db.Exec(`INSERT INTO node_client_traffics(node_id,email,up,down,acc_up,acc_down) VALUES(1,'alice',30,60,40,60)`).Error)
	must(t, db.Exec(`INSERT INTO traffic_hourlies(hour_bucket,node_id,email,landing_tag,up,down) VALUES(10,0,'alice','exit',60,140)`).Error)
	must(t, database.CloseDB())
	nodetoken.Init(dst)
	must(t, database.InitDB(o.Seed))
	_, _, err = database.EnsureFirstUser()
	must(t, err)
	db = database.GetDB()
	must(t, db.Exec(`DELETE FROM settings WHERE key IN ('webPort','webBasePath','webCertFile','webKeyFile','panelGuid')`).Error)
	must(t, db.Exec(`INSERT INTO settings(key,value) VALUES ('xrayInboundNamesSince','2026-06-07T08:09:10Z')`).Error)
	must(t, db.Exec(`INSERT INTO settings(key,value) VALUES ('webPort','22054'),('webBasePath','/panel-node/'),('webCertFile','cert.pem'),('webKeyFile','key.pem'),('panelGuid',?)`, uuid.NewString()).Error)
	must(t, database.CloseDB())
	return o, src, dst
}

func check(t *testing.T, db *sql.DB, q string, args ...any) {
	t.Helper()
	var ok bool
	must(t, db.QueryRowContext(t.Context(), "SELECT "+q, args...).Scan(&ok))
	if !ok {
		t.Fatal(q)
	}
}

func TestSplitAndSync(t *testing.T) {
	o, src, dst := fixture(t)
	o.APIPort, o.MetricsPort = 62790, 11112
	original, err := os.ReadFile(o.Source)
	must(t, err)
	seed, err := os.ReadFile(o.Seed)
	must(t, err)
	dry, err := Run(o)
	must(t, err)
	o.Out = filepath.Join(t.TempDir(), "staged")
	r, err := Run(o)
	must(t, err)
	if dry != r || r != (Report{NodeID: 2, Inbounds: 1, Clients: 1}) {
		t.Fatalf("reports: %+v %+v", dry, r)
	}
	for path, want := range map[string][]byte{o.Source: original, o.Seed: seed} {
		got, e := os.ReadFile(path)
		must(t, e)
		if !bytes.Equal(got, want) {
			t.Fatal("modified input")
		}
	}
	for _, name := range []string{"node.db", "controller.db", "READY"} {
		info, e := os.Stat(filepath.Join(o.Out, name))
		must(t, e)
		if info.Mode().Perm() != 0o600 {
			t.Fatal(info.Mode())
		}
	}
	nodetoken.Init(dst)
	must(t, database.InitDB(filepath.Join(o.Out, "node.db")))
	db, err := database.GetDB().DB()
	must(t, err)
	check(t, db, "count(*)=0 FROM nodes")
	check(t, db, "count(*)=1 AND min(port)=12345 AND min(tag)='edge-in' FROM inbounds WHERE node_id IS NULL")
	check(t, db, "up=60 AND down=140 AND inbound_id=2 AND quota_revision=7 FROM client_traffics")
	check(t, db, "up=100 AND down=200 FROM client_global_traffics")
	check(t, db, "count(*)=1 FROM client_inbounds")
	check(t, db, "up=60 AND down=140 AND node_id=0 FROM traffic_hourlies WHERE hour_bucket=10")
	check(t, db, "value LIKE '%exit%' FROM settings WHERE key='xrayTemplateConfig'")
	// The node resumes the source's access log, whose lines already carry per-inbound names.
	check(t, db, "count(*)=1 AND min(value)=? FROM settings WHERE key='xrayInboundNamesSince'", sourceNamesSince)
	check(t, db, "count(*)=1 FROM core_client_names WHERE email='removed' AND inbound_tag='edge-in'")
	check(t, db, "count(*)=1 AND min(value)='false' FROM settings WHERE key='restartXrayOnClientDisable'")
	var hash string
	must(t, db.QueryRowContext(t.Context(), "SELECT token FROM api_tokens WHERE scope='node-sync'").Scan(&hash))
	svc := &service.InboundService{}
	ibs, err := svc.GetAllInbounds()
	must(t, err)
	if len(ibs) != 1 || !strings.Contains(ibs[0].Settings, "alice") || len(ibs[0].ClientStats) != 1 {
		t.Fatal("missing node client")
	}
	must(t, database.CloseDB())
	nodetoken.Init(src)
	must(t, database.InitDB(filepath.Join(o.Out, "controller.db")))
	db, err = database.GetDB().DB()
	must(t, err)
	check(t, db, "count(*)=0 FROM inbounds WHERE node_id IS NULL")
	check(t, db, `json_extract(value,'$.inbounds[0].port')=62790 AND json_extract(value,'$.metrics.listen')='127.0.0.1:11112' FROM settings WHERE key='xrayTemplateConfig'`)
	check(t, db, "node_id=1 FROM inbounds WHERE id=3")
	check(t, db, "node_id=2 AND tag='edge-in' FROM inbounds WHERE id=2")
	check(t, db, "count(*)=2 FROM client_inbounds")
	check(t, db, "node_id=2 AND up=60 FROM traffic_hourlies WHERE hour_bucket=10")
	var enc string
	must(t, db.QueryRowContext(t.Context(), "SELECT api_token FROM nodes WHERE id=2 AND enable=0 AND tls_verify_mode='pin'").Scan(&enc))
	plain, err := src.Decrypt(2, enc)
	must(t, err)
	if !nodetoken.IsEncrypted(enc) || crypto.HashTokenSHA256(plain) != hash {
		t.Fatal("sync token mismatch")
	}
	snap := &runtime.TrafficSnapshot{Inbounds: ibs}
	for _, added := range []int64{0, 5, 5} {
		ibs[0].ClientStats[0].Up = 60 + added
		ibs[0].Up = 60 + added
		_, err = svc.SetRemoteTraffic(2, snap, false, false)
		must(t, err)
		check(t, db, "up=? AND down=200 AND total=10000 AND expiry_time=4102444800000 AND quota_revision=7 FROM client_traffics WHERE email='alice'", 100+added)
	}
	must(t, database.CloseDB())
}

func TestRefusals(t *testing.T) {
	o, _, _ := fixture(t)
	o.Out = filepath.Join(t.TempDir(), "stage")
	for _, tc := range []struct {
		name, want string
		change     func(*Options)
	}{
		{"controller port collision", "distinct", func(x *Options) { x.APIPort = 12345; x.MetricsPort = 12345 }},
		{"same key", "independent", func(x *Options) { x.NodeKey = x.ControllerKey }},
		{"occupied seed", "non-empty", func(x *Options) { x.Seed = x.Source }},
		{"wrong key", "cannot decode", func(x *Options) { key(t, x.ControllerKey) }},
		{"WAL", "sidecar", func(x *Options) { must(t, os.WriteFile(x.Source+"-wal", nil, 0o600)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := o
			tc.change(&x)
			if _, err := Run(x); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
			if _, err := os.Stat(o.Out); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("partial pair published")
			}
		})
	}
	o.Out = filepath.Dir(o.Source)
	if _, err := Run(o); !errors.Is(err, os.ErrExist) {
		t.Fatalf("overwrite: %v", err)
	}
}

func TestSharedShadowsocksConfig(t *testing.T) {
	o, src, dst := fixture(t)
	nodetoken.Init(src)
	must(t, database.InitDB(o.Source))
	db := database.GetDB()
	for id := 2; id <= 5; id++ {
		must(t, db.Exec("INSERT INTO nodes(id,name,address,enable) VALUES(?,?,?,1)", id, fmt.Sprintf("old-%d", id), fmt.Sprintf("old-%d.example.org", id)).Error)
	}
	ssKey := func() string {
		buf := make([]byte, 32)
		_, err := rand.Read(buf)
		must(t, err)
		return base64.StdEncoding.EncodeToString(buf)
	}
	var clients []map[string]any
	for id := 1; id <= 16; id++ {
		email := fmt.Sprintf("client-%d", id)
		password := ssKey()
		if id == 1 {
			email = "alice"
			must(t, db.Exec("UPDATE clients SET password=? WHERE id=1", password).Error)
		} else {
			must(t, db.Exec("INSERT INTO clients(id,email,password,enable) VALUES(?,?,?,1)", id, email, password).Error)
			must(t, db.Exec("INSERT INTO client_traffics(email,inbound_id,enable,up,down) VALUES(?,2,1,0,0)", email).Error)
		}
		clients = append(clients, map[string]any{"email": email, "password": password, "enable": true})
	}
	must(t, db.Exec("DELETE FROM client_inbounds WHERE inbound_id=2").Error)
	must(t, db.Exec("DELETE FROM inbounds WHERE id=2").Error)
	stream, err := src.EncryptBound([]byte("inbounds/stream_settings"), `{"network":"tcp"}`)
	must(t, err)
	for i := 0; i < 14; i++ {
		id := 2 + i*2
		body, err := json.Marshal(map[string]any{"method": "2022-blake3-aes-256-gcm", "network": "tcp,udp", "clients": clients, "password": ssKey()})
		must(t, err)
		settings, err := src.EncryptBound([]byte("inbounds/settings"), string(body))
		must(t, err)
		must(t, db.Exec("INSERT INTO inbounds(id,user_id,port,protocol,tag,settings,stream_settings,enable,listen,sniffing) VALUES(?,1,?,'shadowsocks',?,?,?,1,'','{}')", id, 18000+i, fmt.Sprintf("test-%d", id), settings, stream).Error)
		must(t, db.Exec("INSERT INTO client_inbounds(client_id,inbound_id) SELECT id,? FROM clients", id).Error)
	}
	readConfig := func() map[string]string {
		cfg, err := (&service.XrayService{}).GetXrayConfig()
		must(t, err)
		result := map[string]string{}
		for _, ib := range cfg.InboundConfigs {
			if ib.Protocol != "shadowsocks" {
				continue
			}
			var body struct{ Clients []json.RawMessage }
			must(t, json.Unmarshal(ib.Settings, &body))
			if len(body.Clients) != 16 {
				t.Fatalf("got %d clients", len(body.Clients))
			}
			result[ib.Tag] = fmt.Sprintf("%d %s %s", ib.Port, ib.Settings, ib.StreamSettings)
		}
		return result
	}
	before := readConfig()
	if len(before) != 14 {
		t.Fatalf("source count %d", len(before))
	}
	must(t, database.CloseDB())
	o.Out = filepath.Join(t.TempDir(), "result")
	r, err := Run(o)
	must(t, err)
	if r != (Report{NodeID: 6, Inbounds: 14, Clients: 16}) {
		t.Fatalf("report %+v", r)
	}
	nodetoken.Init(dst)
	must(t, database.InitDB(filepath.Join(o.Out, "node.db")))
	after := readConfig()
	if len(after) != len(before) {
		t.Fatal("inbound count changed")
	}
	for tag, body := range before {
		if after[tag] != body {
			t.Fatalf("generated config changed for %s", tag)
		}
	}
	must(t, database.CloseDB())
	nodetoken.Init(src)
	must(t, database.InitDB(filepath.Join(o.Out, "controller.db")))
	if len(readConfig()) != 0 {
		t.Fatal("controller still listens on migrated ports")
	}
	must(t, database.CloseDB())
}

// Releases up to 1.2.8 have no core_client_names table and never ran its backfill.
func dropCoreNames(t *testing.T, path string) {
	t.Helper()
	db, err := sql.Open("sqlite3", path)
	must(t, err)
	_, err = db.ExecContext(t.Context(), "DROP TABLE core_client_names; DELETE FROM history_of_seeders WHERE seeder_name='CoreClientNamesBackfill'")
	must(t, err)
	must(t, db.Close())
}

// The node's core is not given a disabled client, so only the stored names decode its old lines.
func TestSplitSourceWithoutCoreNames(t *testing.T) {
	for _, tc := range []struct {
		name    string
		oldSeed bool
	}{{"old seed", true}, {"upgraded seed", false}} {
		t.Run(tc.name, func(t *testing.T) {
			o, _, dst := fixture(t)
			dropCoreNames(t, o.Source)
			if tc.oldSeed {
				dropCoreNames(t, o.Seed)
			}
			src, err := sql.Open("sqlite3", o.Source)
			must(t, err)
			_, err = src.ExecContext(t.Context(), "UPDATE clients SET enable=0")
			must(t, err)
			must(t, src.Close())
			o.Out = filepath.Join(t.TempDir(), "staged")
			_, err = Run(o)
			must(t, err)
			nodetoken.Init(dst)
			must(t, database.InitDB(filepath.Join(o.Out, "node.db")))
			t.Cleanup(func() { _ = database.CloseDB() })
			node, err := database.GetDB().DB()
			must(t, err)
			check(t, node, "count(*)=1 AND min(email)='alice' AND min(inbound_tag)='edge-in' FROM core_client_names")
		})
	}
}

func TestSplitRefusesToDropCoreNames(t *testing.T) {
	o, _, _ := fixture(t)
	dropCoreNames(t, o.Seed)
	if _, err := Run(o); err == nil || !strings.Contains(err.Error(), "missing seed table core_client_names") {
		t.Fatalf("want a refusal naming the missing seed table, got %v", err)
	}
}

func TestRejectIncompatibleBackup(t *testing.T) {
	for _, tc := range []struct{ ddl, want string }{
		{"UPDATE clients SET limit_hwid=1", "nonzero legacy hardware limit"},
		{"ALTER TABLE clients ADD COLUMN future_policy integer", "missing seed columns in clients"},
		{"UPDATE nodes SET config_dirty=1", "finish outstanding node changes"},
		{"UPDATE inbounds SET tag='n2-local' WHERE id=2", "ambiguous node prefix"},
		{"DELETE FROM client_traffics", "incomplete client"},
		{"UPDATE inbounds SET port=22054 WHERE id=2", "port conflicts"},
		{"UPDATE inbounds SET node_id=1", "no local inbounds"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			o, _, _ := fixture(t)
			db, err := sql.Open("sqlite3", o.Source)
			must(t, err)
			_, err = db.ExecContext(t.Context(), tc.ddl)
			must(t, err)
			must(t, db.Close())
			o.Out = filepath.Join(t.TempDir(), "pair")
			if _, err = Run(o); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %s, got %v", tc.want, err)
			}
			if _, err = os.Stat(o.Out); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("partial pair published")
			}
		})
	}
}
