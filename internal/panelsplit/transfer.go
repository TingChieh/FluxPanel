package panelsplit

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/TingChieh/FluxPanel/internal/crypto/nodetoken"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/util/crypto"
	"github.com/TingChieh/FluxPanel/internal/util/random"
	"github.com/TingChieh/FluxPanel/internal/web/service"

	"github.com/google/uuid"
)

func rejectRows(tx *sql.Tx, query, reason string) error {
	var found bool
	if err := tx.QueryRowContext(context.Background(), "SELECT EXISTS("+query+")").Scan(&found); err != nil {
		return fmt.Errorf("%s check: %w", reason, err)
	}
	if found {
		return errors.New(reason)
	}
	return nil
}

func validate(tx *sql.Tx) error {
	for _, schema := range []string{"main", "edge"} {
		if err := rejectRows(tx, "SELECT 1 FROM "+schema+".sqlite_master WHERE type='trigger' AND tbl_name NOT GLOB 'lifecycle_*'", "unexpected SQLite trigger"); err != nil {
			return err
		}
		if err := rejectRows(tx, "SELECT key FROM "+schema+".settings GROUP BY key HAVING count(*)>1", "duplicate settings"); err != nil {
			return err
		}
		for _, table := range strings.Fields("cutover_unit lifecycle_identity lifecycle_contract lifecycle_member lifecycle_binding lifecycle_event lifecycle_account_contribution usage_cursor usage_hour usage_pending sample_fence scheduled_open desired_inbound replica_fence replica_inbound replica_receipt replica_link replica_member master_lease master_peer node_pending_resets client_global_traffics outbound_subscriptions sub_balancers") {
			if err := rejectRows(tx, "SELECT 1 FROM "+schema+"."+table, "unsupported state in "+schema+"."+table); err != nil {
				return err
			}
		}
	}
	for _, table := range strings.Fields("nodes clients client_accounts client_inbounds inbounds client_traffics node_client_traffics inbound_fallbacks inbound_reach_grants hosts traffic_hourlies traffic_dailies access_audit_dailies access_audit_client_ips") {
		if err := rejectRows(tx, "SELECT 1 FROM edge."+table, "non-empty node seed: "+table); err != nil {
			return err
		}
	}
	for _, c := range []struct{ query, reason string }{
		{"SELECT 1 WHERE (SELECT panel_id FROM main.lifecycle_installation) IS (SELECT panel_id FROM edge.lifecycle_installation)", "use an independently initialized node seed"},
		{"SELECT 1 WHERE (SELECT count(*) FROM edge.users)<>1", "seed must contain one independent admin"},
		{"SELECT 1 FROM nodes WHERE coalesce(outbound_tag,'')<>'' UNION ALL SELECT 1 FROM settings WHERE key='panelOutbound' AND value<>''", "controller depends on local Xray outbound"},
		{"SELECT 1 FROM nodes WHERE config_dirty=1", "finish outstanding node changes first"},
		{"SELECT 1 WHERE NOT EXISTS(SELECT 1 FROM inbounds WHERE node_id IS NULL)", "no local inbounds"},
		{"SELECT 1 FROM inbounds WHERE node_id IS NULL AND (protocol NOT IN ('shadowsocks','vless','vmess','trojan','hysteria') OR port NOT BETWEEN 1 AND 65535 OR coalesce(tag,'')='')", "unsupported local inbound"},
		{"SELECT 1 FROM inbound_fallbacks WHERE master_id IN (SELECT id FROM inbounds WHERE node_id IS NULL) OR child_id IN (SELECT id FROM inbounds WHERE node_id IS NULL)", "local managed fallbacks require review"},
		{"SELECT 1 FROM client_inbounds b JOIN inbounds i ON i.id=b.inbound_id LEFT JOIN clients c ON c.id=b.client_id LEFT JOIN client_traffics t ON t.email=c.email LEFT JOIN client_accounts a ON a.id=c.account_id WHERE i.node_id IS NULL AND (c.id IS NULL OR t.id IS NULL OR (c.account_id IS NOT NULL AND a.id IS NULL))", "incomplete client, account or traffic record"},
		{"SELECT 1 FROM client_traffics t JOIN inbounds i ON i.id=t.inbound_id WHERE i.node_id IS NULL AND NOT EXISTS (SELECT 1 FROM client_inbounds b JOIN clients c ON c.id=b.client_id WHERE c.email=t.email AND b.inbound_id=i.id)", "unattached local traffic"},
		{"SELECT 1 FROM inbounds WHERE node_id IS NOT NULL AND node_id NOT IN (SELECT id FROM nodes)", "dangling node assignment"},
	} {
		if err := rejectRows(tx, c.query, c.reason); err != nil {
			return err
		}
	}
	return nil
}

func checkControllerKeys(tx *sql.Tx, src *nodetoken.Codec) error {
	ctx := context.Background()
	rows, err := tx.QueryContext(ctx, "SELECT id,api_token FROM nodes WHERE coalesce(api_token,'')<>''")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int
		var token string
		if err = rows.Scan(&id, &token); err != nil {
			return err
		}
		if _, err = src.Decrypt(id, token); err != nil {
			return fmt.Errorf("cannot decode credentials for existing node %d", id)
		}
	}
	return rows.Err()
}

func register(tx *sql.Tx, o Options, src *nodetoken.Codec, r *Report) error {
	if err := checkControllerKeys(tx, src); err != nil {
		return err
	}
	var port int
	var base string
	if err := tx.QueryRowContext(context.Background(), `SELECT p.value,b.value FROM edge.settings p,edge.settings b
 WHERE p.key='webPort' AND b.key='webBasePath' AND
 (SELECT count(*) FROM edge.settings WHERE key IN ('webCertFile','webKeyFile') AND value<>'')=2`).Scan(&port, &base); err != nil || port < 1 || port > 65535 || !strings.HasPrefix(base, "/") || !strings.HasSuffix(base, "/") {
		return errors.New("configure seed webPort, webBasePath and TLS files")
	}
	var guid string
	if _, err := tx.ExecContext(context.Background(), "INSERT INTO edge.settings(key,value) SELECT 'panelGuid',? WHERE NOT EXISTS(SELECT 1 FROM edge.settings WHERE key='panelGuid')", uuid.NewString()); err != nil {
		return err
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT value FROM edge.settings WHERE key='panelGuid' AND value NOT IN (SELECT coalesce(guid,'') FROM nodes)
 AND value<>(SELECT value FROM main.settings WHERE key='panelGuid' AND value<>'')`).Scan(&guid); err != nil || uuid.Validate(guid) != nil {
		return errors.New("missing or conflicting panel identity")
	}
	if err := rejectRows(tx, "SELECT 1 FROM nodes WHERE id<=0", "invalid node id"); err != nil {
		return err
	}
	var existing int
	if err := tx.QueryRowContext(context.Background(), "SELECT count(*) FROM nodes WHERE address=? AND port=?", o.Address, port).Scan(&existing); err != nil || existing != 0 {
		return errors.New("duplicate or unreadable node address")
	}
	result, err := tx.ExecContext(context.Background(), `INSERT INTO nodes(name,address,port,base_path,scheme,tls_verify_mode,pinned_cert_sha256,enable,inbound_sync_mode,guid,api_token,status,config_dirty)
 VALUES(?,?,?,?,'https','pin',?,0,'all',?,'','unknown',0)`, o.Name, o.Address, port, base, o.Pin, guid)
	if err != nil {
		return err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return err
	}
	r.NodeID = int(id)
	token := random.Seq(48)
	stored, err := src.Encrypt(r.NodeID, token)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(context.Background(), "UPDATE nodes SET api_token=? WHERE id=?", stored, id); err != nil {
		return err
	}
	if _, err = tx.ExecContext(context.Background(), "DELETE FROM edge.api_tokens"); err != nil {
		return err
	}
	_, err = tx.ExecContext(context.Background(), "INSERT INTO edge.api_tokens(name,token,enabled,created_at,scope) VALUES('controller',?,1,?,?)", crypto.HashTokenSHA256(token), time.Now().Unix(), model.ApiScopeNodeSync)
	return err
}

// Old installations can have a different physical column order after migrations.
func copyRows(tx *sql.Tx, table, filter string) error {
	ctx := context.Background()
	source := "SELECT name FROM pragma_table_info('" + table + "','main')"
	target := "SELECT name FROM pragma_table_info('" + table + "','edge')"
	if err := rejectRows(tx, target+" EXCEPT "+source, "missing source columns in "+table); err != nil {
		return err
	}
	if table == "clients" {
		// A retired limit column survives upgrades. Only an unused limit can be omitted.
		var legacy bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS("+source+" WHERE name='limit_hwid' EXCEPT "+target+")").Scan(&legacy); err != nil {
			return err
		}
		if legacy {
			if err := rejectRows(tx, "SELECT 1 FROM main.clients WHERE coalesce(limit_hwid,0)<>0", "nonzero legacy hardware limit"); err != nil {
				return err
			}
			source += " WHERE name<>'limit_hwid'"
		}
	}
	if err := rejectRows(tx, source+" EXCEPT "+target, "missing seed columns in "+table); err != nil {
		return err
	}
	var cols string
	if err := tx.QueryRowContext(context.Background(), `SELECT group_concat('"' || replace(name,'"','""') || '"',',') FROM pragma_table_info(?, 'edge')`, table).Scan(&cols); err != nil {
		return err
	}
	_, err := tx.ExecContext(context.Background(), "INSERT INTO edge."+table+" ("+cols+") SELECT "+cols+" FROM main."+table+" WHERE "+filter)
	return err
}

const forwardingKeys = "'xrayTemplateConfig','timeLocation','accessAuditConfig','accessAuditCursor','xrayInboundNamesSince','ipLimitAllowlist','restartXrayOnClientDisable'"

func transfer(tx *sql.Tx, src, dst *nodetoken.Codec, r *Report) error {
	for _, t := range []struct{ table, filter string }{
		{"inbounds", "node_id IS NULL"},
		// Remote imports replace audit windows and recompute each landing share over the whole hour.
		{"traffic_hourlies", "node_id=0"},
		{"access_audit_dailies", "node_id=0"},
		{"access_audit_client_ips", "node_id=0"},
		{"client_inbounds", "inbound_id IN (SELECT id FROM edge.inbounds)"},
		{"clients", "id IN (SELECT client_id FROM edge.client_inbounds)"},
		{"client_accounts", "id IN (SELECT account_id FROM edge.clients)"},
		{"client_traffics", "email IN (SELECT email FROM edge.clients)"},
		{"inbound_reach_grants", "inbound_id IN (SELECT id FROM edge.inbounds)"},
	} {
		if err := copyRows(tx, t.table, t.filter); err != nil {
			return fmt.Errorf("copy %s: %w", t.table, err)
		}
	}
	if err := rekey(tx, src, dst, r); err != nil {
		return err
	}
	if err := tx.QueryRowContext(context.Background(), "SELECT count(*) FROM edge.clients").Scan(&r.Clients); err != nil {
		return err
	}
	// Both daemons run account maintenance. A second reset can erase new-period traffic.
	if err := rejectRows(tx, `SELECT 1 FROM edge.client_accounts
 WHERE reset>0 OR reset_day>0 OR reset_weekday>0 OR coalesce(traffic_reset,'never') NOT IN ('','never')`,
		"scheduled account cannot be split safely: automatic renewal or periodic reset"); err != nil {
		return err
	}
	for _, q := range []string{
		"UPDATE edge.inbounds SET user_id=(SELECT id FROM edge.users),origin_node_guid=''",
		// Missing source settings must resolve to factory defaults, never to seed overrides.
		"DELETE FROM edge.settings WHERE key IN (" + forwardingKeys + ",'subEnable','apiToken')",
		"INSERT INTO edge.settings(key,value) VALUES('subEnable','false')",
		"INSERT INTO edge.settings(key,value) SELECT key,value FROM main.settings WHERE key IN (" + forwardingKeys + ")",
		"DELETE FROM main.settings WHERE key IN ('xrayTemplateConfig','accessAuditCursor')",
		"DELETE FROM main.inbound_reach_grants WHERE inbound_id IN (SELECT id FROM edge.inbounds)",
		`UPDATE edge.client_traffics AS t SET inbound_id=(SELECT min(b.inbound_id) FROM edge.client_inbounds b JOIN edge.clients c ON c.id=b.client_id WHERE c.email=t.email)
   WHERE inbound_id NOT IN (SELECT id FROM edge.inbounds)`,
	} {
		if _, err := tx.ExecContext(context.Background(), q); err != nil {
			return err
		}
	}
	if err := transferCoreNames(tx); err != nil {
		return err
	}
	if err := baseline(tx, r.NodeID); err != nil {
		return err
	}
	_, err := tx.ExecContext(context.Background(), `UPDATE main.inbounds SET node_id=?,origin_node_guid=(SELECT value FROM edge.settings WHERE key='panelGuid') WHERE node_id IS NULL`, r.NodeID)
	return err
}

// transferCoreNames accepts a source from before the table existed, but never drops names.
func transferCoreNames(tx *sql.Tx) error {
	ctx := context.Background()
	// An upgraded seed ran the backfill while empty; run it again over the migrated clients.
	if _, err := tx.ExecContext(ctx, "DELETE FROM edge.history_of_seeders WHERE seeder_name='CoreClientNamesBackfill'"); err != nil {
		return err
	}
	var source, seed bool
	const table = ".sqlite_master WHERE type='table' AND name='core_client_names')"
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM main"+table+", EXISTS(SELECT 1 FROM edge"+table).Scan(&source, &seed); err != nil {
		return err
	}
	if !source {
		return nil
	}
	if !seed {
		return errors.New("missing seed table core_client_names: initialize the seed with the source's version")
	}
	_, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO edge.core_client_names(email,inbound_tag) SELECT email,inbound_tag FROM main.core_client_names")
	return err
}

func baseline(tx *sql.Tx, id int) error {
	// Keep the global quota on the controller. Only the former local share belongs to the new node.
	if _, err := tx.ExecContext(context.Background(), `INSERT INTO edge.client_global_traffics(master_guid,email,up,down,updated_at)
 SELECT (SELECT value FROM main.settings WHERE key='panelGuid'), email,up,down,? FROM edge.client_traffics`, time.Now().UnixMilli()); err != nil {
		return err
	}
	if _, err := tx.ExecContext(context.Background(), `UPDATE edge.client_traffics AS t SET
 up=max(0,up-coalesce((SELECT sum(acc_up) FROM main.node_client_traffics n WHERE n.email=t.email),0)),
 down=max(0,down-coalesce((SELECT sum(acc_down) FROM main.node_client_traffics n WHERE n.email=t.email),0))`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(context.Background(), `INSERT INTO main.node_client_traffics(node_id,email,up,down,acc_up,acc_down)
 SELECT ?,email,up,down,up,down FROM edge.client_traffics`, id); err != nil {
		return err
	}
	for _, table := range []string{"traffic_hourlies", "traffic_dailies", "access_audit_dailies", "access_audit_client_ips"} {
		if _, err := tx.ExecContext(context.Background(), "UPDATE main."+table+" SET node_id=? WHERE node_id=0", id); err != nil {
			return err
		}
	}
	return nil
}

func rekey(tx *sql.Tx, src, dst *nodetoken.Codec, r *Report) error {
	rows, err := tx.QueryContext(context.Background(), "SELECT id,tag,settings,coalesce(stream_settings,''),node_id IS NULL FROM main.inbounds")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int
		var tag, settings, stream string
		var local bool
		if err = rows.Scan(&id, &tag, &settings, &stream, &local); err != nil {
			return err
		}
		if local && strings.HasPrefix(tag, fmt.Sprintf("n%d-", r.NodeID)) {
			return fmt.Errorf("ambiguous node prefix on inbound %d", id)
		}
		for _, field := range []struct {
			raw *string
			aad string
		}{{&settings, "inbounds/settings"}, {&stream, "inbounds/stream_settings"}} {
			if *field.raw == "" && field.raw == &stream {
				continue
			}
			aad := []byte(field.aad)
			value, e := src.DecryptBound(aad, *field.raw)
			if e != nil || (!json.Valid([]byte(value)) && local) {
				return fmt.Errorf("cannot decode inbound %d", id)
			}
			if !local {
				continue
			}
			*field.raw, e = dst.EncryptBound(aad, value)
			if e != nil {
				return e
			}
		}
		if !local {
			continue
		}
		if _, err = tx.ExecContext(context.Background(), "UPDATE edge.inbounds SET settings=?,stream_settings=? WHERE id=?", settings, stream, id); err != nil {
			return err
		}
		r.Inbounds++
	}
	return rows.Err()
}

// A second panel on the controller host may already own both default listeners.
func configureController(tx *sql.Tx, o Options) error {
	if o.APIPort == 0 && o.MetricsPort == 0 {
		return nil
	}
	if o.APIPort < 1 || o.APIPort > 65535 || o.MetricsPort < 1 || o.MetricsPort > 65535 || o.APIPort == o.MetricsPort {
		return errors.New("provide two distinct controller ports in 1..65535")
	}
	ctx := context.Background()
	template, err := (&service.SettingService{}).GetDefaultXrayConfig()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(template)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO main.settings(key,value)
 SELECT 'xrayTemplateConfig',json_set(?1,'$.inbounds[0].port',?2,'$.metrics.listen',?3)
 WHERE json_extract(?1,'$.inbounds[0].tag')='api' AND json_extract(?1,'$.inbounds[0].listen')='127.0.0.1'
 AND json_type(?1,'$.metrics')='object'`, string(raw), o.APIPort, fmt.Sprintf("127.0.0.1:%d", o.MetricsPort))
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return errors.New("unexpected default Xray template")
	}
	return nil
}
