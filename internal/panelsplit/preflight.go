package panelsplit

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/TingChieh/FluxPanel/internal/crypto/nodetoken"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

// Check only the final staged configuration, without opening either database as the running panel.
func checkOutputs(tx *sql.Tx, dst *nodetoken.Codec) error {
	master, err := readSettings(tx, "main")
	if err != nil {
		return err
	}
	if err = service.ValidateOfflinePanel(master, nil); err != nil {
		return fmt.Errorf("controller: %w", err)
	}
	edge, err := readSettings(tx, "edge")
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(context.Background(), `SELECT port,protocol,coalesce(listen,''),settings,stream_settings
 FROM edge.inbounds WHERE enable=1`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var local []model.Inbound
	for rows.Next() {
		var ib model.Inbound
		if err = rows.Scan(&ib.Port, &ib.Protocol, &ib.Listen, &ib.Settings, &ib.StreamSettings); err != nil {
			return err
		}
		ib.Settings, err = dst.DecryptBound([]byte("inbounds/settings"), ib.Settings)
		if err != nil {
			return err
		}
		ib.StreamSettings, err = dst.DecryptBound([]byte("inbounds/stream_settings"), ib.StreamSettings)
		if err != nil {
			return err
		}
		local = append(local, ib)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if err = service.ValidateOfflinePanel(edge, local); err != nil {
		return fmt.Errorf("node: %w", err)
	}
	return nil
}

func readSettings(tx *sql.Tx, schema string) (map[string]string, error) {
	rows, err := tx.QueryContext(context.Background(), "SELECT key,value FROM "+schema+".settings WHERE key IN ("+forwardingKeys+",'webPort','webListen','subEnable','subPort','subListen')")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	settings := make(map[string]string)
	for rows.Next() {
		var key, value string
		if err = rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		settings[key] = value
	}
	return settings, rows.Err()
}
