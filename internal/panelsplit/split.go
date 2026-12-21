// Package panelsplit stages an offline controller and a new forwarding node.
package panelsplit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"

	"github.com/TingChieh/FluxPanel/internal/crypto/nodetoken"
	"github.com/TingChieh/FluxPanel/internal/util/netsafe"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"

	_ "github.com/mattn/go-sqlite3"
)

type Options struct {
	Source, Seed, Out      string
	ControllerKey, NodeKey string
	Name, Address, Pin     string
	APIPort, MetricsPort   int
}

type Report struct {
	NodeID, Inbounds, Clients int
}

func Run(o Options) (Report, error) {
	var report Report
	host, err := netsafe.NormalizeHost(o.Address)
	if err != nil || o.Name == "" {
		return report, errors.New("provide the new node name and a valid host")
	}
	o.Address = host
	if _, err := runtime.DecodeCertPin(o.Pin); err != nil {
		return report, errors.New("invalid node TLS certificate pin")
	}
	controller, err := (nodetoken.FileKeySource{Path: o.ControllerKey}).Load()
	if err != nil {
		return report, fmt.Errorf("controller key: %w", err)
	}
	node, err := (nodetoken.FileKeySource{Path: o.NodeKey}).Load()
	if err != nil {
		return report, fmt.Errorf("node key: %w", err)
	}
	for _, a := range controller.Keys {
		for _, b := range node.Keys {
			if a == b {
				return report, errors.New("controller and node keyrings must be independent")
			}
		}
	}
	src, err := nodetoken.NewCodec(nodetoken.ModeRequired, controller)
	if err != nil {
		return report, err
	}
	dst, err := nodetoken.NewCodec(nodetoken.ModeRequired, node)
	if err != nil {
		return report, err
	}

	dir := o.Out
	if dir == "" {
		dir, err = os.MkdirTemp("", "panel-split-*")
	} else {
		err = os.Mkdir(dir, 0o700)
	}
	if err != nil {
		return report, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(dir)
		}
	}()
	masterPath := filepath.Join(dir, "controller.db")
	nodePath := filepath.Join(dir, "node.db")
	if err = copyOffline(o.Source, masterPath); err != nil {
		return report, fmt.Errorf("source: %w", err)
	}
	if err = copyOffline(o.Seed, nodePath); err != nil {
		return report, fmt.Errorf("seed: %w", err)
	}
	report, err = convert(masterPath, nodePath, o, src, dst)
	if err != nil {
		return Report{}, err
	}
	if o.Out != "" {
		if err = os.WriteFile(filepath.Join(dir, "READY"), []byte("offline pair verified; node disabled\n"), 0o600); err != nil {
			return Report{}, err
		}
		keep = true
	}
	return report, nil
}

func checkSidecars(path string) error {
	for _, ext := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + ext); !errors.Is(err, os.ErrNotExist) {
			return errors.New("SQLite sidecar present or inaccessible; supply a clean, closed backup")
		}
	}
	return nil
}

func copyOffline(path, dest string) error {
	before, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() || before.Size() == 0 {
		return errors.New("expected a non-empty regular file")
	}
	if err = checkSidecars(path); err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	n, err := io.Copy(out, f)
	if err = errors.Join(err, out.Close()); err != nil {
		return err
	}
	after, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(before, after) || n != before.Size() || n != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return errors.New("input changed during copy")
	}
	return checkSidecars(path)
}

func sqlitePath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(abs), RawQuery: "mode=rw"}
	return u.String(), nil
}

func convert(masterPath, nodePath string, o Options, src, dst *nodetoken.Codec) (Report, error) {
	var r Report
	masterURI, err := sqlitePath(masterPath)
	if err != nil {
		return r, err
	}
	seedURI, err := sqlitePath(nodePath)
	if err != nil {
		return r, err
	}
	db, err := sql.Open("sqlite3", masterURI)
	if err != nil {
		return r, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err = db.ExecContext(context.Background(), "ATTACH DATABASE ? AS edge", seedURI); err != nil {
		return r, err
	}
	for _, schema := range []string{"main", "edge"} {
		var mode string
		if err = db.QueryRowContext(context.Background(), "PRAGMA "+schema+".journal_mode=DELETE").Scan(&mode); err != nil || mode != "delete" {
			return r, errors.New("cannot stage closed SQLite files")
		}
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		return r, err
	}
	defer func() { _ = tx.Rollback() }()
	if err = validate(tx); err != nil {
		return r, err
	}
	if err = register(tx, o, src, &r); err != nil {
		return r, err
	}
	if err = transfer(tx, src, dst, &r); err != nil {
		return r, err
	}
	if err = configureController(tx, o); err != nil {
		return r, err
	}
	if err = checkOutputs(tx, dst); err != nil {
		return r, err
	}
	for _, schema := range []string{"main", "edge"} {
		var result string
		if err = tx.QueryRowContext(context.Background(), "PRAGMA "+schema+".integrity_check").Scan(&result); err != nil || result != "ok" {
			return r, errors.New("SQLite integrity check failed")
		}
		if err = tx.QueryRowContext(context.Background(), "PRAGMA "+schema+".foreign_key_check").Scan(); !errors.Is(err, sql.ErrNoRows) {
			return r, errors.New("SQLite foreign key check failed")
		}
	}
	if err = tx.Commit(); err != nil {
		return r, err
	}
	if err = db.Close(); err != nil {
		return r, err
	}
	return r, errors.Join(checkSidecars(masterPath), checkSidecars(nodePath))
}
