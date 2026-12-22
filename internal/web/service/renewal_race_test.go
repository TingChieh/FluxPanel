package service

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
)

// afterGuards runs fn once, on the first inbound read that follows the given number of
// lifecycle guards: the writer has passed them all and has not opened its transaction.
func afterGuards(t *testing.T, guards int, fn func()) {
	t.Helper()
	callbacks := database.GetDB().Callback()
	fired := false
	if err := callbacks.Row().After("gorm:row").Register("test:count_guards", func(tx *gorm.DB) {
		if !fired && strings.Contains(tx.Statement.SQL.String(), "FROM replica_inbound") {
			guards--
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := callbacks.Query().Before("gorm:query").Register("test:after_guards", func(tx *gorm.DB) {
		if fired || guards > 0 || tx.Statement.Table != "inbounds" {
			return
		}
		fired = true
		fn()
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !fired {
			t.Error("the writer never reached the read behind its guards")
		}
	})
}

func inboundRow(t *testing.T, id int) string {
	t.Helper()
	var ib model.Inbound
	if err := database.GetDB().First(&ib, id).Error; err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(ib)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

var legacyWriters = []struct {
	name   string
	guards int
	write  func(ib model.Inbound) error
}{
	{"create client", 2, func(ib model.Inbound) error {
		_, err := (&ClientService{}).CreateOne(&InboundService{}, ib.Id, model.Client{Email: "late", Enable: true, ID: "44444444-4444-4444-8444-444444444444"})
		return err
	}},
	{"update client", 2, func(ib model.Inbound) error {
		_, err := (&ClientService{}).UpdateByEmail(&InboundService{}, "local", model.Client{Email: "local", SubID: "sub-local", Enable: true, ID: "44444444-4444-4444-8444-444444444444"})
		return err
	}},
	{"bulk disable", 1, func(ib model.Inbound) error {
		_, _, err := (&ClientService{}).BulkSetEnable(&InboundService{}, []string{"local"}, false)
		return err
	}},
	{"save inbound", 1, func(ib model.Inbound) error {
		ib.Port = 9443
		_, _, err := (&InboundService{}).UpdateInbound(&ib)
		return err
	}},
	{"master push", 1, func(ib model.Inbound) error {
		ib.Settings = strings.ReplaceAll(ib.Settings, localUUID, "44444444-4444-4444-8444-444444444444")
		_, _, err := (&InboundService{FromNodeSync: true}).UpdateInbound(&ib)
		return err
	}},
	{"disable inbound", 1, func(ib model.Inbound) error {
		_, err := (&InboundService{}).SetInboundEnable(ib.Id, false)
		return err
	}},
	{"delete inbound", 1, func(ib model.Inbound) error {
		_, err := (&InboundService{}).DelInbound(ib.Id)
		return err
	}},
}

// fencedPanel serves the member and one local client on the inbound a fenced peer still binds.
func fencedPanel(t *testing.T) (*adoptedPanel, model.Inbound) {
	t.Helper()
	p := newAdoptedPanel(t, true)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{cycleMember("1")}})
	p.enforce(coreNow)
	p.fence()
	p.migratedRows("t")
	if _, err := (&ClientService{}).CreateOne(&InboundService{}, p.row("t").Id, model.Client{Email: "local", SubID: "sub-local", Enable: true, ID: localUUID}); err != nil {
		t.Fatal(err)
	}
	return p, p.row("t")
}

func TestLegacyWriterLosesTheRaceAgainstEnrollment(t *testing.T) {
	for _, tc := range legacyWriters {
		t.Run(tc.name, func(t *testing.T) {
			p, ib := fencedPanel(t)
			before, rows := inboundRow(t, ib.Id), localRows(t)
			afterGuards(t, tc.guards, p.repair)
			if err := tc.write(ib); tc.name != "bulk disable" && !errors.Is(err, ErrManagedByLifecycle) {
				t.Errorf("the late write returned %v", err)
			}
			if got := inboundRow(t, ib.Id); got != before {
				t.Errorf("a late write reached the adopted inbound:\n%s\nwas\n%s", got, before)
			}
			if got := localRows(t); !slices.Equal(got, rows) {
				t.Errorf("a refused write changed local rows: %v, had %v", got, rows)
			}
		})
	}
}

type lockProbe struct {
	*accountCore
	probe func()
}

func (c lockProbe) AddInbound(ctx context.Context, ib *model.Inbound) error {
	c.probe()
	return c.accountCore.AddInbound(ctx, ib)
}

func (c lockProbe) RemoveUser(ctx context.Context, ib *model.Inbound, email string) error {
	c.probe()
	return c.accountCore.RemoveUser(ctx, ib, email)
}

// A legacy write reaches the core after its commit. Enforcement running in that gap would
// verify the core first and let the late AddUser serve an ungranted credential.
func TestEnforcementNeverOverlapsALegacyCoreChange(t *testing.T) {
	probed := func(t *testing.T, id int, seen *int) func() {
		return func() {
			*seen++
			inboundMutationLocksMu.Lock()
			m := inboundMutationLocks[id]
			inboundMutationLocksMu.Unlock()
			if m == nil || m.TryLock() {
				t.Error("the core changes while the other side may change the same inbound")
				if m != nil {
					m.Unlock()
				}
			}
		}
	}
	t.Run("enforcement", func(t *testing.T) {
		p, ib := fencedPanel(t)
		p.restartCore()
		p.repair()
		seen := 0
		p.enforcer.rt = lockProbe{p.core, probed(t, ib.Id, &seen)}
		p.enforce(coreNow + 100)
		if seen == 0 || len(p.core.users["t"]) != 0 {
			t.Fatalf("enforcement made %d core changes and left %v", seen, p.core.users["t"])
		}
	})
	for _, tc := range legacyWriters {
		if slices.Contains([]string{"bulk disable", "delete inbound"}, tc.name) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			_, ib := fencedPanel(t)
			seen := 0
			probe := probed(t, ib.Id, &seen)
			previous := runtime.GetManager()
			runtime.SetManager(runtime.NewManager(runtime.LocalDeps{APIPort: func() int { probe(); return 0 }, SetNeedRestart: func() {}}))
			t.Cleanup(func() { runtime.SetManager(previous) })
			if err := tc.write(ib); err != nil {
				t.Fatal(err)
			}
			if seen == 0 {
				t.Fatal("the write never reached the core")
			}
		})
	}
}
