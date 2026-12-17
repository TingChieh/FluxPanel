package service

import (
	"os"
	goruntime "runtime"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// The manual switch applies through the runtime, and the core's API removal
// drops the credential only: whether the live session ends is what the setting
// asks for, exactly as on the auto-disable path #6533 reports from.
func TestManualClientDisableHonoursRestartSetting(t *testing.T) {
	const email = "manual-disable@example.com"

	for _, tc := range []struct {
		name    string
		setting bool
		want    bool
	}{
		{"setting on", true, true},
		{"setting off", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupConflictDB(t)
			setRestartOnClientDisable(t, tc.setting)

			mgr := runtime.NewManager(runtime.LocalDeps{APIPort: func() int { return 0 }})
			mgr.SetLocalRuntimeOverride(&fakeNodeRuntime{})
			runtime.SetManager(mgr)
			t.Cleanup(func() { runtime.SetManager(nil) })

			seedInboundConflict(t, "manual-disable", "0.0.0.0", 50055, model.VLESS, `{"network":"tcp"}`,
				`{"clients":[{"email":"`+email+`","id":"5f2eb9d6-3a2f-4a55-9812-6ea1e2f7a333","enable":true}]}`)
			inbound := loadInboundByTag(t, "manual-disable")

			inboundSvc := InboundService{}
			clientSvc := ClientService{}
			clients, err := inboundSvc.GetClients(inbound)
			if err != nil {
				t.Fatalf("GetClients: %v", err)
			}
			if err := clientSvc.SyncInbound(nil, inbound.Id, clients); err != nil {
				t.Fatalf("SyncInbound: %v", err)
			}
			if err := database.GetDB().Create(&xray.ClientTraffic{InboundId: inbound.Id, Email: email, Enable: true}).Error; err != nil {
				t.Fatalf("seed traffic: %v", err)
			}

			changed, needRestart, err := clientSvc.SetClientEnableByEmail(&inboundSvc, email, false)
			if err != nil {
				t.Fatalf("SetClientEnableByEmail: %v", err)
			}
			if !changed {
				t.Fatal("the disable must be recorded")
			}
			if needRestart != tc.want {
				t.Fatalf("needRestart = %v, want %v", needRestart, tc.want)
			}
		})
	}
}

func useFakeCore(t *testing.T) {
	t.Helper()
	if goruntime.GOOS == "windows" {
		t.Skip("the fake core is a shell script")
	}
	stopped, restart, reconcile := isManuallyStopped.Swap(false), isNeedXrayRestart.Swap(false), isNeedXrayReconcile.Swap(false)
	dropping := isXraySessionDropPending.Swap(false)
	t.Cleanup(func() {
		isManuallyStopped.Store(stopped)
		isNeedXrayRestart.Store(restart)
		isNeedXrayReconcile.Store(reconcile)
		isXraySessionDropPending.Store(dropping)
	})
	t.Setenv("XUI_BIN_FOLDER", t.TempDir())
	t.Setenv("XUI_LOG_FOLDER", t.TempDir())
	if err := os.WriteFile(xray.GetBinaryPath(), []byte(fakeXrayCore("26.10.21", true)), 0o755); err != nil {
		t.Fatal(err)
	}
	mgr := runtime.NewManager(runtime.LocalDeps{APIPort: func() int { return 0 }})
	mgr.SetLocalRuntimeOverride(&fakeNodeRuntime{})
	runtime.SetManager(mgr)
	t.Cleanup(func() { runtime.SetManager(nil) })
}

// A client the core learned over the API is not in the config snapshot a reconcile diffs
// against, so losing it must reach the restart without that diff.
func TestDroppedClientRestartsACoreThatLearnedItOverTheAPI(t *testing.T) {
	const email = "added-live@example.com"
	for _, tc := range []struct {
		name string
		drop func(*testing.T, *InboundService, *ClientService, *XrayService)
	}{
		{"disabled by hand", func(t *testing.T, inboundSvc *InboundService, clientSvc *ClientService, xraySvc *XrayService) {
			_, needRestart, err := clientSvc.SetClientEnableByEmail(inboundSvc, email, false)
			if err != nil {
				t.Fatalf("SetClientEnableByEmail: %v", err)
			}
			// What the controller does with the flag, then the 30s tick.
			if needRestart {
				xraySvc.SetToNeedRestart()
			}
			xraySvc.ApplyPendingRestart()
		}},
		{"out of quota", func(t *testing.T, inboundSvc *InboundService, _ *ClientService, xraySvc *XrayService) {
			if err := database.GetDB().Model(&xray.ClientTraffic{}).Where("email = ?", email).Update("down", 2048).Error; err != nil {
				t.Fatal(err)
			}
			_, disabled, err := inboundSvc.AddTraffic(nil, nil, nil)
			if err != nil || !disabled {
				t.Fatalf("AddTraffic: clientsDisabled = %v, err = %v", disabled, err)
			}
			// What the traffic job does after a tick that disabled clients.
			if err := xraySvc.RestartXray(false); err != nil {
				t.Fatalf("RestartXray: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupConflictDB(t)
			setRestartOnClientDisable(t, true)
			useFakeCore(t)
			seedInboundConflict(t, "added-live", "127.0.0.1", freeLoopbackPort(t), model.VLESS, `{"network":"tcp"}`, `{"clients":[]}`)
			inbound := loadInboundByTag(t, "added-live")
			before := startFakeCore(t)

			inboundSvc, clientSvc, xraySvc := InboundService{}, ClientService{}, XrayService{}
			created := model.Client{Email: email, ID: "5f2eb9d6-3a2f-4a55-9812-6ea1e2f7a444", Enable: true, TotalGB: 1024}
			if _, err := clientSvc.Create(&inboundSvc, &ClientCreatePayload{Client: created, InboundIds: []int{inbound.Id}}); err != nil {
				t.Fatalf("Create: %v", err)
			}
			tc.drop(t, &inboundSvc, &clientSvc, &xraySvc)

			after := XrayProcess()
			if after == before || after == nil || !after.IsRunning() || before.IsRunning() {
				t.Fatal("the core that served the dropped client was not replaced: its live session keeps running")
			}
			xraySvc.ApplyPendingRestart()
			if XrayProcess() != after {
				t.Fatal("the next tick restarted the core again: every client was cut twice")
			}
		})
	}
}

// A refused config keeps the old core and its sessions, so the drop must stay queued.
func TestRefusedRestartKeepsTheSessionDropQueued(t *testing.T) {
	setupConflictDB(t)
	setRestartOnClientDisable(t, true)
	useFakeCore(t)
	port := freeLoopbackPort(t)
	seedInboundConflict(t, "serving", "127.0.0.1", port, model.VLESS, `{"network":"tcp"}`, `{"clients":[]}`)
	before := startFakeCore(t)
	seedInboundConflict(t, "clashing", "127.0.0.1", port, model.VLESS, `{"network":"tcp"}`, `{"clients":[]}`)

	isXraySessionDropPending.Store(true)
	xraySvc := XrayService{}
	xraySvc.ApplyPendingRestart()
	if XrayProcess() != before || !before.IsRunning() {
		t.Fatal("a config with a bind conflict replaced the running core")
	}

	if err := database.GetDB().Where("tag = ?", "clashing").Delete(&model.Inbound{}).Error; err != nil {
		t.Fatal(err)
	}
	xraySvc.ApplyPendingRestart()
	if after := XrayProcess(); after == before || before.IsRunning() {
		t.Fatal("the session drop was lost with the refused restart")
	}
}

// Every way a client leaves a running local inbound asks for the same restart: the tick
// honours the request itself, so no path may rely on a later config diff to notice.
func TestClientLeavingARunningInboundQueuesTheSessionDrop(t *testing.T) {
	const email = "leaving@example.com"
	const vlessClient = `{"email":"` + email + `","id":"5f2eb9d6-3a2f-4a55-9812-6ea1e2f7a555","enable":true}`
	const wireguardClient = `{"email":"` + email + `","publicKey":"cHVibGljLWtleS1mb3ItdGhlLXRlc3QtcGVlci0wMDAwMDA=","allowedIPs":["10.9.0.2/32"],"enable":true}`

	for _, tc := range []struct {
		name     string
		protocol model.Protocol
		settings string
		setting  bool
		leave    func(*testing.T, *InboundService, *ClientService, *model.Inbound) error
		want     bool
	}{
		{
			"delete", model.VLESS, `{"clients":[` + vlessClient + `]}`, true,
			func(_ *testing.T, inboundSvc *InboundService, clientSvc *ClientService, ib *model.Inbound) error {
				_, err := clientSvc.DelInboundClientByEmail(inboundSvc, ib.Id, email, false, true)
				return err
			}, true,
		},
		{
			"bulk disable", model.VLESS, `{"clients":[` + vlessClient + `]}`, true,
			func(_ *testing.T, inboundSvc *InboundService, clientSvc *ClientService, _ *model.Inbound) error {
				_, _, err := clientSvc.BulkSetEnable(inboundSvc, []string{email}, false)
				return err
			}, true,
		},
		{
			"detach", model.VLESS, `{"clients":[` + vlessClient + `]}`, true,
			func(_ *testing.T, inboundSvc *InboundService, clientSvc *ClientService, ib *model.Inbound) error {
				_, err := clientSvc.DetachByEmailMany(inboundSvc, email, []int{ib.Id})
				return err
			}, true,
		},
		{
			"bulk detach", model.VLESS, `{"clients":[` + vlessClient + `]}`, true,
			func(_ *testing.T, inboundSvc *InboundService, clientSvc *ClientService, ib *model.Inbound) error {
				_, _, err := clientSvc.BulkDetach(inboundSvc, []string{email}, []int{ib.Id})
				return err
			}, true,
		},
		{
			"bulk delete", model.VLESS, `{"clients":[` + vlessClient + `]}`, true,
			func(_ *testing.T, inboundSvc *InboundService, clientSvc *ClientService, _ *model.Inbound) error {
				_, _, err := clientSvc.BulkDelete(inboundSvc, []string{email}, false)
				return err
			}, true,
		},
		{
			"setting off", model.VLESS, `{"clients":[` + vlessClient + `]}`, false,
			func(_ *testing.T, inboundSvc *InboundService, clientSvc *ClientService, _ *model.Inbound) error {
				_, _, err := clientSvc.SetClientEnableByEmail(inboundSvc, email, false)
				return err
			}, false,
		},
		// A WireGuard session ends with its peer: there is nothing left to restart for.
		{
			"wireguard peer", model.WireGuard, `{"secretKey":"server","clients":[` + wireguardClient + `]}`, true,
			func(_ *testing.T, inboundSvc *InboundService, clientSvc *ClientService, _ *model.Inbound) error {
				_, _, err := clientSvc.SetClientEnableByEmail(inboundSvc, email, false)
				return err
			}, false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupConflictDB(t)
			setRestartOnClientDisable(t, tc.setting)
			wasQueued := isXraySessionDropPending.Swap(false)
			t.Cleanup(func() { isXraySessionDropPending.Store(wasQueued) })
			mgr := runtime.NewManager(runtime.LocalDeps{APIPort: func() int { return 0 }})
			mgr.SetLocalRuntimeOverride(&fakeNodeRuntime{})
			runtime.SetManager(mgr)
			t.Cleanup(func() { runtime.SetManager(nil) })

			seedInboundConflict(t, "leaving", "127.0.0.1", 50056, tc.protocol, `{"network":"tcp"}`, tc.settings)
			inbound := loadInboundByTag(t, "leaving")
			inboundSvc, clientSvc := InboundService{}, ClientService{}
			clients, err := inboundSvc.GetClients(inbound)
			if err != nil {
				t.Fatalf("GetClients: %v", err)
			}
			if err := clientSvc.SyncInbound(nil, inbound.Id, clients); err != nil {
				t.Fatalf("SyncInbound: %v", err)
			}
			if err := database.GetDB().Create(&xray.ClientTraffic{InboundId: inbound.Id, Email: email, Enable: true}).Error; err != nil {
				t.Fatalf("seed traffic: %v", err)
			}

			if err := tc.leave(t, &inboundSvc, &clientSvc, inbound); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if got := isXraySessionDropPending.Load(); got != tc.want {
				t.Fatalf("session drop queued = %v, want %v", got, tc.want)
			}
		})
	}
}
