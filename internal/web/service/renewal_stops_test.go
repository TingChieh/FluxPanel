package service

import (
	"net/url"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/config"
	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

func disableRenewalAccount(t *testing.T, c model.Client) {
	t.Helper()
	accSvc := &AccountService{}
	acc, err := accSvc.Create(ClientAccountMutation{Name: "acct-manual-stop", Enable: new(true)})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := accSvc.BindClients(&InboundService{}, &ClientService{}, acc.Id, ClientAccountBindRequest{Emails: []string{c.Email}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := accSvc.Update(&InboundService{}, &ClientService{}, acc.Id, ClientAccountMutation{Name: acc.Name, Enable: new(false)}); err != nil {
		t.Fatal(err)
	}
}

func nodeStopPush(form url.Values) *InboundService {
	return &InboundService{
		FromNodeSync:        true,
		MasterRenewalHolds:  ParseRenewalHolds(form.Get("renewalHeld")),
		MasterAutoStops:     ParseRenewalHolds(form.Get("renewalAutoStopped")),
		MasterRenewalBlocks: ParseRenewalHolds(form.Get("renewalBlocked")),
	}
}

func TestRenewalAccountingStoppedNodePeriods(t *testing.T) {
	for _, tc := range []struct {
		name               string
		age                time.Duration
		cap, used          int
		account, add, lift bool
	}{
		{"disabled account child", -time.Hour, 2, 0, true, false, false},
		{"exhausted lagging update", time.Minute, 1, 1, false, false, false},
		{"exhausted new node", time.Minute, 1, 1, false, true, false},
		{"truncated catch-up", 31 * 24 * time.Hour, 2, 1, false, true, false},
		{"quota in this period", -time.Hour, 2, 0, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := initTrafficTestDB(t)
			masterPath := config.GetDBPath()
			useTestRuntimeManager(t).SetLocalRuntimeOverride(&fakeNodeRuntime{})
			n := newRenewalNode(t, "stops")
			c, stats := renewalFixture(t, tc.cap, tc.age, n.node.Id)
			deployed := c
			if tc.used > 0 {
				deployed.ExpiryTime -= renewalMonth
				stats.ExpiryTime = deployed.ExpiryTime
			}
			if !tc.add {
				n.deployed = model.Inbound{Id: 8, Tag: "cycle-0", Settings: clientsSettings(t, []model.Client{deployed}), ClientStats: []xray.ClientTraffic{stats}}
			}
			if tc.account {
				disableRenewalAccount(t, c)
				// BulkSetEnable can push before the account marks the stop automatic.
				for len(n.pushed) > 0 {
					<-n.pushed
				}
			} else {
				if err := db.Exec("UPDATE client_traffics SET reset_count = ?", tc.used).Error; err != nil {
					t.Fatal(err)
				}
				if tc.lift {
					if err := db.Exec("UPDATE client_traffics SET up = total").Error; err != nil {
						t.Fatal(err)
					}
				}
				renewalTick(t)
			}
			if rec := lookupClientRecord(t, c.Email); rec.Enable || !rec.AutoDisabled {
				t.Fatalf("master did not record the automatic stop: %+v", rec)
			}
			form := n.reconcile(t)
			if sent := pushedClient(t, form, c.Email); sent.Enable || sent.ExpiryTime != c.ExpiryTime {
				t.Fatalf("wrong stopped period pushed: %+v", sent)
			}
			wantAuto, wantBlocked := "[]", `["cycle"]`
			if tc.lift {
				wantAuto, wantBlocked = `["cycle"]`, "[]"
			}
			if held, auto := form.Get("renewalHeld"), form.Get("renewalAutoStopped"); held != "[]" || auto != wantAuto {
				t.Errorf("renewalHeld=%q renewalAutoStopped=%q, want [] and %s", held, auto, wantAuto)
			}
			if blocked := form.Get("renewalBlocked"); blocked != wantBlocked {
				t.Errorf("renewalBlocked=%q, want %s", blocked, wantBlocked)
			}

			nodeDB := initTrafficTestDB(t)
			rt := &recordingLocalRuntime{}
			installRecordingRuntime(t, rt)
			svc := nodeStopPush(form)
			ib := model.Inbound{Tag: "cycle-0", Enable: true, Port: 36001, Protocol: model.VLESS, Settings: form.Get("settings"), StreamSettings: form.Get("streamSettings")}
			if tc.add {
				if _, _, err := svc.AddInbound(&ib); err != nil {
					t.Fatal(err)
				}
			} else {
				_, local := renewalFixture(t, tc.cap, time.Since(time.UnixMilli(deployed.ExpiryTime)), 0)
				ib.Id = local.InboundId
				if _, _, err := svc.UpdateInbound(&ib); err != nil {
					t.Fatal(err)
				}
			}
			if tc.age < 0 {
				// The live period closes after the push.
				if err := nodeDB.Exec("UPDATE client_traffics SET expiry_time = ?", time.Now().Add(-time.Minute).UnixMilli()).Error; err != nil {
					t.Fatal(err)
				}
			}
			before := readClientTraffic(t, c.Email)
			renewalTick(t)
			got := readClientTraffic(t, c.Email)
			if got.Enable != tc.lift {
				t.Errorf("unexpected access after renewal: %+v", got)
			}
			var adds int
			for _, op := range rt.snapshotOps() {
				if op.op == "AddUser" && op.email == c.Email {
					adds++
				}
			}
			wantUsers := 0
			if tc.lift {
				wantUsers = 1
			}
			users, _ := emittedClients(t, ib.Tag)
			if list, ok := users.([]any); !ok || len(list) != wantUsers || adds != wantUsers {
				t.Errorf("Xray AddUser=%d, config clients=%v, want %d", adds, users, wantUsers)
			}
			if tc.lift {
				if got.ResetCount != 1 || got.ExpiryTime != before.ExpiryTime+renewalMonth || got.QuotaRevision != 1 {
					t.Fatalf("same-period stop did not renew exactly once: %+v", got)
				}
				return
			}
			if got.ExpiryTime != before.ExpiryTime || got.ResetCount != before.ResetCount || got.QuotaRevision != before.QuotaRevision || got.Up != before.Up || got.Down != before.Down {
				t.Errorf("node advanced a blocked period: before=%+v after=%+v", before, got)
			}
			if tc.account {
				return
			}
			if got.ExpiryTime != c.ExpiryTime || got.QuotaRevision != 0 {
				t.Errorf("node opened a period beyond the master's allowance: %+v", got)
			}
			var saved model.Inbound
			if err := nodeDB.First(&saved, ib.Id).Error; err != nil {
				t.Fatal(err)
			}

			// Reopen the master and pull the actual node snapshot twice after the push.
			if err := database.InitDB(masterPath); err != nil {
				t.Fatal(err)
			}
			db = database.GetDB()
			if err := db.Model(&model.Node{}).Where("id = ?", n.node.Id).Update("config_dirty", false).Error; err != nil {
				t.Fatal(err)
			}
			for range 2 {
				syncNodeWithSettings(t, &InboundService{}, n.node.Id, saved.Tag, saved.Settings, got)
				var after model.Node
				if err := db.First(&after, n.node.Id).Error; err != nil || after.ConfigDirty {
					t.Fatalf("pull re-dirtied node: dirty=%v err=%v", after.ConfigDirty, err)
				}
				if master := readClientTraffic(t, c.Email); master.Enable || master.ExpiryTime != got.ExpiryTime || master.QuotaRevision != 0 {
					t.Fatalf("master diverged from stopped node: %+v", master)
				}
			}
		})
	}
}

func TestRenewalAccountingCorrectsOverrunAndReleasesBlock(t *testing.T) {
	db := initTrafficTestDB(t)
	n := newRenewalNode(t, "overrun")
	c, stats := renewalFixture(t, 2, 31*24*time.Hour, n.node.Id)
	if err := db.Exec("UPDATE client_traffics SET reset_count = 1").Error; err != nil {
		t.Fatal(err)
	}
	renewalTick(t)
	// A node that started at zero used two periods when the master had only one left.
	ahead := c
	ahead.ExpiryTime += 2 * renewalMonth
	stats.ExpiryTime, stats.ResetCount = ahead.ExpiryTime, 2
	n.deployed = model.Inbound{Id: 8, Tag: "cycle-0", Settings: clientsSettings(t, []model.Client{ahead}), ClientStats: []xray.ClientTraffic{stats}}
	form := n.reconcile(t)
	if sent := pushedClient(t, form, c.Email); sent.Enable || sent.ExpiryTime != c.ExpiryTime {
		t.Fatalf("reconcile accepted the overrun: %+v", sent)
	}

	db = initTrafficTestDB(t)
	installRecordingRuntime(t, &recordingLocalRuntime{})
	_, local := renewalFixture(t, 2, time.Minute, 0)
	if err := db.Exec("UPDATE client_traffics SET expiry_time = ?, reset_count = 2", ahead.ExpiryTime).Error; err != nil {
		t.Fatal(err)
	}
	var ib model.Inbound
	if err := db.First(&ib, local.InboundId).Error; err != nil {
		t.Fatal(err)
	}
	ib.Settings = form.Get("settings")
	if _, _, err := nodeStopPush(form).UpdateInbound(&ib); err != nil {
		t.Fatal(err)
	}
	if got := readClientTraffic(t, c.Email); got.Enable || got.ExpiryTime != c.ExpiryTime || got.ResetCount != 2 {
		t.Fatalf("node retained the overrun on repush: %+v", got)
	}

	// A later top-up makes the same stopped period renewable.
	c.Enable, c.ResetMax = false, 4
	ib.Settings = clientsSettings(t, []model.Client{c})
	svc := &InboundService{FromNodeSync: true, MasterRenewalHolds: map[string]bool{}, MasterAutoStops: map[string]bool{c.Email: true}}
	if _, _, err := svc.UpdateInbound(&ib); err != nil {
		t.Fatal(err)
	}
	renewalTick(t)
	if got := readClientTraffic(t, c.Email); !got.Enable || got.ResetCount != 4 || got.ExpiryTime != ahead.ExpiryTime || got.QuotaRevision != 1 {
		t.Fatalf("new allowance did not release the block: %+v", got)
	}
}
