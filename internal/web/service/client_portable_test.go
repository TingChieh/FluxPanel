package service

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

// TestExportImportPreservesDisabledEnable covers #6478: ExportAll keeps the
// real enable flag; ImportClients must not force enable=true.
func TestExportImportPreservesDisabledEnable(t *testing.T) {
	setupBulkDB(t)
	svc := &ClientService{}
	inboundSvc := &InboundService{}

	ib := mkInbound(t, 26001, model.VLESS, `{"clients":[]}`)
	const email = "portable@disabled"
	const subID = "sub-portable-disabled"
	if _, err := svc.Create(inboundSvc, &ClientCreatePayload{
		Client: model.Client{
			Email: email, SubID: subID, Enable: true,
			ID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
		},
		InboundIds: []int{ib.Id},
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	rec := lookupClientRecord(t, email)
	updated := rec.ToClient()
	updated.Enable = false
	if _, err := svc.Update(inboundSvc, rec.Id, *updated); err != nil {
		t.Fatalf("Update disable: %v", err)
	}
	assertEnableEverywhere(t, svc, inboundSvc, ib.Id, email, false)

	exported, err := svc.ExportAll()
	if err != nil {
		t.Fatalf("ExportAll: %v", err)
	}
	if len(exported) != 1 {
		t.Fatalf("ExportAll len=%d, want 1", len(exported))
	}
	if exported[0].Client.Enable {
		t.Fatal("ExportAll should carry enable=false for a disabled client")
	}

	raw, err := json.Marshal(exported)
	if err != nil {
		t.Fatalf("marshal export: %v", err)
	}
	var roundTrip []ClientCreatePayload
	if err := json.Unmarshal(raw, &roundTrip); err != nil {
		t.Fatalf("unmarshal export: %v", err)
	}
	if roundTrip[0].Client.Enable {
		t.Fatal("JSON round-trip lost enable=false")
	}

	if _, err := svc.Delete(inboundSvc, rec.Id, false); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	res, _, err := svc.ImportClients(inboundSvc, roundTrip)
	if err != nil {
		t.Fatalf("ImportClients: %v", err)
	}
	if res.Created != 1 || len(res.Skipped) != 0 {
		t.Fatalf("ImportClients result=%+v", res)
	}
	assertEnableEverywhere(t, svc, inboundSvc, ib.Id, email, false)
}

func TestImportClientsPreservesOrphanDisabledEnable(t *testing.T) {
	setupBulkDB(t)
	svc := &ClientService{}

	items := []ClientCreatePayload{{
		Client: model.Client{
			Email: "orphan@disabled", SubID: "sub-orphan-disabled", Enable: false,
			ID: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
		},
		InboundIds: nil,
	}}
	res, _, err := svc.ImportClients(&InboundService{}, items)
	if err != nil {
		t.Fatalf("ImportClients orphan: %v", err)
	}
	if res.Created != 1 {
		t.Fatalf("created=%d, want 1; skipped=%v", res.Created, res.Skipped)
	}
	if got := recordEnableOf(t, svc, "orphan@disabled"); got {
		t.Fatal("orphan import forced enable=true; want false")
	}
}

func TestBulkCreatePreservesExplicitDisable(t *testing.T) {
	setupBulkDB(t)
	svc := &ClientService{}
	inboundSvc := &InboundService{}

	ib := mkInbound(t, 26002, model.VLESS, `{"clients":[]}`)
	const email = "bulk@disabled"
	res, _, err := svc.BulkCreate(inboundSvc, []ClientCreatePayload{{
		Client: model.Client{
			Email: email, SubID: "sub-bulk-disabled", Enable: false,
			ID: "cccccccc-cccc-cccc-cccc-cccccccccccc",
		},
		InboundIds: []int{ib.Id},
	}})
	if err != nil {
		t.Fatalf("BulkCreate: %v", err)
	}
	if res.Created != 1 {
		t.Fatalf("BulkCreate result=%+v", res)
	}
	assertEnableEverywhere(t, svc, inboundSvc, ib.Id, email, false)
}

func TestClientCreatePayload_OmitEnableDefaultsTrue(t *testing.T) {
	raw := []byte(`{"client":{"email":"omit@x","id":"dddddddd-dddd-dddd-dddd-dddddddddddd","subId":"sub-omit"},"inboundIds":[1]}`)
	var p ClientCreatePayload
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !p.Client.Enable {
		t.Fatal("omitted enable must default to true")
	}

	rawFalse := []byte(`{"client":{"email":"off@x","id":"eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee","subId":"sub-off","enable":false},"inboundIds":[1]}`)
	var pFalse ClientCreatePayload
	if err := json.Unmarshal(rawFalse, &pFalse); err != nil {
		t.Fatalf("unmarshal false: %v", err)
	}
	if pFalse.Client.Enable {
		t.Fatal("explicit enable:false must stay false")
	}
}

func TestBulkCreate_DisabledOnNodeSkipsAddClient(t *testing.T) {
	setupBulkDB(t)
	nodeID, fake := setupNodeRuntime(t)
	ib := nodeInbound(t, nodeID, 26003, nil)
	svc := &ClientService{}
	inboundSvc := &InboundService{}

	const email = "node@disabled"
	res, _, err := svc.BulkCreate(inboundSvc, []ClientCreatePayload{{
		Client: model.Client{
			Email: email, SubID: "sub-node-disabled", Enable: false,
			ID: "ffffffff-ffff-ffff-ffff-ffffffffffff",
		},
		InboundIds: []int{ib.Id},
	}})
	if err != nil {
		t.Fatalf("BulkCreate: %v", err)
	}
	if res.Created != 1 {
		t.Fatalf("BulkCreate result=%+v", res)
	}
	if got := fake.addClient.Load(); got != 0 {
		t.Fatalf("AddClient RPCs = %d, want 0 for enable=false", got)
	}
	assertEnableEverywhere(t, svc, inboundSvc, ib.Id, email, false)
	if _, _, dirty, _, err := (&NodeService{}).NodeSyncState(nodeID); err != nil {
		t.Fatalf("NodeSyncState: %v", err)
	} else if !dirty {
		t.Fatal("disabled node create must leave node dirty for reconcile")
	}
}

func TestExportImportPreservesTrafficCounters(t *testing.T) {
	setupBulkDB(t)
	svc := &ClientService{}
	inboundSvc := &InboundService{}

	ib := mkInbound(t, 25001, model.VLESS, `{"clients":[]}`)
	const email = "portable@traffic"
	const subID = "sub-portable-traffic"
	if _, err := svc.Create(inboundSvc, &ClientCreatePayload{
		Client: model.Client{
			Email: email, SubID: subID, Enable: true,
			TotalGB: 10 << 30, ExpiryTime: 1_700_000_000_000,
		},
		InboundIds: []int{ib.Id},
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	db := database.GetDB()
	if err := db.Model(&xray.ClientTraffic{}).Where("email = ?", email).Updates(map[string]any{
		"up": 111, "down": 222, "reset_count": 3, "last_online": 999,
	}).Error; err != nil {
		t.Fatalf("seed traffic: %v", err)
	}

	exported, err := svc.ExportAll()
	if err != nil {
		t.Fatalf("ExportAll: %v", err)
	}
	if len(exported) != 1 {
		t.Fatalf("ExportAll len=%d, want 1", len(exported))
	}
	if exported[0].Traffic == nil {
		t.Fatal("ExportAll missing traffic snapshot")
	}
	if exported[0].Traffic.Up != 111 || exported[0].Traffic.Down != 222 || exported[0].Traffic.ResetCount != 3 {
		t.Fatalf("exported traffic = %+v, want up=111 down=222 resetCount=3", exported[0].Traffic)
	}

	raw, err := json.Marshal(exported)
	if err != nil {
		t.Fatalf("marshal export: %v", err)
	}
	var roundTrip []ClientCreatePayload
	if err := json.Unmarshal(raw, &roundTrip); err != nil {
		t.Fatalf("unmarshal export: %v", err)
	}
	if roundTrip[0].Traffic == nil || roundTrip[0].Traffic.Up != 111 {
		t.Fatalf("JSON round-trip lost traffic: %+v", roundTrip[0].Traffic)
	}

	rec := lookupClientRecord(t, email)
	if _, err := svc.Delete(inboundSvc, rec.Id, false); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	var gone int64
	if err := db.Model(&xray.ClientTraffic{}).Where("email = ?", email).Count(&gone).Error; err != nil {
		t.Fatalf("count after delete: %v", err)
	}
	if gone != 0 {
		t.Fatalf("client_traffics still present after delete: %d", gone)
	}

	res, _, err := svc.ImportClients(inboundSvc, roundTrip)
	if err != nil {
		t.Fatalf("ImportClients: %v", err)
	}
	if res.Created != 1 || len(res.Skipped) != 0 {
		t.Fatalf("ImportClients result=%+v", res)
	}
	var restored xray.ClientTraffic
	if err := db.Where("email = ?", email).First(&restored).Error; err != nil {
		t.Fatalf("lookup restored traffic: %v", err)
	}
	if restored.Up != 111 || restored.Down != 222 || restored.ResetCount != 3 || restored.LastOnline != 999 {
		t.Fatalf("restored traffic = %+v, want up=111 down=222 resetCount=3 lastOnline=999", restored)
	}

	if err := db.Model(&xray.ClientTraffic{}).Where("email = ?", email).Updates(map[string]any{
		"up": 5000, "down": 6000,
	}).Error; err != nil {
		t.Fatalf("bump live traffic: %v", err)
	}
	// Same email+subId is a BulkCreate reuse (may count as Created), not a hard
	// skip — traffic apply must still refuse to overwrite the live counters.
	if _, _, err := svc.ImportClients(inboundSvc, roundTrip); err != nil {
		t.Fatalf("second ImportClients: %v", err)
	}
	var live xray.ClientTraffic
	if err := db.Where("email = ?", email).First(&live).Error; err != nil {
		t.Fatalf("lookup live traffic: %v", err)
	}
	if live.Up != 5000 || live.Down != 6000 {
		t.Fatalf("re-import of existing email must leave live traffic alone, got up=%d down=%d", live.Up, live.Down)
	}
}

func TestImportClientsAppliesTrafficForOrphans(t *testing.T) {
	setupBulkDB(t)
	svc := &ClientService{}

	items := []ClientCreatePayload{{
		Client: model.Client{
			Email: "orphan@traffic", SubID: "sub-orphan-traffic", Enable: true,
			TotalGB: 1 << 30,
		},
		InboundIds: nil,
		Traffic: &ClientPortableTraffic{
			Up: 7, Down: 8, ResetCount: 1,
		},
	}}
	res, _, err := svc.ImportClients(&InboundService{}, items)
	if err != nil {
		t.Fatalf("ImportClients orphan: %v", err)
	}
	if res.Created != 1 {
		t.Fatalf("created=%d, want 1", res.Created)
	}
	var traf xray.ClientTraffic
	if err := database.GetDB().Where("email = ?", "orphan@traffic").First(&traf).Error; err != nil {
		t.Fatalf("orphan traffic row missing: %v", err)
	}
	if traf.Up != 7 || traf.Down != 8 || traf.ResetCount != 1 {
		t.Fatalf("orphan traffic = %+v", traf)
	}
}

// An orphan's restored row must carry its weekly schedule, or depletedClientsClause
// treats the over-quota renewing client as depleted and DelDepleted deletes it.
func TestImportClientsOrphanTrafficKeepsWeeklyRenewal(t *testing.T) {
	const email = "weekly@orphan"
	cases := []struct {
		name string
		seed func(t *testing.T, svc *ClientService, inboundSvc *InboundService)
	}{
		{name: "no prior row", seed: func(*testing.T, *ClientService, *InboundService) {}},
		{
			name: "row kept by keepTraffic delete",
			seed: func(t *testing.T, svc *ClientService, inboundSvc *InboundService) {
				ib := mkInbound(t, 25003, model.VLESS, `{"clients":[]}`)
				if _, err := svc.Create(inboundSvc, &ClientCreatePayload{
					Client:     model.Client{Email: email, SubID: "sub-weekly-old", Enable: true, TotalGB: 1 << 30},
					InboundIds: []int{ib.Id},
				}); err != nil {
					t.Fatalf("Create: %v", err)
				}
				if _, err := svc.Delete(inboundSvc, lookupClientRecord(t, email).Id, true); err != nil {
					t.Fatalf("Delete keepTraffic: %v", err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setupBulkDB(t)
			svc := &ClientService{}
			inboundSvc := &InboundService{}
			tc.seed(t, svc, inboundSvc)

			items := []ClientCreatePayload{{
				Client: model.Client{
					Email: email, SubID: "sub-weekly-orphan", Enable: true,
					TotalGB: 1 << 30, ResetWeekday: 3,
				},
				Traffic: &ClientPortableTraffic{Up: 1 << 30, Down: 1},
			}}
			if res, _, err := svc.ImportClients(inboundSvc, items); err != nil || res.Created != 1 {
				t.Fatalf("ImportClients result=%+v err=%v, want 1 created", res, err)
			}
			deleted, _, err := svc.DelDepleted(inboundSvc)
			if err != nil {
				t.Fatalf("DelDepleted: %v", err)
			}
			if deleted != 0 {
				t.Fatalf("DelDepleted deleted %d weekly-renewing client(s), want 0", deleted)
			}
			lookupClientRecord(t, email)
		})
	}
}

// Restored counters are usage from before the import, so they must not move the
// group total at import time: a delete+re-import would otherwise count them twice.
func TestImportClientsTrafficLeavesGroupTotalUnchanged(t *testing.T) {
	t.Run("re-import after delete on the same panel", func(t *testing.T) {
		setupBulkDB(t)
		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 25004, model.VLESS, `{"clients":[]}`)
		const email = "grouped@traffic"
		if _, err := svc.Create(inboundSvc, &ClientCreatePayload{
			Client:     model.Client{Email: email, SubID: "sub-grouped", Enable: true, Group: "g"},
			InboundIds: []int{ib.Id},
		}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if err := database.GetDB().Model(&xray.ClientTraffic{}).Where("email = ?", email).
			Updates(map[string]any{"up": 100, "down": 200}).Error; err != nil {
			t.Fatalf("seed traffic: %v", err)
		}
		exported, err := svc.ExportAll()
		if err != nil {
			t.Fatalf("ExportAll: %v", err)
		}
		if _, err := svc.Delete(inboundSvc, lookupClientRecord(t, email).Id, false); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if g := groupByName(t, svc, "g"); g.TrafficUsed != 300 {
			t.Fatalf("group after delete = %d, want the kept 300", g.TrafficUsed)
		}

		if res, _, err := svc.ImportClients(inboundSvc, exported); err != nil || res.Created != 1 {
			t.Fatalf("ImportClients result=%+v err=%v, want 1 created", res, err)
		}
		if g := groupByName(t, svc, "g"); g.Up != 100 || g.Down != 200 {
			t.Fatalf("group after re-import up=%d down=%d, want unchanged 100/200", g.Up, g.Down)
		}
	})

	t.Run("new panel starts the group at zero", func(t *testing.T) {
		setupBulkDB(t)
		svc := &ClientService{}
		ib := mkInbound(t, 25005, model.VLESS, `{"clients":[]}`)
		items := []ClientCreatePayload{
			{Client: model.Client{Email: "attached@g", SubID: "sub-attached-g", Enable: true, Group: "g"}, InboundIds: []int{ib.Id}, Traffic: &ClientPortableTraffic{Up: 100, Down: 200}},
			{Client: model.Client{Email: "orphan@g", SubID: "sub-orphan-g", Enable: true, Group: "g"}, Traffic: &ClientPortableTraffic{Up: 10, Down: 20}},
		}
		if res, _, err := svc.ImportClients(&InboundService{}, items); err != nil || res.Created != 2 {
			t.Fatalf("ImportClients result=%+v err=%v, want 2 created", res, err)
		}
		if g := groupByName(t, svc, "g"); g.TrafficUsed != 0 {
			t.Fatalf("group after import = %d (up=%d down=%d), want 0", g.TrafficUsed, g.Up, g.Down)
		}
	})
}

// A duplicate email in the file is skipped, but the copy that was created must
// still get its own counters rather than none or the skipped copy's.
func TestImportClientsDuplicateEmailRestoresCreatedCopy(t *testing.T) {
	cases := []struct {
		name  string
		items func(ibID int) []ClientCreatePayload
	}{
		{
			name: "second attached copy skipped",
			items: func(ibID int) []ClientCreatePayload {
				return []ClientCreatePayload{
					{Client: model.Client{Email: "dup@traffic", SubID: "sub-dup-a", Enable: true}, InboundIds: []int{ibID}, Traffic: &ClientPortableTraffic{Up: 11, Down: 12}},
					{Client: model.Client{Email: "dup@traffic", SubID: "sub-dup-b", Enable: true}, InboundIds: []int{ibID}, Traffic: &ClientPortableTraffic{Up: 99, Down: 99}},
				}
			},
		},
		{
			name: "earlier orphan copy skipped",
			items: func(ibID int) []ClientCreatePayload {
				return []ClientCreatePayload{
					{Client: model.Client{Email: "dup@traffic", SubID: "sub-dup-b", Enable: true}, Traffic: &ClientPortableTraffic{Up: 99, Down: 99}},
					{Client: model.Client{Email: "dup@traffic", SubID: "sub-dup-a", Enable: true}, InboundIds: []int{ibID}, Traffic: &ClientPortableTraffic{Up: 11, Down: 12}},
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setupBulkDB(t)
			svc := &ClientService{}
			ib := mkInbound(t, 25002, model.VLESS, `{"clients":[]}`)

			res, _, err := svc.ImportClients(&InboundService{}, tc.items(ib.Id))
			if err != nil {
				t.Fatalf("ImportClients: %v", err)
			}
			if res.Created != 1 || len(res.Skipped) != 1 {
				t.Fatalf("ImportClients result=%+v, want 1 created and 1 skipped", res)
			}
			var row xray.ClientTraffic
			if err := database.GetDB().Where("email = ?", "dup@traffic").First(&row).Error; err != nil {
				t.Fatalf("lookup traffic: %v", err)
			}
			if row.Up != 11 || row.Down != 12 {
				t.Fatalf("traffic up=%d down=%d, want the created copy's 11/12", row.Up, row.Down)
			}
		})
	}
}

func assertNoPartialImportState(t *testing.T, inboundSvc *InboundService, ibID int, clientEmails []string, accountNames []string) {
	t.Helper()
	db := database.GetDB()
	for _, email := range clientEmails {
		var cnt int64
		if err := db.Model(&model.ClientRecord{}).Where("LOWER(email) = LOWER(?)", email).Count(&cnt).Error; err != nil {
			t.Fatal(err)
		}
		if cnt != 0 {
			t.Fatalf("partial ClientRecord left for %q: count=%d", email, cnt)
		}
		if err := db.Model(&xray.ClientTraffic{}).Where("email = ?", email).Count(&cnt).Error; err != nil {
			t.Fatal(err)
		}
		if cnt != 0 {
			t.Fatalf("partial ClientTraffic left for %q: count=%d", email, cnt)
		}
	}
	for _, accName := range accountNames {
		var cnt int64
		if err := db.Model(&model.ClientAccount{}).Where("LOWER(name) = LOWER(?)", accName).Count(&cnt).Error; err != nil {
			t.Fatal(err)
		}
		if cnt != 0 {
			t.Fatalf("partial ClientAccount left for %q: count=%d", accName, cnt)
		}
	}
	if ibID > 0 {
		ib, err := inboundSvc.GetInbound(ibID)
		if err != nil {
			t.Fatal(err)
		}
		clients, err := inboundSvc.GetClients(ib)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range clients {
			for _, email := range clientEmails {
				if c.Email == email {
					t.Fatalf("partial client %q left in inbound %d settings", email, ibID)
				}
			}
		}
		var linkCnt int64
		if err := db.Model(&model.ClientInbound{}).Where("inbound_id = ?", ibID).Count(&linkCnt).Error; err != nil {
			t.Fatal(err)
		}
		if linkCnt != 0 {
			t.Fatalf("partial ClientInbound rows left for inbound %d: count=%d", ibID, linkCnt)
		}
	}
}

func TestImportClientsLandingHistoryGuard(t *testing.T) {
	hour := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)

	t.Run("rejects hourly, daily, and pending history with and without inbound with zero partial state", func(t *testing.T) {
		historyKinds := []struct {
			name string
			seed func(t *testing.T, email string)
		}{
			{
				name: "hourly",
				seed: func(t *testing.T, email string) {
					if err := database.GetDB().Create(&model.TrafficHourly{
						HourBucket: hour.Unix(), NodeId: 0, Email: email, Up: 100, Down: 200,
					}).Error; err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "daily",
				seed: func(t *testing.T, email string) {
					if err := database.GetDB().Create(&model.TrafficDaily{
						Date: "2026-11-19", NodeId: 0, Email: email, Up: 150, Down: 250,
					}).Error; err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "pending",
				seed: func(t *testing.T, email string) {
					RecordTrafficDelta(hour, 0, email, "", 75, 125)
				},
			},
		}

		for _, hk := range historyKinds {
			for _, withInbound := range []bool{true, false} {
				for _, legacyAccountOnly := range []bool{false, true} {
					label := hk.name
					if withInbound {
						label += "/with-inbound"
					} else {
						label += "/orphan"
					}
					if legacyAccountOnly {
						label += "/account-legacy"
					} else {
						label += "/concrete-landing"
					}
					t.Run(label, func(t *testing.T) {
						setupBulkDB(t)
						ResetTrafficLedgerForTest()
						t.Cleanup(ResetTrafficLedgerForTest)

						svc := &ClientService{}
						inboundSvc := &InboundService{}
						ib := mkInbound(t, 26100, model.VLESS, `{"clients":[]}`)

						const targetEmail = "deleted-user@example"
						const cleanEmail = "clean-companion@example"
						hk.seed(t, targetEmail)

						var ibIds []int
						var cleanIbIds []int
						if withInbound {
							ibIds = []int{ib.Id}
							cleanIbIds = []int{ib.Id}
						}
						landingTag := "to-exit-b"
						if legacyAccountOnly {
							landingTag = ""
						}

						items := []ClientCreatePayload{
							{
								Client: model.Client{
									Email: cleanEmail, SubID: "sub-clean-1", Enable: true,
									ID: "11111111-1111-1111-1111-111111111111",
								},
								InboundIds: cleanIbIds,
								Traffic:    &ClientPortableTraffic{Up: 50, Down: 60},
								Account:    &ClientAccountPortable{Name: "clean-acct", Enable: true},
								LandingTag: "to-exit-a",
							},
							{
								Client: model.Client{
									Email: targetEmail, SubID: "sub-target-1", Enable: true,
									ID: "22222222-2222-2222-2222-222222222222",
								},
								InboundIds: ibIds,
								Traffic:    &ClientPortableTraffic{Up: 900, Down: 900},
								Account:    &ClientAccountPortable{Name: "bob-acct", Enable: true},
								LandingTag: landingTag,
							},
						}

						_, _, err := svc.ImportClients(inboundSvc, items)
						if !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
							t.Fatalf("ImportClients err = %v, want ErrLandingTagReassignmentWithHistory", err)
						}

						assertNoPartialImportState(t, inboundSvc, ib.Id, []string{cleanEmail, targetEmail}, []string{"clean-acct", "bob-acct"})
						hasHist, hErr := clientHasTrafficHistory(database.GetDB(), targetEmail)
						if hErr != nil || !hasHist {
							t.Fatalf("residual history missing after rollback: hasHist=%v err=%v", hasHist, hErr)
						}
					})
				}
			}
		}
	})

	t.Run("allows no-history happy path and no-attribution restores, and preserves live attributed clients", func(t *testing.T) {
		setupBulkDB(t)
		ResetTrafficLedgerForTest()
		t.Cleanup(ResetTrafficLedgerForTest)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 26101, model.VLESS, `{"clients":[]}`)

		// 1) Deleted email with history restored WITHOUT account or landing attribution succeeds.
		if err := database.GetDB().Create(&model.TrafficHourly{
			HourBucket: hour.Unix(), NodeId: 0, Email: "unbound-hist@example", Up: 300, Down: 400,
		}).Error; err != nil {
			t.Fatal(err)
		}
		res, _, err := svc.ImportClients(inboundSvc, []ClientCreatePayload{
			{
				Client:     model.Client{Email: "unbound-hist@example", SubID: "sub-unbound-hist", Enable: true},
				InboundIds: []int{ib.Id},
			},
			{
				Client:     model.Client{Email: "fresh-attached@example", SubID: "sub-fresh-a", Enable: true},
				InboundIds: []int{ib.Id},
				Traffic:    &ClientPortableTraffic{Up: 11, Down: 22},
				Account:    &ClientAccountPortable{Name: "alice", Enable: true},
				LandingTag: "to-exit-a",
			},
			{
				Client:     model.Client{Email: "fresh-orphan@example", SubID: "sub-fresh-o", Enable: false},
				Traffic:    &ClientPortableTraffic{Up: 33, Down: 44},
				Account:    &ClientAccountPortable{Name: "alice", Enable: true},
				LandingTag: "to-exit-b",
			},
		})
		if err != nil || res.Created != 3 {
			t.Fatalf("ImportClients happy path = (%+v, %v), want created=3", res, err)
		}

		recA, err := svc.GetRecordByEmail(nil, "fresh-attached@example")
		if err != nil || recA.AccountID == nil || recA.LandingTag != "to-exit-a" {
			t.Fatalf("fresh-attached record = %+v (%v)", recA, err)
		}
		recO, err := svc.GetRecordByEmail(nil, "fresh-orphan@example")
		if err != nil || recO.AccountID == nil || *recO.AccountID != *recA.AccountID || recO.LandingTag != "to-exit-b" || recO.Enable {
			t.Fatalf("fresh-orphan record = %+v (%v)", recO, err)
		}

		// 2) Live attributed client with history re-imported with different attribution is skipped/reused
		// without modifying its stored AccountID or LandingTag.
		if err := database.GetDB().Create(&model.TrafficHourly{
			HourBucket: hour.Unix(), NodeId: 0, Email: "fresh-attached@example", Up: 500, Down: 500,
		}).Error; err != nil {
			t.Fatal(err)
		}
		res2, _, err := svc.ImportClients(inboundSvc, []ClientCreatePayload{
			{
				Client:     model.Client{Email: "fresh-attached@example", SubID: "sub-fresh-a", Enable: true},
				InboundIds: []int{ib.Id},
				Account:    &ClientAccountPortable{Name: "evil-other", Enable: true},
				LandingTag: "to-exit-z",
			},
			{
				Client:     model.Client{Email: "fresh-orphan@example", SubID: "sub-fresh-o", Enable: false},
				Account:    &ClientAccountPortable{Name: "evil-other", Enable: true},
				LandingTag: "to-exit-z",
			},
		})
		if err != nil {
			t.Fatalf("re-import of existing live clients returned error: %v", err)
		}
		if len(res2.Skipped) != 1 {
			t.Fatalf("expected orphan existing client to be skipped, got %+v", res2)
		}
		recAAfter, _ := svc.GetRecordByEmail(nil, "fresh-attached@example")
		recOAfter, _ := svc.GetRecordByEmail(nil, "fresh-orphan@example")
		if *recAAfter.AccountID != *recA.AccountID || recAAfter.LandingTag != "to-exit-a" {
			t.Fatalf("existing attached attribution altered: %+v", recAAfter)
		}
		if *recOAfter.AccountID != *recO.AccountID || recOAfter.LandingTag != "to-exit-b" {
			t.Fatalf("existing orphan attribution altered: %+v", recOAfter)
		}
	})
}

func TestImportClientsMidImportRaceAndRollback(t *testing.T) {
	hour := time.Date(2026, 11, 20, 11, 0, 0, 0, time.UTC)

	t.Run("mid-import pending traffic arrival triggers rollback of attached and orphan state", func(t *testing.T) {
		setupBulkDB(t)
		ResetTrafficLedgerForTest()
		t.Cleanup(ResetTrafficLedgerForTest)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 26102, model.VLESS, `{"clients":[]}`)

		const attachedEmail = "race-attached@example"
		const orphanEmail = "race-orphan@example"

		testHookImportBeforeFinalTx = func() {
			RecordTrafficDelta(hour, 0, attachedEmail, "", 100, 200)
		}
		t.Cleanup(func() { testHookImportBeforeFinalTx = nil })

		items := []ClientCreatePayload{
			{
				Client: model.Client{
					Email: attachedEmail, SubID: "sub-race-a", Enable: true,
					ID: "33333333-3333-3333-3333-333333333333",
				},
				InboundIds: []int{ib.Id},
				Traffic:    &ClientPortableTraffic{Up: 10, Down: 20},
				Account:    &ClientAccountPortable{Name: "race-acct", Enable: true},
				LandingTag: "to-exit-a",
			},
			{
				Client: model.Client{
					Email: orphanEmail, SubID: "sub-race-o", Enable: true,
					ID: "44444444-4444-4444-4444-444444444444",
				},
				Traffic:    &ClientPortableTraffic{Up: 30, Down: 40},
				Account:    &ClientAccountPortable{Name: "race-acct", Enable: true},
				LandingTag: "to-exit-b",
			},
		}

		_, _, err := svc.ImportClients(inboundSvc, items)
		if !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
			t.Fatalf("ImportClients mid-race err = %v, want ErrLandingTagReassignmentWithHistory", err)
		}
		assertNoPartialImportState(t, inboundSvc, ib.Id, []string{attachedEmail, orphanEmail}, []string{"race-acct"})
		hasHist, hErr := clientHasTrafficHistory(database.GetDB(), attachedEmail)
		if hErr != nil || !hasHist {
			t.Fatalf("concurrent traffic history lost after rollback: hasHist=%v err=%v", hasHist, hErr)
		}
	})

	t.Run("concurrent ImportClients and traffic flush remain atomic under race detector", func(t *testing.T) {
		setupBulkDB(t)
		ResetTrafficLedgerForTest()
		t.Cleanup(ResetTrafficLedgerForTest)
		StartTrafficWriter()
		t.Cleanup(StopTrafficWriter)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 26103, model.VLESS, `{"clients":[]}`)

		const email = "concurrent-import@example"
		RecordTrafficDelta(hour, 0, email, "", 250, 350)

		var wg sync.WaitGroup
		var errA, errB error
		start := make(chan struct{})
		items := []ClientCreatePayload{{
			Client: model.Client{
				Email: email, SubID: "sub-conc-1", Enable: true,
				ID: "55555555-5555-5555-5555-555555555555",
			},
			InboundIds: []int{ib.Id},
			Account:    &ClientAccountPortable{Name: "conc-acct", Enable: true},
			LandingTag: "to-exit-a",
		}}

		wg.Add(3)
		go func() {
			defer wg.Done()
			<-start
			_ = FlushTrafficLedger()
		}()
		go func() {
			defer wg.Done()
			<-start
			_, _, errA = svc.ImportClients(inboundSvc, items)
		}()
		go func() {
			defer wg.Done()
			<-start
			_, _, errB = svc.ImportClients(inboundSvc, items)
		}()
		close(start)
		wg.Wait()

		if !errors.Is(errA, ErrLandingTagReassignmentWithHistory) || !errors.Is(errB, ErrLandingTagReassignmentWithHistory) {
			t.Fatalf("concurrent ImportClients errs = (%v, %v), want both ErrLandingTagReassignmentWithHistory", errA, errB)
		}
		assertNoPartialImportState(t, inboundSvc, ib.Id, []string{email}, []string{"conc-acct"})
	})
}

func TestOtherClientEntryPointsHistoryGuard(t *testing.T) {
	hour := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

	t.Run("Create and BulkCreate reject attributed restore with residual history", func(t *testing.T) {
		setupBulkDB(t)
		ResetTrafficLedgerForTest()
		t.Cleanup(ResetTrafficLedgerForTest)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 26104, model.VLESS, `{"clients":[]}`)

		if err := database.GetDB().Create(&model.TrafficDaily{
			Date: "2026-11-19", NodeId: 0, Email: "create-blocked@example", Up: 10, Down: 20,
		}).Error; err != nil {
			t.Fatal(err)
		}

		if _, err := svc.Create(inboundSvc, &ClientCreatePayload{
			Client:     model.Client{Email: "create-blocked@example", SubID: "sub-cb-1", Enable: true},
			InboundIds: []int{ib.Id},
			LandingTag: "to-exit-a",
		}); !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
			t.Fatalf("Create with LandingTag err = %v, want ErrLandingTagReassignmentWithHistory", err)
		}
		assertNoPartialImportState(t, inboundSvc, ib.Id, []string{"create-blocked@example"}, nil)

		RecordTrafficDelta(hour, 0, "bulk-blocked@example", "", 5, 5)
		if _, _, err := svc.BulkCreate(inboundSvc, []ClientCreatePayload{
			{
				Client:     model.Client{Email: "bulk-clean@example", SubID: "sub-bc-1", Enable: true},
				InboundIds: []int{ib.Id},
			},
			{
				Client:     model.Client{Email: "bulk-blocked@example", SubID: "sub-bb-1", Enable: true},
				InboundIds: []int{ib.Id},
				Account:    &ClientAccountPortable{Name: "acct-b", Enable: true},
			},
		}); !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
			t.Fatalf("BulkCreate with Account+pending err = %v, want ErrLandingTagReassignmentWithHistory", err)
		}
		assertNoPartialImportState(t, inboundSvc, ib.Id, []string{"bulk-clean@example", "bulk-blocked@example"}, nil)
	})

	t.Run("Update rename of attributed client rejects target email with residual history", func(t *testing.T) {
		setupBulkDB(t)
		ResetTrafficLedgerForTest()
		t.Cleanup(ResetTrafficLedgerForTest)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		accSvc := &AccountService{}
		ib := mkInbound(t, 26105, model.VLESS, `{"clients":[]}`)

		if _, err := svc.Create(inboundSvc, &ClientCreatePayload{
			Client:     model.Client{Email: "src-attached@example", SubID: "sub-src-a", Enable: true, ID: "66666666-6666-6666-6666-666666666666"},
			InboundIds: []int{ib.Id},
		}); err != nil {
			t.Fatal(err)
		}
		if err := database.GetDB().Create(&model.ClientRecord{
			Email: "src-orphan@example", UUID: "77777777-7777-7777-7777-777777777777", SubID: "sub-src-o", Enable: true,
		}).Error; err != nil {
			t.Fatal(err)
		}
		acc, err := accSvc.Create(ClientAccountMutation{Name: "rename-acct"})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := accSvc.BindClients(inboundSvc, svc, acc.Id, ClientAccountBindRequest{
			Emails:     []string{"src-attached@example", "src-orphan@example"},
			LandingTag: "to-exit-a",
		}); err != nil {
			t.Fatal(err)
		}

		if err := database.GetDB().Create(&model.TrafficHourly{
			HourBucket: hour.Unix(), NodeId: 0, Email: "deleted-hist-target@example", Up: 99, Down: 101,
		}).Error; err != nil {
			t.Fatal(err)
		}

		attachedRec := lookupClientRecord(t, "src-attached@example")
		attachedEdit := attachedRec.ToClient()
		attachedEdit.Email = "deleted-hist-target@example"
		if _, err := svc.Update(inboundSvc, attachedRec.Id, *attachedEdit); !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
			t.Fatalf("attached rename onto deleted history err = %v, want ErrLandingTagReassignmentWithHistory", err)
		}
		if _, err := svc.GetRecordByEmail(nil, "src-attached@example"); err != nil {
			t.Fatalf("src-attached missing after rejected rename: %v", err)
		}

		orphanRec := lookupClientRecord(t, "src-orphan@example")
		orphanEdit := orphanRec.ToClient()
		orphanEdit.Email = "deleted-hist-target@example"
		if _, err := svc.Update(inboundSvc, orphanRec.Id, *orphanEdit); !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
			t.Fatalf("orphan rename onto deleted history err = %v, want ErrLandingTagReassignmentWithHistory", err)
		}
		if _, err := svc.GetRecordByEmail(nil, "src-orphan@example"); err != nil {
			t.Fatalf("src-orphan missing after rejected rename: %v", err)
		}

		// Clean target email without history remains allowed.
		cleanEdit := attachedRec.ToClient()
		cleanEdit.Email = "clean-renamed@example"
		if _, err := svc.Update(inboundSvc, attachedRec.Id, *cleanEdit); err != nil {
			t.Fatalf("clean rename failed: %v", err)
		}
	})
}

func TestBulkDeleteSurfacesErrorsOnSkippedEligibleClients(t *testing.T) {
	t.Run("malformed JSON and non-array clients format return ErrBulkDeleteIncomplete", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			badJSON string
			wantSub string
		}{
			{name: "malformed JSON", badJSON: `{"clients":[`, wantSub: "unexpected end"},
			{name: "non-array clients", badJSON: `{"clients":"not-an-array"}`, wantSub: "invalid clients format"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				setupBulkDB(t)
				svc := &ClientService{}
				inboundSvc := &InboundService{}
				ib := mkInbound(t, 26110, model.VLESS, `{"clients":[]}`)
				const email = "bad-settings-del@example"
				if _, err := svc.Create(inboundSvc, &ClientCreatePayload{
					Client:     model.Client{Email: email, SubID: "sub-bad-del", Enable: true},
					InboundIds: []int{ib.Id},
				}); err != nil {
					t.Fatal(err)
				}
				if err := database.GetDB().Model(&model.Inbound{}).Where("id = ?", ib.Id).
					Update("settings", tc.badJSON).Error; err != nil {
					t.Fatal(err)
				}

				res, _, err := svc.BulkDelete(inboundSvc, []string{email}, true)
				if !errors.Is(err, ErrBulkDeleteIncomplete) {
					t.Fatalf("BulkDelete err = %v, want ErrBulkDeleteIncomplete", err)
				}
				if !strings.Contains(err.Error(), email) || !strings.Contains(err.Error(), tc.wantSub) {
					t.Fatalf("err %q missing expected details (%s / %s)", err.Error(), email, tc.wantSub)
				}
				if res.Deleted != 0 || len(res.Skipped) != 1 || res.Skipped[0].Email != email {
					t.Fatalf("BulkDelete result = %+v, want deleted=0 skipped=[%s]", res, email)
				}
				if _, getErr := svc.GetRecordByEmail(nil, email); getErr != nil {
					t.Fatalf("client record disappeared unexpectedly: %v", getErr)
				}
				if isClientEmailTombstoned(email) {
					t.Fatal("failed BulkDelete left tombstone behind")
				}
			})
		}
	})

	t.Run("multi-inbound BulkDelete failure surfaces error and recovers cleanly on retry", func(t *testing.T) {
		setupBulkDB(t)
		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib1 := mkInbound(t, 26118, model.VLESS, `{"clients":[]}`)
		ib2 := mkInbound(t, 26119, model.VLESS, `{"clients":[]}`)
		const email = "multi-del-fail@example"
		if _, err := svc.Create(inboundSvc, &ClientCreatePayload{
			Client:     model.Client{Email: email, SubID: "sub-multi-del", Enable: true, ID: "77771111-2222-3333-4444-555555555555"},
			InboundIds: []int{ib1.Id, ib2.Id},
		}); err != nil {
			t.Fatal(err)
		}

		db := database.GetDB()
		if err := db.Model(&model.Inbound{}).Where("id = ?", ib2.Id).
			Update("settings", `{"clients":"corrupted"}`).Error; err != nil {
			t.Fatal(err)
		}

		res, _, err := svc.BulkDelete(inboundSvc, []string{email}, false)
		if !errors.Is(err, ErrBulkDeleteIncomplete) {
			t.Fatalf("BulkDelete err = %v, want ErrBulkDeleteIncomplete", err)
		}
		if res.Deleted != 0 || len(res.Skipped) != 1 || res.Skipped[0].Email != email {
			t.Fatalf("BulkDelete result = %+v, want deleted=0 skipped=[%s]", res, email)
		}
		if _, recErr := svc.GetRecordByEmail(nil, email); recErr != nil {
			t.Fatalf("client record missing while ib2 delete failed: %v", recErr)
		}
		if isClientEmailTombstoned(email) {
			t.Fatal("partial BulkDelete failure left tombstone active")
		}

		// Repair ib2 settings and retry BulkDelete -> cleanly removes client with zero residue.
		if err := db.Model(&model.Inbound{}).Where("id = ?", ib2.Id).
			Update("settings", `{"clients":[]}`).Error; err != nil {
			t.Fatal(err)
		}
		retryRes, _, retryErr := svc.BulkDelete(inboundSvc, []string{email}, false)
		if retryErr != nil || retryRes.Deleted != 1 || len(retryRes.Skipped) != 0 {
			t.Fatalf("retry BulkDelete = (%+v, %v), want deleted=1 nil err", retryRes, retryErr)
		}
		t.Cleanup(func() { withdrawClientTombstones(email) })
		assertNoPartialImportState(t, inboundSvc, ib1.Id, []string{email}, nil)
		assertNoPartialImportState(t, inboundSvc, ib2.Id, []string{email}, nil)
	})

	t.Run("non-NotFound inbound load error fails closed while missing client and deleted inbound succeed safely", func(t *testing.T) {
		setupBulkDB(t)
		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 26111, model.VLESS, `{"clients":[]}`)
		const email = "load-err-del@example"
		if _, err := svc.Create(inboundSvc, &ClientCreatePayload{
			Client:     model.Client{Email: email, SubID: "sub-load-err", Enable: true},
			InboundIds: []int{ib.Id},
		}); err != nil {
			t.Fatal(err)
		}

		// Missing email alone is a safe no-op skip.
		missingRes, _, missingErr := svc.BulkDelete(inboundSvc, []string{"absent@example"}, true)
		if missingErr != nil || missingRes.Deleted != 0 || len(missingRes.Skipped) != 1 {
			t.Fatalf("missing client BulkDelete = (%+v, %v), want nil error + skipped=1", missingRes, missingErr)
		}

		// Inject DB query error when GetInbound loads the inbound row.
		db := database.GetDB()
		const cbName = "test:fail-inbound-query"
		if err := db.Callback().Query().After("gorm:query").Register(cbName, func(tx *gorm.DB) {
			if tx.Statement != nil && tx.Statement.Table == "inbounds" {
				tx.AddError(errors.New("injected inbound load failure"))
			}
		}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Callback().Query().Remove(cbName) })

		res, _, err := svc.BulkDelete(inboundSvc, []string{email}, true)
		if !errors.Is(err, ErrBulkDeleteIncomplete) {
			t.Fatalf("BulkDelete on inbound load failure err = %v, want ErrBulkDeleteIncomplete", err)
		}
		if res.Deleted != 0 || len(res.Skipped) != 1 {
			t.Fatalf("BulkDelete result = %+v, want deleted=0 skipped=1", res)
		}
		_ = db.Callback().Query().Remove(cbName)

		// Delete the inbound row directly to simulate a concurrent delete leaving a stale link.
		if err := db.Delete(&model.Inbound{}, ib.Id).Error; err != nil {
			t.Fatal(err)
		}
		cleanRes, _, cleanErr := svc.BulkDelete(inboundSvc, []string{email}, false)
		if cleanErr != nil || cleanRes.Deleted != 1 || len(cleanRes.Skipped) != 0 {
			t.Fatalf("BulkDelete with deleted inbound = (%+v, %v), want deleted=1 nil err", cleanRes, cleanErr)
		}
		t.Cleanup(func() { withdrawClientTombstones(email) })
		assertNoPartialImportState(t, inboundSvc, 0, []string{email}, nil)
	})
}

func TestImportClientsFaultInjectionAtomicZeroResidue(t *testing.T) {
	t.Run("inbound update failure rolls back entire import and emits zero runtime pushes", func(t *testing.T) {
		setupBulkDB(t)
		spy := &recordingLocalRuntime{}
		installRecordingRuntime(t, spy)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 26112, model.VLESS, `{"clients":[]}`)
		const attachedEmail = "atomic-upd-fail@example"
		const orphanEmail = "atomic-upd-orphan@example"

		db := database.GetDB()
		const cbName = "test:fail-import-inbound-update"
		if err := db.Callback().Update().After("gorm:update").Register(cbName, func(tx *gorm.DB) {
			if tx.Statement != nil && tx.Statement.Table == "inbounds" {
				tx.AddError(errors.New("injected inbound update failure"))
			}
		}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Callback().Update().Remove(cbName) })

		res, needRestart, err := svc.ImportClients(inboundSvc, []ClientCreatePayload{
			{
				Client:     model.Client{Email: attachedEmail, SubID: "sub-auf-a", Enable: true, ID: "88888888-8888-8888-8888-888888888888"},
				InboundIds: []int{ib.Id},
				Traffic:    &ClientPortableTraffic{Up: 10, Down: 20},
				Account:    &ClientAccountPortable{Name: "auf-acct", Enable: true},
				LandingTag: "to-exit-a",
			},
			{
				Client:     model.Client{Email: orphanEmail, SubID: "sub-auf-o", Enable: true, ID: "88888888-8888-8888-8888-888888888889"},
				Traffic:    &ClientPortableTraffic{Up: 30, Down: 40},
				Account:    &ClientAccountPortable{Name: "auf-acct", Enable: true},
				LandingTag: "to-exit-b",
			},
		})
		if err == nil {
			t.Fatal("ImportClients succeeded despite injected inbound update failure")
		}
		if res.Created != 0 || needRestart {
			t.Fatalf("ImportClients = (%+v, needRestart=%v), want Created=0 needRestart=false", res, needRestart)
		}
		if ops := spy.snapshotOps(); len(ops) != 0 {
			t.Fatalf("failed atomic import pushed runtime ops: %+v", ops)
		}
		assertNoPartialImportState(t, inboundSvc, ib.Id, []string{attachedEmail, orphanEmail}, []string{"auf-acct"})
	})

	t.Run("invalid inbound settings on one target aborts healthy sibling and orphan with zero residue", func(t *testing.T) {
		for _, badSettings := range []string{`{"clients":[`, `{"clients":"corrupted"}`} {
			t.Run(badSettings, func(t *testing.T) {
				setupBulkDB(t)
				spy := &recordingLocalRuntime{}
				installRecordingRuntime(t, spy)

				svc := &ClientService{}
				inboundSvc := &InboundService{}
				ibHealthy := mkInbound(t, 26113, model.VLESS, `{"clients":[]}`)
				ibBroken := mkInbound(t, 26114, model.VLESS, `{"clients":[]}`)
				if err := database.GetDB().Model(&model.Inbound{}).Where("id = ?", ibBroken.Id).
					Update("settings", badSettings).Error; err != nil {
					t.Fatal(err)
				}

				const attachedEmail = "bad-settings-import@example"
				const orphanEmail = "bad-settings-orphan@example"
				res, needRestart, err := svc.ImportClients(inboundSvc, []ClientCreatePayload{
					{
						Client:     model.Client{Email: attachedEmail, SubID: "sub-bsi-a", Enable: true, ID: "99999999-9999-9999-9999-999999999998"},
						InboundIds: []int{ibHealthy.Id, ibBroken.Id},
						Account:    &ClientAccountPortable{Name: "bsi-acct", Enable: true},
						LandingTag: "to-exit-a",
					},
					{
						Client:     model.Client{Email: orphanEmail, SubID: "sub-bsi-o", Enable: true, ID: "99999999-9999-9999-9999-999999999999"},
						Account:    &ClientAccountPortable{Name: "bsi-acct", Enable: true},
						LandingTag: "to-exit-b",
					},
				})
				if err == nil {
					t.Fatal("ImportClients succeeded despite corrupted inbound settings")
				}
				if res.Created != 0 || needRestart {
					t.Fatalf("ImportClients = (%+v, needRestart=%v), want Created=0 needRestart=false", res, needRestart)
				}
				if ops := spy.snapshotOps(); len(ops) != 0 {
					t.Fatalf("aborted import pushed runtime ops: %+v", ops)
				}
				assertNoPartialImportState(t, inboundSvc, ibHealthy.Id, []string{attachedEmail, orphanEmail}, []string{"bsi-acct"})

				var linkCnt, recCnt, accCnt int64
				db := database.GetDB()
				_ = db.Model(&model.ClientInbound{}).Count(&linkCnt).Error
				_ = db.Model(&model.ClientRecord{}).Count(&recCnt).Error
				_ = db.Model(&model.ClientAccount{}).Count(&accCnt).Error
				if linkCnt != 0 || recCnt != 0 || accCnt != 0 {
					t.Fatalf("leftover DB rows after invalid settings abort: links=%d records=%d accounts=%d", linkCnt, recCnt, accCnt)
				}
			})
		}
	})

	t.Run("multi-inbound second inbound update failure rolls back first inbound atomically", func(t *testing.T) {
		setupBulkDB(t)
		spy := &recordingLocalRuntime{}
		installRecordingRuntime(t, spy)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib1 := mkInbound(t, 26120, model.VLESS, `{"clients":[]}`)
		ib2 := mkInbound(t, 26121, model.VLESS, `{"clients":[]}`)
		const attachedEmail = "second-ib-fail@example"
		const orphanEmail = "second-ib-orphan@example"

		db := database.GetDB()
		var updateCount int
		const cbName = "test:fail-second-inbound-update"
		if err := db.Callback().Update().After("gorm:update").Register(cbName, func(tx *gorm.DB) {
			if tx.Statement != nil && tx.Statement.Table == "inbounds" {
				updateCount++
				if updateCount == 2 {
					tx.AddError(errors.New("injected second inbound commit failure"))
				}
			}
		}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Callback().Update().Remove(cbName) })

		res, needRestart, err := svc.ImportClients(inboundSvc, []ClientCreatePayload{
			{
				Client:     model.Client{Email: attachedEmail, SubID: "sub-sif-a", Enable: true, ID: "10101010-1010-1010-1010-101010101010"},
				InboundIds: []int{ib1.Id, ib2.Id},
				Traffic:    &ClientPortableTraffic{Up: 11, Down: 22},
				Account:    &ClientAccountPortable{Name: "sif-acct", Enable: true},
				LandingTag: "to-exit-a",
			},
			{
				Client:     model.Client{Email: orphanEmail, SubID: "sub-sif-o", Enable: true, ID: "10101010-1010-1010-1010-101010101011"},
				Traffic:    &ClientPortableTraffic{Up: 33, Down: 44},
				Account:    &ClientAccountPortable{Name: "sif-acct", Enable: true},
				LandingTag: "to-exit-b",
			},
		})
		if err == nil {
			t.Fatal("ImportClients succeeded despite second inbound failure")
		}
		if res.Created != 0 || needRestart {
			t.Fatalf("ImportClients = (%+v, needRestart=%v), want Created=0 needRestart=false", res, needRestart)
		}
		if ops := spy.snapshotOps(); len(ops) != 0 {
			t.Fatalf("failed multi-inbound import pushed runtime ops: %+v", ops)
		}
		assertNoPartialImportState(t, inboundSvc, ib1.Id, []string{attachedEmail, orphanEmail}, []string{"sif-acct"})
		assertNoPartialImportState(t, inboundSvc, ib2.Id, []string{attachedEmail, orphanEmail}, []string{"sif-acct"})
	})

	t.Run("traffic restore failure rolls back entire import before runtime push", func(t *testing.T) {
		setupBulkDB(t)
		spy := &recordingLocalRuntime{}
		installRecordingRuntime(t, spy)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 26125, model.VLESS, `{"clients":[]}`)
		db := database.GetDB()
		if err := db.Exec(`CREATE TRIGGER fail_portable_traffic_restore BEFORE UPDATE OF up ON client_traffics
			BEGIN SELECT RAISE(ABORT, 'injected traffic restore failure'); END`).Error; err != nil {
			t.Fatal(err)
		}

		const attachedEmail = "traffic-fail-attached@example"
		const orphanEmail = "traffic-fail-orphan@example"
		res, needRestart, err := svc.ImportClients(inboundSvc, []ClientCreatePayload{
			{
				Client:     model.Client{Email: attachedEmail, SubID: "sub-tfa", Enable: true, ID: "16161616-1616-1616-1616-161616161616"},
				InboundIds: []int{ib.Id},
				Traffic:    &ClientPortableTraffic{Up: 100, Down: 200},
				Account:    &ClientAccountPortable{Name: "tf-acct", Enable: true},
				LandingTag: "to-exit-a",
			},
			{
				Client:     model.Client{Email: orphanEmail, SubID: "sub-tfo", Enable: true, ID: "16161616-1616-1616-1616-161616161617"},
				Traffic:    &ClientPortableTraffic{Up: 300, Down: 400},
				Account:    &ClientAccountPortable{Name: "tf-acct", Enable: true},
				LandingTag: "to-exit-b",
			},
		})
		if err == nil {
			t.Fatal("ImportClients succeeded despite injected traffic restore failure")
		}
		if res.Created != 0 || needRestart {
			t.Fatalf("ImportClients = (%+v, needRestart=%v), want Created=0 needRestart=false", res, needRestart)
		}
		if ops := spy.snapshotOps(); len(ops) != 0 {
			t.Fatalf("rolled-back import pushed runtime ops: %+v", ops)
		}
		assertNoPartialImportState(t, inboundSvc, ib.Id, []string{attachedEmail, orphanEmail}, []string{"tf-acct"})
	})

	t.Run("success pushes attached client to live runtime without restart while AddUser error flags restart", func(t *testing.T) {
		setupBulkDB(t)
		spy := &recordingLocalRuntime{}
		installRecordingRuntime(t, spy)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 26126, model.VLESS, `{"clients":[]}`)

		const okEmail = "rt-ok@example"
		res, needRestart, err := svc.ImportClients(inboundSvc, []ClientCreatePayload{{
			Client:     model.Client{Email: okEmail, SubID: "sub-rt-ok", Enable: true, ID: "17171717-1717-1717-1717-171717171717"},
			InboundIds: []int{ib.Id},
			Traffic:    &ClientPortableTraffic{Up: 77, Down: 88},
		}})
		if err != nil || res.Created != 1 || needRestart {
			t.Fatalf("ImportClients success = (%+v, needRestart=%v, err=%v), want Created=1 needRestart=false nil err", res, needRestart, err)
		}
		if ops := spy.snapshotOps(); len(ops) != 1 || ops[0].op != "AddUser" || ops[0].email != okEmail {
			t.Fatalf("runtime ops = %+v, want single AddUser for %s", ops, okEmail)
		}

		const failEmail = "rt-fail@example"
		spy.failAddEmail = failEmail
		res2, needRestart2, err2 := svc.ImportClients(inboundSvc, []ClientCreatePayload{{
			Client:     model.Client{Email: failEmail, SubID: "sub-rt-fail", Enable: true, ID: "17171717-1717-1717-1717-171717171718"},
			InboundIds: []int{ib.Id},
			Traffic:    &ClientPortableTraffic{Up: 99, Down: 111},
		}})
		if err2 != nil || res2.Created != 1 || !needRestart2 {
			t.Fatalf("ImportClients AddUser error = (%+v, needRestart=%v, err=%v), want Created=1 needRestart=true nil err", res2, needRestart2, err2)
		}
		var traf xray.ClientTraffic
		if err := database.GetDB().Where("email = ?", failEmail).First(&traf).Error; err != nil || traf.Up != 99 || traf.Down != 111 {
			t.Fatalf("committed traffic = (%+v, %v), want up=99 down=111", traf, err)
		}
	})
}

func TestImportClientsConcurrentInboundDeleteDuringRejection(t *testing.T) {
	hour := time.Date(2026, 11, 20, 14, 0, 0, 0, time.UTC)

	t.Run("inbound deleted before final tx with concurrent traffic leaves zero partial state", func(t *testing.T) {
		setupBulkDB(t)
		ResetTrafficLedgerForTest()
		t.Cleanup(ResetTrafficLedgerForTest)
		spy := &recordingLocalRuntime{}
		installRecordingRuntime(t, spy)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 26115, model.VLESS, `{"clients":[]}`)
		const email = "conc-del-before-tx@example"

		testHookImportBeforeFinalTx = func() {
			if _, err := inboundSvc.DelInbound(ib.Id); err != nil {
				t.Errorf("DelInbound: %v", err)
			}
			RecordTrafficDelta(hour, 0, email, "", 40, 80)
		}
		t.Cleanup(func() { testHookImportBeforeFinalTx = nil })

		res, needRestart, err := svc.ImportClients(inboundSvc, []ClientCreatePayload{{
			Client:     model.Client{Email: email, SubID: "sub-cdbt", Enable: true, ID: "12121212-1212-1212-1212-121212121212"},
			InboundIds: []int{ib.Id},
			Traffic:    &ClientPortableTraffic{Up: 1, Down: 2},
			Account:    &ClientAccountPortable{Name: "cdbt-acct", Enable: true},
			LandingTag: "to-exit-a",
		}})
		if !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
			t.Fatalf("ImportClients err = %v, want ErrLandingTagReassignmentWithHistory", err)
		}
		if res.Created != 0 || needRestart {
			t.Fatalf("ImportClients = (%+v, needRestart=%v), want Created=0 needRestart=false", res, needRestart)
		}
		if ops := spy.snapshotOps(); len(ops) != 0 {
			t.Fatalf("rejected import pushed runtime ops: %+v", ops)
		}
		assertNoPartialImportState(t, inboundSvc, 0, []string{email}, []string{"cdbt-acct"})
		var links int64
		if err := database.GetDB().Model(&model.ClientInbound{}).Where("inbound_id = ?", ib.Id).Count(&links).Error; err != nil {
			t.Fatal(err)
		}
		if links != 0 {
			t.Fatalf("stale ClientInbound rows left after deleted inbound: %d", links)
		}
	})

	t.Run("missing sibling inbound deleted concurrently skips item with zero partial attach on surviving inbound", func(t *testing.T) {
		setupBulkDB(t)
		spy := &recordingLocalRuntime{}
		installRecordingRuntime(t, spy)

		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib1 := mkInbound(t, 26122, model.VLESS, `{"clients":[]}`)
		ib2 := mkInbound(t, 26123, model.VLESS, `{"clients":[]}`)
		const email = "conc-del-sibling@example"

		testHookImportBeforeFinalTx = func() {
			if _, err := inboundSvc.DelInbound(ib2.Id); err != nil {
				t.Errorf("DelInbound sibling: %v", err)
			}
		}
		t.Cleanup(func() { testHookImportBeforeFinalTx = nil })

		res, needRestart, err := svc.ImportClients(inboundSvc, []ClientCreatePayload{{
			Client:     model.Client{Email: email, SubID: "sub-cds", Enable: true, ID: "12121212-1212-1212-1212-121212121213"},
			InboundIds: []int{ib1.Id, ib2.Id},
			Account:    &ClientAccountPortable{Name: "cds-acct", Enable: true},
			LandingTag: "to-exit-a",
		}})
		if err != nil {
			t.Fatalf("ImportClients err = %v, want nil with skipped item", err)
		}
		if res.Created != 0 || len(res.Skipped) != 1 || res.Skipped[0].Email != email || needRestart {
			t.Fatalf("ImportClients = (%+v, needRestart=%v), want Created=0 Skipped=[%s] needRestart=false", res, needRestart, email)
		}
		if ops := spy.snapshotOps(); len(ops) != 0 {
			t.Fatalf("skipped item pushed runtime ops: %+v", ops)
		}
		assertNoPartialImportState(t, inboundSvc, ib1.Id, []string{email}, []string{"cds-acct"})
	})

	t.Run("inbound deleted mid-BulkDelete cleans record and stale links cleanly", func(t *testing.T) {
		setupBulkDB(t)
		svc := &ClientService{}
		inboundSvc := &InboundService{}
		ib := mkInbound(t, 26124, model.VLESS, `{"clients":[]}`)
		const email = "conc-del-mid-bd@example"
		if _, err := svc.Create(inboundSvc, &ClientCreatePayload{
			Client:     model.Client{Email: email, SubID: "sub-cdbd", Enable: true, ID: "13131313-1313-1313-1313-131313131313"},
			InboundIds: []int{ib.Id},
		}); err != nil {
			t.Fatal(err)
		}

		testHookBulkDeleteBeforeInboundFanout = func() {
			if err := database.GetDB().Delete(&model.Inbound{}, ib.Id).Error; err != nil {
				t.Errorf("delete inbound mid-BulkDelete: %v", err)
			}
		}
		t.Cleanup(func() { testHookBulkDeleteBeforeInboundFanout = nil })

		res, _, err := svc.BulkDelete(inboundSvc, []string{email}, false)
		if err != nil || res.Deleted != 1 || len(res.Skipped) != 0 {
			t.Fatalf("BulkDelete = (%+v, %v), want deleted=1 nil err", res, err)
		}
		t.Cleanup(func() { withdrawClientTombstones(email) })
		assertNoPartialImportState(t, inboundSvc, 0, []string{email}, nil)
		var links int64
		if err := database.GetDB().Model(&model.ClientInbound{}).Where("inbound_id = ?", ib.Id).Count(&links).Error; err != nil {
			t.Fatal(err)
		}
		if links != 0 {
			t.Fatalf("stale ClientInbound rows left after mid-BulkDelete deleted inbound: %d", links)
		}
	})
}

func TestImportClientsRejectAfterMultiInboundAttachLeavesNoHalfImport(t *testing.T) {
	hour := time.Date(2026, 11, 20, 15, 0, 0, 0, time.UTC)
	setupBulkDB(t)
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	spy := &recordingLocalRuntime{}
	installRecordingRuntime(t, spy)

	svc := &ClientService{}
	inboundSvc := &InboundService{}
	ib1 := mkInbound(t, 26116, model.VLESS, `{"clients":[]}`)
	ib2 := mkInbound(t, 26117, model.VLESS, `{"clients":[]}`)

	const attachedEmail = "multi-attach-reject@example"
	const orphanEmail = "multi-orphan-reject@example"

	// Inject pending traffic INSIDE the single transaction after ib1 & ib2 are written,
	// forcing the post-attach re-check inside the tx to abort and roll back everything.
	testHookImportInTxAfterAttach = func() {
		RecordTrafficDelta(hour, 0, attachedEmail, "", 120, 240)
	}
	t.Cleanup(func() { testHookImportInTxAfterAttach = nil })

	res, needRestart, err := svc.ImportClients(inboundSvc, []ClientCreatePayload{
		{
			Client:     model.Client{Email: attachedEmail, SubID: "sub-multi-a", Enable: true, ID: "14141414-1414-1414-1414-141414141414"},
			InboundIds: []int{ib1.Id, ib2.Id},
			Traffic:    &ClientPortableTraffic{Up: 9, Down: 10},
			Account:    &ClientAccountPortable{Name: "multi-acct", Enable: true},
			LandingTag: "to-exit-a",
		},
		{
			Client:     model.Client{Email: orphanEmail, SubID: "sub-multi-o", Enable: true, ID: "15151515-1515-1515-1515-151515151515"},
			Traffic:    &ClientPortableTraffic{Up: 11, Down: 12},
			Account:    &ClientAccountPortable{Name: "multi-acct", Enable: true},
			LandingTag: "to-exit-b",
		},
	})
	if !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
		t.Fatalf("ImportClients err = %v, want ErrLandingTagReassignmentWithHistory", err)
	}
	if res.Created != 0 || needRestart {
		t.Fatalf("ImportClients = (%+v, needRestart=%v), want Created=0 needRestart=false", res, needRestart)
	}
	if ops := spy.snapshotOps(); len(ops) != 0 {
		t.Fatalf("rolled-back multi-inbound import pushed runtime ops: %+v", ops)
	}
	assertNoPartialImportState(t, inboundSvc, ib1.Id, []string{attachedEmail, orphanEmail}, []string{"multi-acct"})
	assertNoPartialImportState(t, inboundSvc, ib2.Id, []string{attachedEmail, orphanEmail}, []string{"multi-acct"})
	if isClientEmailTombstoned(attachedEmail) {
		t.Fatal("atomic rollback left attachedEmail tombstone active")
	}
	hasHist, hErr := clientHasTrafficHistory(database.GetDB(), attachedEmail)
	if hErr != nil || !hasHist {
		t.Fatalf("concurrent traffic history lost after multi-inbound rollback: hasHist=%v err=%v", hasHist, hErr)
	}
}
