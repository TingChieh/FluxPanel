package service

import (
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

func TestRenewalShadowLegacyComparison(t *testing.T) {
	svc := &InboundService{}
	for i, tc := range []struct {
		name         string
		days         int
		remote       bool
		spent, group int
	}{
		{"remote", 1, true, 1, 100}, {"partial", 95, false, 0, 100}, {"local", 1, false, 1, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupBulkDB(t)
			db := database.GetDB()
			end := time.Now().AddDate(0, 0, -tc.days).UnixMilli()
			clients := []model.Client{{Email: tc.name, ID: "33333333-3333-3333-3333-333333333333", Enable: true, Reset: 30, ResetMax: 2, ExpiryTime: end, Group: tc.name}}
			ib := mkInbound(t, 30220+i, model.VLESS, clientsSettings(t, clients))
			if tc.remote {
				if err := db.Model(ib).Update("node_id", 1).Error; err != nil {
					t.Fatal(err)
				}
			}
			if err := svc.clientService.SyncInbound(nil, ib.Id, clients); err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&xray.ClientTraffic{Email: tc.name, InboundId: ib.Id, Enable: true, Reset: 30, ResetMax: 2, ExpiryTime: end, Up: 80, Down: 20}).Error; err != nil {
				t.Fatal(err)
			}
			if _, _, err := svc.autoRenewClients(db, newTrafficMutationBatch()); err != nil {
				t.Fatal(err)
			}
			var row xray.ClientTraffic
			if err := db.Where("email=?", tc.name).First(&row).Error; err != nil {
				t.Fatal(err)
			}
			groups, err := svc.clientService.ListGroups()
			if err != nil {
				t.Fatal(err)
			}
			group := int64(-1)
			for _, g := range groups {
				if g.Name == tc.name {
					group = g.TrafficUsed
				}
			}
			seed := replaySeed(end, "A")
			seed.Members[0].Child.Live = RenewalBytes{80, 20}
			seed.Members[0].Child.Lifetime = RenewalBytes{80, 20}
			if !tc.remote {
				seed.Inbounds[0].Node = 0
				seed.Contracts[0].Role = "local"
			}
			s := shadowFixture(t, seed, end-1)
			result := applyShadow(t, s, time.Now().UnixMilli(), tick("cycle"))
			total := shadowGroup(t, s)
			t.Logf("legacy spent/group %d/%d, shadow %d/%d", row.ResetCount, group, result.Spent, total.Up+total.Down)
			if result.Spent != int64(tc.spent) || total.Up+total.Down != int64(tc.group) || total != (RenewalBytes{80, 20}) {
				t.Errorf("shadow spent/group = %d/%+v want %d/%d", result.Spent, total, tc.spent, tc.group)
			}
			var events int64
			if err := db.Table("lifecycle_event").Count(&events).Error; err != nil || events != 0 {
				t.Fatalf("live events %d: %v", events, err)
			}
			var current xray.ClientTraffic
			if err := db.Where("email=?", tc.name).First(&current).Error; err != nil || current != row || row.ResetCount != []int{0, 2, 1}[i] || group != []int64{100, 100, 0}[i] {
				t.Fatalf("legacy changed %+v -> %+v, group %d: %v", row, current, group, err)
			}
		})
	}
}
