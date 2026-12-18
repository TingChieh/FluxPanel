package service

import (
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

func failFirstBooking(t *testing.T, db *gorm.DB, sample *XrayTrafficSample) {
	t.Helper()
	if err := db.Exec(`CREATE TRIGGER fail_booking BEFORE UPDATE OF up ON client_traffics
		BEGIN SELECT RAISE(ABORT, 'busy during booking'); END`).Error; err != nil {
		t.Fatal(err)
	}
	if _, _, err := (&InboundService{}).AddXrayTrafficSample(sample); err == nil || !strings.Contains(err.Error(), "busy during booking") {
		t.Fatalf("expected booking failure, got %v", err)
	}
	if err := db.Exec("DROP TRIGGER fail_booking").Error; err != nil {
		t.Fatal(err)
	}
}

func TestXrayTrafficSampleResetKeepsHistoryAndOtherClients(t *testing.T) {
	db, newSample, _ := trafficSampleFixture(t)
	svc := &InboundService{}
	if err := db.Create(&xray.ClientTraffic{Email: "bob", Enable: true}).Error; err != nil {
		t.Fatal(err)
	}
	sample := newSample(19)
	sample.Clients = append(sample.Clients, &xray.ClientTraffic{Email: "bob", Up: 5})
	for _, tr := range sample.Traffics {
		tr.Up += 5
	}
	failFirstBooking(t, db, sample)
	if err := svc.ResetClientTrafficByEmail("alice"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, _, err := svc.AddXrayTrafficSample(sample); err != nil {
			t.Fatal(err)
		}
	}
	if alice, bob := readTraffic(t, db, "alice"), readTraffic(t, db, "bob"); alice.Up != 0 || bob.Up != 5 {
		t.Fatalf("retried usage alice=%d bob=%d, want 0 and 5", alice.Up, bob.Up)
	}
	for _, table := range []string{"inbounds", "outbound_traffics"} {
		var up int64
		if err := db.Table(table).Select("SUM(up)").Scan(&up).Error; err != nil || up != 24 {
			t.Fatalf("%s total=%d, want 24: %v", table, up, err)
		}
	}
	key := TrafficLedgerKey{HourBucket: sample.CollectedAt.UTC().Truncate(time.Hour).Unix(), Email: "alice", LandingTag: "to-exit-a"}
	if ledger := SnapshotPendingTraffic(); ledger[key].Up != 19 || len(ledger) != 2 {
		t.Errorf("unexpected historical usage: %v", ledger)
	}
	if len(sample.BookedClients()) != 1 || sample.BookedClients()[0].Email != "bob" {
		t.Error("only bob should receive a quota delta")
	}
	if _, _, err := svc.AddXrayTrafficSample(newSample(7)); err != nil {
		t.Fatal(err)
	}
	if got := readTraffic(t, db, "alice").Up; got != 7 {
		t.Fatalf("new usage=%d, want 7", got)
	}
}

func TestXrayTrafficSampleHostedRetry(t *testing.T) {
	for _, action := range []string{"reset", "recreate", "retain traffic and recreate", "delayed start"} {
		t.Run(action, func(t *testing.T) {
			db := initTrafficLedgerTestDB(t)
			resetTrafficWriterForTest(t)
			svc, clients := &InboundService{}, &ClientService{}
			ib := model.Inbound{Tag: "in-a", Port: 14611, Protocol: model.VLESS, Settings: `{"clients":[]}`, Enable: true, StreamSettings: `{"network":"tcp"}`}
			if err := db.Create(&ib).Error; err != nil {
				t.Fatal(err)
			}
			const email = "retry-client"
			create := func(id string) int {
				t.Helper()
				c := model.Client{Email: email, Enable: true, ID: id, ExpiryTime: -3600000}
				if _, err := clients.Create(svc, &ClientCreatePayload{Client: c, InboundIds: []int{ib.Id}}); err != nil {
					t.Fatal(err)
				}
				var rec model.ClientRecord
				if err := db.Where("email = ?", email).First(&rec).Error; err != nil {
					t.Fatal(err)
				}
				return rec.Id
			}
			first := create("44444444-4444-4444-4444-444444444444")
			acc := model.ClientAccount{Name: "family", Enable: true, ExpiryTime: -7200000}
			if action == "delayed start" {
				if err := db.Create(&acc).Error; err != nil {
					t.Fatal(err)
				}
				if err := db.Model(&model.ClientRecord{}).Where("id = ?", first).Update("account_id", acc.Id).Error; err != nil {
					t.Fatal(err)
				}
			}
			sample, err := BeginXrayTrafficSample(xray.NewLandingResolver(nil))
			if err != nil {
				t.Fatal(err)
			}
			sample.Clients = []*xray.ClientTraffic{{Email: email, Up: 19}}
			sample.CollectedAt = time.Now().Add(-10 * time.Minute)
			failFirstBooking(t, db, sample)
			switch action {
			case "reset":
				if _, err := clients.ResetTrafficByEmail(svc, email); err != nil {
					t.Fatal(err)
				}
			case "recreate", "retain traffic and recreate":
				if _, err := clients.Delete(svc, first, action == "retain traffic and recreate"); err != nil {
					t.Fatal(err)
				}
				if create("55555555-5555-5555-5555-555555555555") == first {
					t.Fatal("client not recreated")
				}
			}
			if _, _, err := svc.AddXrayTrafficSample(sample); err != nil {
				t.Fatal(err)
			}
			got := readTraffic(t, db, email)
			if action == "delayed start" {
				if err := db.First(&acc, acc.Id).Error; err != nil {
					t.Fatal(err)
				}
				at := sample.CollectedAt.UnixMilli()
				if got.Up != 19 || got.LastOnline != at || got.ExpiryTime != at+3600000 || acc.ExpiryTime != at+7200000 {
					t.Fatalf("collected=%d up=%d online=%d expiry=%d account expiry=%d", at, got.Up, got.LastOnline, got.ExpiryTime, acc.ExpiryTime)
				}
			} else if got.Up != 0 || got.ExpiryTime != -3600000 {
				t.Fatalf("old sample activated or charged a new quota: up=%d expiry=%d", got.Up, got.ExpiryTime)
			}
		})
	}
}

func TestXrayTrafficSampleResetBeforeFirstWrite(t *testing.T) {
	db, newSample, _ := trafficSampleFixture(t)
	sample := newSample(19)
	svc := &InboundService{}
	if err := svc.ResetClientTrafficByEmail("alice"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := svc.AddXrayTrafficSample(sample); err != nil {
		t.Fatal(err)
	}
	if up := readTraffic(t, db, "alice").Up; up != 0 {
		t.Fatalf("pre-reset sample charged %d bytes after a foreground reset", up)
	}
}
