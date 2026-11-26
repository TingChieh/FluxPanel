package job

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/service"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

func TestPeriodicTrafficResetJobDrivesParentAccountsAndSkipsBoundChildren(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	service.ResetTrafficLedgerForTest()

	const srvKey = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZTE="
	const cliKey = "YWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXowMTIzNDU="
	ib := &model.Inbound{
		UserId:   1,
		Enable:   true,
		Remark:   "in-20002",
		Listen:   "0.0.0.0",
		Port:     20002,
		Protocol: model.Shadowsocks,
		Tag:      "inbound-20002",
		Settings: fmt.Sprintf(`{"method":"2022-blake3-aes-256-gcm","password":%q,"network":"tcp,udp","clients":[]}`, srvKey),
	}
	if err := database.GetDB().Create(ib).Error; err != nil {
		t.Fatalf("create inbound: %v", err)
	}

	clientSvc := &service.ClientService{}
	inboundSvc := &service.InboundService{}
	accSvc := &service.AccountService{}

	// Child has hourly cycle, parent has daily cycle: hourly run must skip child.
	if _, err := clientSvc.Create(inboundSvc, &service.ClientCreatePayload{
		InboundIds: []int{ib.Id},
		Client:     model.Client{Email: "dave__exit-a", Password: cliKey, Enable: true, TrafficReset: "hourly"},
	}); err != nil {
		t.Fatalf("create child: %v", err)
	}
	acc, err := accSvc.Create(service.ClientAccountMutation{Name: "dave", TrafficReset: "daily"})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	if _, _, err := accSvc.BindClients(inboundSvc, clientSvc, acc.Id, service.ClientAccountBindRequest{Emails: []string{"dave__exit-a"}}); err != nil {
		t.Fatalf("bind: %v", err)
	}

	if _, _, err := inboundSvc.AddTraffic(nil, []*xray.ClientTraffic{{Email: "dave__exit-a", Up: 400, Down: 600}}, nil); err != nil {
		t.Fatalf("AddTraffic: %v", err)
	}
	if err := service.FlushTrafficLedger(); err != nil {
		t.Fatalf("FlushTrafficLedger: %v", err)
	}

	NewPeriodicTrafficResetJob("hourly", time.UTC).Run()
	var tr xray.ClientTraffic
	if err := database.GetDB().Where("email = ?", "dave__exit-a").First(&tr).Error; err != nil {
		t.Fatalf("query traffic after hourly: %v", err)
	}
	if tr.Up != 400 || tr.Down != 600 {
		t.Fatalf("hourly job must skip account-bound child, got up=%d down=%d", tr.Up, tr.Down)
	}

	NewPeriodicTrafficResetJob("daily", time.UTC).Run()
	if err := database.GetDB().Where("email = ?", "dave__exit-a").First(&tr).Error; err != nil {
		t.Fatalf("query traffic after daily: %v", err)
	}
	if tr.Up != 0 || tr.Down != 0 {
		t.Fatalf("daily account job must zero child counters, got up=%d down=%d", tr.Up, tr.Down)
	}
	var hourlyCount int64
	if err := database.GetDB().Model(&model.TrafficHourly{}).Where("email = ?", "dave__exit-a").Count(&hourlyCount).Error; err != nil || hourlyCount == 0 {
		t.Fatalf("traffic_hourlies must survive periodic account reset, count=%d err=%v", hourlyCount, err)
	}
}
