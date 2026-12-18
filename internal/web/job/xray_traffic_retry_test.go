package job

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	stats "github.com/xtls/xray-core/app/stats/command"
	"google.golang.org/grpc"
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/global"
	"github.com/TingChieh/FluxPanel/internal/web/service"
	"github.com/TingChieh/FluxPanel/internal/web/websocket"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

type trafficRetryStats struct {
	stats.UnimplementedStatsServiceServer
	counter atomic.Int64
}

func (s *trafficRetryStats) QueryStats(_ context.Context, req *stats.QueryStatsRequest) (*stats.QueryStatsResponse, error) {
	keys := map[string]string{"inbound>>>": "retry-in", "outbound>>>": "retry-out", "user>>>": "retry@example"}
	value := s.counter.Load()
	name := req.Pattern + keys[req.Pattern] + ">>>traffic>>>"
	return &stats.QueryStatsResponse{Stat: []*stats.Stat{
		{Name: name + "uplink", Value: value},
		{Name: name + "downlink", Value: 2 * value},
	}}, nil
}

func startTrafficRetryStats(t *testing.T) (*trafficRetryStats, *grpc.Server, int) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	fake := new(trafficRetryStats)
	stats.RegisterStatsServiceServer(server, fake)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	return fake, server, lis.Addr().(*net.TCPAddr).Port
}

type trafficRetryWebServer struct {
	global.WebServer
	hub *websocket.Hub
}

func (s trafficRetryWebServer) GetWSHub() any { return s.hub }

func TestXrayTrafficRunFinishesCommittedSampleWhileStopped(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	db := database.GetDB()
	client := xray.ClientTraffic{Email: "offline@example.test", Enable: true, Total: 10}
	if err := db.Create(&client).Error; err != nil {
		t.Fatal(err)
	}

	type informPayload struct {
		Clients []*xray.ClientTraffic `json:"clientTraffics"`
	}
	informs := make(chan informPayload, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload informPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		informs <- payload
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	oldClient := externalInformClient
	externalInformClient = &fasthttp.Client{Dial: func(string) (net.Conn, error) {
		return net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
	}}
	t.Cleanup(func() { externalInformClient = oldClient })

	hub := websocket.NewHub()
	go hub.Run()
	t.Cleanup(hub.Stop)
	oldServer := global.GetWebServer()
	global.SetWebServer(trafficRetryWebServer{hub: hub})
	t.Cleanup(func() { global.SetWebServer(oldServer) })
	listener := websocket.NewClient("offline-retry")
	hub.Register(listener)
	deadline := time.Now().Add(time.Second)
	for hub.GetClientCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if hub.GetClientCount() != 1 {
		t.Fatal("WebSocket client did not register")
	}

	job := NewXrayTrafficJob()
	if err := job.settingService.SetExternalTrafficInformEnable(true); err != nil {
		t.Fatal(err)
	}
	if err := job.settingService.SetExternalTrafficInformURI("http://192.0.2.1/traffic"); err != nil {
		t.Fatal(err)
	}
	if err := job.settingService.SetRestartXrayOnClientDisable(true); err != nil {
		t.Fatal(err)
	}
	if job.xrayService.IsXrayRunning() {
		t.Fatal("test requires a stopped Xray")
	}
	wasRestartPending := job.xrayService.IsNeedRestartAndSetFalse()
	t.Cleanup(func() {
		job.xrayService.IsNeedRestartAndSetFalse()
		if wasRestartPending {
			job.xrayService.SetToNeedRestart()
		}
	})
	sample, err := service.BeginXrayTrafficSample(xray.NewLandingResolver(nil))
	if err != nil {
		t.Fatal(err)
	}
	sample.Clients = []*xray.ClientTraffic{{Email: client.Email, Up: 10}}
	job.pending = sample

	job.Run()
	job.Run()
	if err := db.First(&client, client.Id).Error; err != nil {
		t.Fatal(err)
	}
	if client.Up != 10 || client.Enable {
		t.Errorf("stored client has up=%d enabled=%t, want up=10 enabled=false", client.Up, client.Enable)
	}
	if !job.xrayService.IsNeedRestartAndSetFalse() {
		t.Error("restart was not queued after disabling a client with Xray stopped")
	}
	if len(informs) != 1 {
		t.Errorf("sent %d external reports, want 1", len(informs))
	} else if report := <-informs; len(report.Clients) != 1 || report.Clients[0].Email != client.Email || report.Clients[0].Up != 10 {
		t.Errorf("external report did not include the committed delta: %+v", report)
	}
	select {
	case data := <-listener.Send:
		var message struct {
			Type    websocket.MessageType `json:"type"`
			Payload map[string]string     `json:"payload"`
		}
		if err := json.Unmarshal(data, &message); err != nil || message.Type != websocket.MessageTypeInvalidate || message.Payload["type"] != string(websocket.MessageTypeInbounds) {
			t.Errorf("expected inbounds invalidation, got %s", data)
		}
	case <-time.After(time.Second):
		t.Error("committed disablement did not invalidate inbounds")
	}
}

func TestXrayTrafficPollRetriesRolledBackSample(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XUI_DB_FOLDER", dir)
	dbtest.InitDB(t, filepath.Join(dir, "x-ui.db"))
	db := database.GetDB()
	ib := model.Inbound{Tag: "retry-in", Protocol: model.VLESS, Enable: true, Settings: "{}"}
	if err := db.Create(&ib).Error; err != nil {
		t.Fatal(err)
	}
	ct := xray.ClientTraffic{Email: "retry@example", InboundId: ib.Id, Enable: true}
	if err := db.Create(&ct).Error; err != nil {
		t.Fatal(err)
	}

	fake, server, port := startTrafficRetryStats(t)
	api := new(xray.XrayAPI)
	if err := api.Init(port); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(api.Close)
	service.ResetTrafficLedgerForTest()
	t.Cleanup(service.ResetTrafficLedgerForTest)
	job := NewXrayTrafficJob()
	poll := func(counter int64) bool {
		fake.counter.Store(counter)
		sample, _, _ := job.pollTraffic(func() (*service.XrayTrafficSample, error) {
			sample, err := service.BeginXrayTrafficSample(xray.NewLandingResolver(nil))
			if err != nil {
				return nil, err
			}
			sample.Traffics, sample.Clients, sample.ClientInbounds, err = api.GetTraffic()
			return sample, err
		})
		return sample != nil
	}

	assertTotals := func(t *testing.T, up int64) {
		t.Helper()
		var inbound model.Inbound
		var client xray.ClientTraffic
		var outbound model.OutboundTraffics
		if err := db.First(&inbound, ib.Id).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.First(&client, ct.Id).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Where("tag = ?", "retry-out").Find(&outbound).Error; err != nil {
			t.Fatal(err)
		}
		var ledger service.TrafficDelta
		for _, d := range service.SnapshotPendingTraffic() {
			ledger.Up, ledger.Down = ledger.Up+d.Up, ledger.Down+d.Down
		}
		got := [8]int64{inbound.Up, inbound.Down, client.Up, client.Down, outbound.Up, outbound.Down, ledger.Up, ledger.Down}
		if want := [8]int64{up, 2 * up, up, 2 * up, up, 2 * up, up, 2 * up}; got != want {
			t.Errorf("inbound/client/outbound/ledger counters = %v, want %v", got, want)
		}
	}

	poll(200)
	assertTotals(t, 0)
	const fail = "test:rollback_xray_sample"
	blocked := false
	callback := db.Callback().Raw()
	if err := callback.Before("gorm:raw").Register(fail, func(tx *gorm.DB) {
		if strings.HasPrefix(tx.Statement.SQL.String(), "UPDATE client_traffics SET up =") {
			blocked = true
			_ = tx.AddError(errors.New("injected client traffic write failure"))
		}
	}); err != nil {
		t.Fatal(err)
	}
	poll(300)
	if !blocked {
		t.Fatal("failure injection did not reach the traffic write")
	}
	assertTotals(t, 0)
	if err := callback.Remove(fail); err != nil {
		t.Fatal(err)
	}

	// The core can be down while the writer recovers. Retry without a stats connection.
	api.Close()
	if !poll(300) {
		t.Fatal("pending sample did not commit while the collector was unavailable")
	}
	assertTotals(t, 100)
	if err := api.Init(port); err != nil {
		t.Fatal(err)
	}
	poll(300)
	assertTotals(t, 100)
	api.Close()
	server.Stop()
	fake, _, port = startTrafficRetryStats(t)
	if err := api.Init(port); err != nil {
		t.Fatal(err)
	}
	poll(30)
	assertTotals(t, 130)
	poll(40)
	assertTotals(t, 140)

	for i, mode := range []string{"error", "panic"} {
		t.Run("post-commit "+mode, func(t *testing.T) {
			const name = "test:fail_xray_lifecycle"
			reached := false
			query := db.Callback().Query()
			if err := query.After("gorm:query").Register(name, func(tx *gorm.DB) {
				if strings.Contains(tx.Statement.SQL.String(), "reset_max <= 0 or reset_count < reset_max") {
					reached = true
					if mode == "panic" {
						panic("injected traffic maintenance panic")
					}
					_ = tx.AddError(errors.New("injected traffic maintenance error"))
				}
			}); err != nil {
				t.Fatal(err)
			}
			counter := 50 + int64(i)*10
			ok := poll(counter)
			if err := query.Remove(name); err != nil {
				t.Fatal(err)
			}
			if !reached || !ok {
				t.Fatal("accounting should be acknowledged despite a failure in later maintenance")
			}
			assertTotals(t, 100+counter)
			poll(counter)
			assertTotals(t, 100+counter)
		})
	}
}
