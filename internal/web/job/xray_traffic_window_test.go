package job

import (
	"os"
	"path/filepath"
	goruntime "runtime"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/web/service"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// A sample booked late holds the bytes of its own poll interval. Dividing them by the time
// until the booking showed a fraction of the real speed, and the next poll several times it.
func TestXrayTrafficRunMeasuresSpeedOverTheCollectionInterval(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("the fake core is a shell script")
	}
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	const email = "late@example.test"
	if err := database.GetDB().Create(&xray.ClientTraffic{Email: email, Enable: true}).Error; err != nil {
		t.Fatal(err)
	}
	service.ResetLiveSpeedsForTest()
	t.Cleanup(service.ResetLiveSpeedsForTest)
	service.ResetTrafficLedgerForTest()
	t.Cleanup(service.ResetTrafficLedgerForTest)

	t.Setenv("XUI_BIN_FOLDER", t.TempDir())
	t.Setenv("XUI_LOG_FOLDER", t.TempDir())
	if err := os.WriteFile(xray.GetBinaryPath(), []byte("#!/bin/sh\n[ \"$1\" = -c ] && exec sleep 60\necho 'Xray 26.11.9 (fake)'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	core := xray.NewTestProcess(&xray.Config{}, filepath.Join(t.TempDir(), "config.json"))
	if err := core.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Stop() })
	t.Cleanup(service.SetXrayProcessForTest(core))

	job := NewXrayTrafficJob()
	sample, err := service.BeginXrayTrafficSample(xray.NewLandingResolver(nil))
	if err != nil {
		t.Fatal(err)
	}
	sample.Clients = []*xray.ClientTraffic{{Email: email, Up: 5000}}
	sample.CollectedAt = time.Now().Add(-30 * time.Second)
	job.lastPollAt = sample.CollectedAt.Add(-5 * time.Second)
	job.pending = sample
	job.Run()

	if got := service.GetLiveSpeedSnapshot(time.Now()).Users[email]; got != (service.LiveSpeed{Up: 1000}) {
		t.Errorf("live speed = %+v, want 5000 bytes over the 5s they were collected in", got)
	}
	if !job.lastPollAt.Equal(sample.CollectedAt) {
		t.Errorf("the next interval starts at %v, want the collection at %v", job.lastPollAt, sample.CollectedAt)
	}
}
