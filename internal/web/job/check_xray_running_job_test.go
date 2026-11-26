package job

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

func countLogs(substr string) int {
	n := 0
	for _, line := range logger.GetLogs(10000, "DEBUG") {
		if strings.Contains(line, "ERROR") && strings.Contains(line, substr) {
			n++
		}
	}
	return n
}

// A template the panel refuses keeps the core down, and the watchdog retries every few seconds;
// the same refusal must reach the log once, not on every retry.
func TestCheckXrayRunningJobLogsAnUnchangedRestartFailureOnce(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	const entry = `regexp:(?:g$|c){2,1000}`
	template := `{"outbounds":[{"protocol":"freedom","tag":"direct"}],
		"routing":{"rules":[{"type":"field","user":["` + entry + `"],"outboundTag":"direct"}]}}`
	if err := database.GetDB().Create(&model.Setting{Key: "xrayTemplateConfig", Value: template}).Error; err != nil {
		t.Fatal(err)
	}
	if err := (&service.XrayService{}).RestartXray(true); err == nil {
		t.Fatal("the refused template started the core")
	}
	before := countLogs(entry)
	j := NewCheckXrayRunningJob()
	for range 6 {
		j.Run()
	}
	if got := countLogs(entry) - before; got != 1 {
		t.Fatalf("three failed restarts logged the refusal %d times, want once", got)
	}
}
