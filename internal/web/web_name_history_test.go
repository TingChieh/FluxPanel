package web

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/global"
	"github.com/TingChieh/FluxPanel/internal/web/service"
	"github.com/TingChieh/FluxPanel/internal/web/service/panel"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

// An ingest request served before the stored names are loaded would file the lines under the
// raw core name and move the cursor past them for good.
func TestPanelServesNoRequestBeforeTheNameHistoryIsLoaded(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XUI_DB_FOLDER", dir)
	t.Setenv("XUI_BIN_FOLDER", dir)
	t.Setenv("XUI_PORT", "")
	dbtest.InitDB(t, filepath.Join(dir, "x-ui.db"))
	t.Cleanup(func() { xray.SetInboundNamesSince(time.Time{}) })
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	settings := &service.SettingService{}
	must(settings.SetListen("127.0.0.1"))
	must(settings.SetPort(0))
	logPath := filepath.Join(dir, "access.log")
	must(os.WriteFile(xray.GetConfigPath(), fmt.Appendf(nil, `{"log":{"access":%q}}`, logPath), 0o600))
	must(os.WriteFile(logPath, []byte("2026/11/19 15:04:05.000000 from tcp:198.51.100.1:50001 accepted tcp:example.com:443 [in-early >> proxy] email: past/in-early\n"), 0o600))
	db := database.GetDB()
	must(db.Create(&model.CoreClientName{Email: "past", InboundTag: "in-early"}).Error)
	must(db.Create(&model.Setting{Key: "xrayInboundNamesSince", Value: "2024-01-01T00:00:00Z"}).Error)
	token, err := (&panel.ApiTokenService{}).Create("early", model.ApiScopeAdmin, 0)
	must(err)

	s := NewServer(nil)
	previous := global.GetWebServer()
	global.SetWebServer(s)
	t.Cleanup(func() { global.SetWebServer(previous) })
	ingest := func() (int, error) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+s.listener.Addr().String()+"/panel/api/audit/ingest", nil)
		if err != nil {
			return 0, err
		}
		req.Header.Set("Authorization", "Bearer "+token.Token)
		res, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			return 0, err
		}
		defer res.Body.Close()
		var body struct {
			Success bool
			Msg     string
			Obj     struct{ LinesProcessed int }
		}
		if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
			return 0, fmt.Errorf("HTTP %d: %w", res.StatusCode, err)
		}
		if !body.Success {
			return 0, fmt.Errorf("HTTP %d: %s", res.StatusCode, body.Msg)
		}
		return body.Obj.LinesProcessed, nil
	}

	// Runs on the starting goroutine, inside the first read of the stored names.
	loading := false
	must(db.Callback().Query().Before("gorm:query").Register("test:early_request", func(tx *gorm.DB) {
		if loading || tx.Statement.Table != "core_client_names" {
			return
		}
		loading = true
		if s.listener != nil {
			_, _ = ingest()
		}
	}))
	must(s.StartPanelOnly())
	t.Cleanup(func() {
		_ = s.StopPanelOnly()
		service.StopTrafficWriter()
	})
	if !loading {
		t.Fatal("the panel started without loading the stored names")
	}
	if _, err := ingest(); err != nil {
		t.Fatal(err)
	}
	var emails []string
	must(db.Model(&model.AccessAuditDaily{}).Pluck("email", &emails).Error)
	if len(emails) != 1 || emails[0] != "past" {
		t.Fatalf("the line was filed under %q, want [past]", emails)
	}
}
