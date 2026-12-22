package job

import (
	"path/filepath"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// The core start stores the names it is given; a client added to a running core is only
// covered by this job, and must be even while the audit has no log to read.
func TestAccessAuditIngestJobStoresNamesIssuedAfterTheCoreStarted(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	t.Setenv("XUI_BIN_FOLDER", t.TempDir())
	xray.InboundIdentity("added-live", "in-live")
	NewAccessAuditIngestJob().Run()
	var count int64
	if err := database.GetDB().Model(&model.CoreClientName{}).
		Where("email = ? AND inbound_tag = ?", "added-live", "in-live").Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("stored %d rows for the live client, want 1", count)
	}
}
