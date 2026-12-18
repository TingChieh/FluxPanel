package service

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"

	"github.com/mattn/go-sqlite3"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const auditReadNoiseRows = 2000

// countAuditRowsRead sums rows GORM scans into Go from access_audit_* queries.
func countAuditRowsRead(t *testing.T) *int64 {
	t.Helper()
	var n int64
	err := database.GetDB().Callback().Query().After("gorm:query").Register("test:audit_rows_read", func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "access_audit_") {
			n += tx.Statement.RowsAffected
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return &n
}

func seedAuditReadNoise(t *testing.T) {
	t.Helper()
	db := database.GetDB()
	alerts := make([]model.AccessAuditAlert, 0, auditReadNoiseRows)
	daily := make([]model.AccessAuditDaily, 0, auditReadNoiseRows)
	ips := make([]model.AccessAuditClientIP, 0, auditReadNoiseRows)
	for i := range auditReadNoiseRows {
		email := fmt.Sprintf("noise-%03d", i%400)
		date := []string{"2026-11-18", "2026-11-19"}[i%2]
		alerts = append(alerts, model.AccessAuditAlert{
			CreatedAt: int64(1000 + i), Date: date, Email: email, AlertType: AuditAlertSensitiveDomain,
			Severity: AuditRiskWarn, RuleName: "noise-rule", Target: fmt.Sprintf("n%d.example", i), HitCount: 1,
		})
		daily = append(daily, model.AccessAuditDaily{
			Date: date, Email: email, RootDomain: fmt.Sprintf("n%d.example", i), Domain: fmt.Sprintf("n%d.example", i),
			Port: 443, Category: AuditCatOther, HitCount: 1,
		})
		ips = append(ips, model.AccessAuditClientIP{
			Date: date, Email: email, SrcIP: fmt.Sprintf("10.%d.%d.1", i/250, i%250), Subnet: "10.0.0.0/8", HitCount: 1,
		})
	}
	for _, rows := range []any{&alerts, &daily, &ips} {
		if err := db.CreateInBatches(rows, 500).Error; err != nil {
			t.Fatal(err)
		}
	}
}

func TestAccessAuditIdentityReadsSkipUnrelatedRows(t *testing.T) {
	initAuditTestDB(t)
	db := database.GetDB()
	alice := seedAuditLogicalAccount(t, "alice", map[string]string{"alice__exit-a": "a", "alice__exit-b": "b", "alice__exit-ü": "c"})
	seedAuditReadNoise(t)
	relevant := []any{
		&model.AccessAuditAlert{
			CreatedAt: 100, Date: "2026-11-19", Email: formatAuditAccountKey(alice.Id), AlertType: AuditAlertSensitiveDomain,
			Severity: AuditRiskHigh, RuleName: "r1", Target: "x.example", HitCount: 3,
		},
		&model.AccessAuditAlert{
			CreatedAt: 200, Date: "2026-11-19", Email: "alice__exit-a", AlertType: AuditAlertSensitiveDomain,
			Severity: AuditRiskWarn, RuleName: "r1", Target: "x.example", HitCount: 5,
		},
		&model.AccessAuditAlert{
			CreatedAt: 50, Date: "2026-11-18", Email: "ALICE__EXIT-B", AlertType: AuditAlertSensitiveDomain,
			Severity: AuditRiskWarn, RuleName: "r2", Target: "y.example", HitCount: 2,
		},
		&model.AccessAuditDaily{Date: "2026-11-19", Email: "alice__exit-a", RootDomain: "github.com", Domain: "github.com", Port: 443, Category: AuditCatAIDev, HitCount: 4},
		&model.AccessAuditDaily{Date: "2026-11-18", Email: "ALICE__EXIT-B", RootDomain: "github.com", Domain: "github.com", Port: 443, Category: AuditCatAIDev, HitCount: 6},
		&model.AccessAuditDaily{Date: "2026-11-19", Email: "ALICE__EXIT-Ü", RootDomain: "github.com", Domain: "api.github.com", Port: 443, Category: AuditCatAIDev, HitCount: 5},
		&model.AccessAuditClientIP{Date: "2026-11-19", Email: "alice__exit-a", SrcIP: "198.51.100.7", Subnet: "198.51.100.0/24", HitCount: 4},
	}
	for _, row := range relevant {
		if err := db.Create(row).Error; err != nil {
			t.Fatal(err)
		}
	}
	read := countAuditRowsRead(t)
	svc := &AccessAuditService{}
	const maxRowsRead = 20

	alertSummary := func(alerts []model.AccessAuditAlert) string {
		parts := make([]string, len(alerts))
		for i, a := range alerts {
			parts[i] = fmt.Sprintf("%s/%s/%s sev=%d hits=%d", a.Date, a.Identity, a.Target, a.Severity, a.HitCount)
		}
		return strings.Join(parts, "; ")
	}
	aliceKey := formatAuditAccountKey(alice.Id)
	wantToday := "2026-11-19/" + aliceKey + "/x.example sev=2 hits=3"
	wantBoth := wantToday + "; 2026-11-18/" + aliceKey + "/y.example sev=1 hits=2"

	for _, tc := range []struct {
		name, date, want string
	}{
		{name: "with date", date: "2026-11-19", want: wantToday},
		{name: "without date", date: "", want: wantBoth},
	} {
		t.Run("GetAlerts "+tc.name, func(t *testing.T) {
			*read = 0
			alerts, err := svc.GetAlerts(tc.date, "alice", false, 50)
			if err != nil {
				t.Fatal(err)
			}
			if got := alertSummary(alerts); got != tc.want {
				t.Fatalf("alerts = %s, want %s", got, tc.want)
			}
			t.Logf("audit rows read: %d", *read)
			if *read > maxRowsRead {
				t.Fatalf("GetAlerts read %d audit rows, want <= %d", *read, maxRowsRead)
			}
		})
	}

	t.Run("GetClientDetail single user", func(t *testing.T) {
		*read = 0
		detail, err := svc.GetClientDetail("alice", "2026-11-19", 2, false, AuditAllSources)
		if err != nil {
			t.Fatal(err)
		}
		if detail.TotalHits != 15 || len(detail.Domains) != 1 || detail.Domains[0].HitCount != 15 {
			t.Fatalf("detail hits=%d domains=%+v, want 15 hits on github.com", detail.TotalHits, detail.Domains)
		}
		if len(detail.SourceIPs) != 1 || detail.SourceIPs[0].SrcIP != "198.51.100.7" {
			t.Fatalf("detail source IPs = %+v, want only 198.51.100.7", detail.SourceIPs)
		}
		if got := alertSummary(detail.Alerts); got != wantBoth {
			t.Fatalf("detail alerts = %s, want %s", got, wantBoth)
		}
		t.Logf("audit rows read: %d", *read)
		if *read > maxRowsRead {
			t.Fatalf("GetClientDetail read %d audit rows, want <= %d", *read, maxRowsRead)
		}
	})

	t.Run("GetAlerts global limit", func(t *testing.T) {
		*read = 0
		alerts, err := svc.GetAlerts("", "", false, 1)
		if err != nil {
			t.Fatal(err)
		}
		if got := alertSummary(alerts); got != wantToday {
			t.Fatalf("alerts = %s, want %s", got, wantToday)
		}
		t.Logf("audit rows read: %d", *read)
		if *read > maxRowsRead {
			t.Fatalf("global GetAlerts read %d audit rows, want <= %d", *read, maxRowsRead)
		}
	})
}

// A group's rank depends on all its rows, so a bounded read must not cut a
// group short or rank it by its best row alone.
func TestGetAlertsGlobalLimitRanksMergedGroups(t *testing.T) {
	initAuditTestDB(t)
	db := database.GetDB()
	alice := seedAuditLogicalAccount(t, "alice", map[string]string{"alice__exit-a": "a"})
	seedAuditLogicalAccount(t, "bob", map[string]string{"bob__exit-a": "a", "bob__exit-b": "b"})
	dave := seedAuditLogicalAccount(t, "dave", map[string]string{"dave__exit-a": "a"})
	rows := []model.AccessAuditAlert{
		// alice: an acked account/<id> row with an already-acked duplicate raw child stays acked.
		{CreatedAt: 900, Date: "2026-11-19", Email: formatAuditAccountKey(alice.Id), AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh, RuleName: "r", Target: "a.example", HitCount: 1, Acked: true},
		{CreatedAt: 900, Date: "2026-11-19", Email: "alice__exit-a", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh, RuleName: "r", Target: "a.example", HitCount: 1, Acked: true},
		// bob: an acked sibling raises the unacked group to high severity.
		{CreatedAt: 10, Date: "2026-11-18", Email: "bob__exit-a", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskWarn, RuleName: "r", Target: "b.example", HitCount: 1},
		{CreatedAt: 10, Date: "2026-11-18", Email: "bob__exit-b", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh, RuleName: "r", Target: "b.example", HitCount: 1, Acked: true},
		// dave: an unacked pre-binding child row reopens the acked canonical row and surfaces in onlyUnacked.
		{CreatedAt: 20, Date: "2026-11-18", Email: formatAuditAccountKey(dave.Id), AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh, RuleName: "r", Target: "d.example", HitCount: 2, Acked: true},
		{CreatedAt: 15, Date: "2026-11-18", Email: "dave__exit-a", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskWarn, RuleName: "r", Target: "d.example", HitCount: 1, Acked: false},
		{CreatedAt: 500, Date: "2026-11-19", Email: "carol", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskWarn, RuleName: "r", Target: "c.example", HitCount: 1},
	}
	if err := db.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	svc := &AccessAuditService{}
	for _, tc := range []struct {
		name        string
		onlyUnacked bool
		limit       int
		want        []string
	}{
		{name: "limit 1", limit: 1, want: []string{"d.example"}},
		{name: "limit 2", limit: 2, want: []string{"d.example", "b.example"}},
		{name: "limit 3", limit: 3, want: []string{"d.example", "b.example", "c.example"}},
		{name: "all", limit: 10, want: []string{"d.example", "b.example", "c.example", "a.example"}},
		{name: "only unacked", onlyUnacked: true, limit: 10, want: []string{"d.example", "b.example", "c.example"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			alerts, err := svc.GetAlerts("", "", tc.onlyUnacked, tc.limit)
			if err != nil {
				t.Fatal(err)
			}
			got := make([]string, len(alerts))
			for i, a := range alerts {
				got[i] = a.Target
			}
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("targets = %v, want %v", got, tc.want)
			}
			if alerts[0].Severity != AuditRiskHigh || alerts[0].HitCount != 2 || alerts[0].Acked {
				t.Fatalf("dave group = %+v, want unacked high severity with canonical 2 hits", alerts[0])
			}
			if len(alerts) > 1 && (alerts[1].Severity != AuditRiskHigh || alerts[1].HitCount != 2 || alerts[1].Acked) {
				t.Fatalf("bob group = %+v, want unacked high severity with 2 hits", alerts[1])
			}
		})
	}
}

func describeAlertRanks(alerts []model.AccessAuditAlert) string {
	parts := make([]string, len(alerts))
	for i, a := range alerts {
		parts[i] = fmt.Sprintf("%s acked=%t sev=%d", a.Target, a.Acked, a.Severity)
	}
	return strings.Join(parts, "; ")
}

// An ack plus a promotion committed between the group-bound query and the row reads
// must not surface the acked row nor push the promoted group behind the keyset cursor.
func TestGetAlertsReadsOneSnapshotUnderConcurrentAck(t *testing.T) {
	for _, tc := range []struct {
		name        string
		onlyUnacked bool
		shadowed    bool
	}{
		{name: "acked row between bound and detail read"},
		{name: "promoted group behind keyset cursor", onlyUnacked: true, shadowed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initAuditTestDB(t)
			db := database.GetDB()
			rows := []model.AccessAuditAlert{
				{CreatedAt: 800, Date: "2026-11-19", Email: "carol", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskWarn, RuleName: "r", Target: "a.example", HitCount: 1},
				{CreatedAt: 700, Date: "2026-11-19", Email: "dave", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskWarn, RuleName: "r", Target: "b.example", HitCount: 1},
			}
			if tc.shadowed {
				// Two accounts linked by a shared folded member share one SQL partition whose
				// aggregate bound (unacked, High, 900) outranks its Go-split groups (s1 acked,
				// s2 unacked Warn/10), forcing loadMergedAuditAlerts onto a second keyset page.
				s1 := seedAuditLogicalAccount(t, "alice", map[string]string{"shared-fold": "a"})
				s2 := seedAuditLogicalAccount(t, "alice-alt", map[string]string{"SHARED-FOLD": "b"})
				rows = append(rows,
					model.AccessAuditAlert{CreatedAt: 900, Date: "2026-11-19", Email: formatAuditAccountKey(s1.Id), AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh, RuleName: "r", Target: "s.example", HitCount: 1, Acked: true},
					model.AccessAuditAlert{CreatedAt: 10, Date: "2026-11-19", Email: formatAuditAccountKey(s2.Id), AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskWarn, RuleName: "r", Target: "s.example", HitCount: 1},
				)
			}
			if err := db.Create(&rows).Error; err != nil {
				t.Fatal(err)
			}
			a, b := rows[0], rows[1]
			mutated := false
			groupPages := 0
			err := db.Callback().Query().After("gorm:query").Register("test:concurrent_ack", func(tx *gorm.DB) {
				sql := tx.Statement.SQL.String()
				if !strings.Contains(sql, auditAlertsTable) || !strings.Contains(sql, "GROUP BY") {
					return
				}
				groupPages++
				if mutated {
					return
				}
				mutated = true
				if err := database.GetDB().Transaction(func(w *gorm.DB) error {
					if err := w.Model(&model.AccessAuditAlert{}).Where("id = ?", a.Id).Update("acked", true).Error; err != nil {
						return err
					}
					return w.Model(&model.AccessAuditAlert{}).Where("id = ?", b.Id).
						Updates(map[string]any{"severity": AuditRiskHigh, "created_at": 950}).Error
				}); err != nil {
					t.Errorf("concurrent ack: %v", err)
				}
			})
			if err != nil {
				t.Fatal(err)
			}

			alerts, err := (&AccessAuditService{}).GetAlerts("", "", tc.onlyUnacked, 1)
			if err != nil {
				t.Fatal(err)
			}
			if !mutated {
				t.Fatal("the concurrent ack never ran")
			}
			if tc.shadowed && groupPages < 2 {
				t.Fatalf("expected multi-page keyset scan, got %d group query(ies)", groupPages)
			}
			before := "a.example acked=false sev=1"
			after := "b.example acked=false sev=2"
			if got := describeAlertRanks(alerts); got != before && got != after {
				t.Fatalf("alerts = %q, want the pre-ack %q or post-ack %q snapshot", got, before, after)
			}
		})
	}
}

// One hot target shared by thousands of identities must not expand every identity's rows.
func TestGetAlertsGlobalLimitBoundsHotTarget(t *testing.T) {
	for _, tc := range []struct{ name, format string }{
		{name: "ascii identities", format: "user-%04d"},
		{name: "non-ascii identities", format: "用户-%04d"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initAuditTestDB(t)
			alerts := make([]model.AccessAuditAlert, 0, auditReadNoiseRows)
			for i := range auditReadNoiseRows {
				alerts = append(alerts, model.AccessAuditAlert{
					CreatedAt: int64(1000 + i), Date: "2026-11-19", Email: fmt.Sprintf(tc.format, i), AlertType: AuditAlertSensitiveDomain,
					Severity: AuditRiskWarn, RuleName: "hot-rule", Target: "hot.example", HitCount: 1,
				})
			}
			if err := database.GetDB().CreateInBatches(&alerts, 500).Error; err != nil {
				t.Fatal(err)
			}
			read := countAuditRowsRead(t)

			got, err := (&AccessAuditService{}).GetAlerts("2026-11-19", "", false, 1)
			if err != nil {
				t.Fatal(err)
			}
			want := fmt.Sprintf(tc.format, auditReadNoiseRows-1)
			if len(got) != 1 || got[0].Email != want || got[0].HitCount != 1 {
				t.Fatalf("alerts = %+v, want only %s with 1 hit", got, want)
			}
			t.Logf("audit rows read: %d", *read)
			if *read > 5 {
				t.Fatalf("GetAlerts read %d audit rows for limit 1, want <= 5", *read)
			}
		})
	}
}

// SQLite's lower() folds ASCII only; splitting JOSÉ from josé would rank the merged
// group by its parts and return carol first.
func TestGetAlertsGlobalLimitMergesUnicodeCaseVariants(t *testing.T) {
	initAuditTestDB(t)
	rows := []model.AccessAuditAlert{
		{CreatedAt: 10, Date: "2026-11-19", Email: "JOSÉ", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh, RuleName: "r", Target: "x.example", HitCount: 2, Acked: true},
		{CreatedAt: 10, Date: "2026-11-19", Email: "josé", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskWarn, RuleName: "r", Target: "x.example", HitCount: 3},
		{CreatedAt: 500, Date: "2026-11-19", Email: "carol", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskWarn, RuleName: "r", Target: "x.example", HitCount: 1},
	}
	if err := database.GetDB().Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	got, err := (&AccessAuditService{}).GetAlerts("", "", false, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Identity != "raw/josé" || got[0].Acked || got[0].Severity != AuditRiskHigh || got[0].HitCount != 5 {
		t.Fatalf("alerts = %+v, want raw/josé unacked high with 5 hits", got)
	}
}

var auditProbeVisits atomic.Int64

// The probe driver shadows each audit table with a TEMP view whose filter counts every
// row SQLite visits; simple views are flattened, so the real indexes still drive the plan.
func init() {
	sql.Register("sqlite3_audit_probe", &sqlite3.SQLiteDriver{ConnectHook: func(c *sqlite3.SQLiteConn) error {
		if err := database.RegisterSQLiteFunctions(c); err != nil {
			return err
		}
		if err := c.RegisterFunc("audit_probe_visit", func() bool { auditProbeVisits.Add(1); return true }, false); err != nil {
			return err
		}
		for _, table := range []string{auditAlertsTable, auditDailiesTable, auditClientIPsTable} {
			if _, err := c.Exec(fmt.Sprintf("CREATE TEMP VIEW %[1]s AS SELECT * FROM main.%[1]s WHERE audit_probe_visit()", table), nil); err != nil {
				return err
			}
		}
		return nil
	}})
}

func openAuditProbeDB(t *testing.T, path string) *gorm.DB {
	t.Helper()
	probe, err := gorm.Open(sqlite.New(sqlite.Config{DriverName: "sqlite3_audit_probe", DSN: path}), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := probe.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return probe
}

func TestAccessAuditIdentityReadsBoundSQLiteRowsVisited(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x-ui.db")
	dbtest.InitDB(t, path)
	db := database.GetDB()
	const date = "2026-11-19"
	var alerts []model.AccessAuditAlert
	var daily []model.AccessAuditDaily
	var ips []model.AccessAuditClientIP
	for i := range auditReadNoiseRows {
		// Unrelated identities share the target's case-variant prefix or are non-ASCII.
		email := []string{"用户-%04d", "zoë-%04d", "ZOË%04d", "noise-%04d"}[i%4]
		email = fmt.Sprintf(email, i)
		alerts = append(alerts, model.AccessAuditAlert{
			CreatedAt: int64(1000 + i), Date: date, Email: email, AlertType: AuditAlertSensitiveDomain,
			Severity: AuditRiskWarn, RuleName: "noise-rule", Target: "n.example", HitCount: 1,
		})
		daily = append(daily, model.AccessAuditDaily{Date: date, Email: email, RootDomain: "n.example", Domain: "n.example", Port: 443, Category: AuditCatOther, HitCount: 1})
		ips = append(ips, model.AccessAuditClientIP{Date: date, Email: email, SrcIP: fmt.Sprintf("10.%d.%d.1", i/250, i%250), Subnet: "10.0.0.0/8", HitCount: 1})
	}
	for _, spelling := range []string{"ZOË", " zoë", "Zoë　"} {
		alerts = append(alerts, model.AccessAuditAlert{
			CreatedAt: 5000, Date: date, Email: spelling, AlertType: AuditAlertSensitiveDomain,
			Severity: AuditRiskHigh, RuleName: "r", Target: "x.example", HitCount: 2,
		})
		daily = append(daily, model.AccessAuditDaily{Date: date, Email: spelling, RootDomain: "github.com", Domain: "github.com", Port: 443, Category: AuditCatAIDev, HitCount: 4})
		ips = append(ips, model.AccessAuditClientIP{Date: date, Email: spelling, SrcIP: "198.51.100.7", Subnet: "198.51.100.0/24", HitCount: 1})
	}
	for _, rows := range []any{&alerts, &daily, &ips} {
		if err := db.CreateInBatches(rows, 500).Error; err != nil {
			t.Fatal(err)
		}
	}
	probe := openAuditProbeDB(t, path)
	svc := &AccessAuditService{}
	const maxVisits = 150
	cfg := svc.GetConfig()
	cfg.AdminTestClients = []string{"noise-0007"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}
	cfg = svc.GetConfig()

	for _, query := range []string{"zoë", "noise-0003", "用户-0000"} {
		t.Run("GetAlerts "+query, func(t *testing.T) {
			auditProbeVisits.Store(0)
			var got []model.AccessAuditAlert
			err := database.ReadSnapshot(probe, func(tx *gorm.DB) (err error) {
				got, err = readAuditAlerts(tx, "", query, false, 1)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 {
				t.Fatalf("alerts = %+v, want 1 alert", got)
			}
			if query == "zoë" && got[0].HitCount != 6 {
				t.Fatalf("zoë alert = %+v, want the three spellings merged into 6 hits", got[0])
			}
			visits := auditProbeVisits.Load()
			t.Logf("SQLite audit rows visited (GetAlerts): %d", visits)
			if visits > maxVisits {
				t.Fatalf("GetAlerts visited %d audit rows in SQLite, want <= %d", visits, maxVisits)
			}
		})

		t.Run("GetClientDetail "+query, func(t *testing.T) {
			auditProbeVisits.Store(0)
			var detail AuditClientDetailResponse
			err := database.ReadSnapshot(probe, func(tx *gorm.DB) (err error) {
				detail, err = svc.readClientDetail(tx, cfg, nil, query, date, 1, false, AuditAllSources)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			wantHits, wantAlerts := int64(1), 1
			if query == "zoë" {
				wantHits, wantAlerts = 12, 1
			}
			if detail.TotalHits != wantHits || len(detail.Alerts) != wantAlerts {
				t.Fatalf("detail hits=%d alerts=%+v, want %d hits and %d alert", detail.TotalHits, detail.Alerts, wantHits, wantAlerts)
			}
			if query == "zoë" && detail.Alerts[0].HitCount != 6 {
				t.Fatalf("zoë alert = %+v, want the three spellings merged into 6 hits", detail.Alerts[0])
			}
			visits := auditProbeVisits.Load()
			t.Logf("SQLite audit rows visited (GetClientDetail): %d", visits)
			if visits > maxVisits {
				t.Fatalf("GetClientDetail visited %d audit rows in SQLite, want <= %d", visits, maxVisits)
			}
		})
	}
}

// The index walk must return exactly the stored spellings Go folds into each query.
func TestAuditEmailSpellingsMatchesGoFold(t *testing.T) {
	initAuditTestDB(t)
	stored := []string{
		"kim", "KIM", "Kim", "\tkim\n", "kim ", "　Kim ", "kimx", "ki", "k im",
		"İstanbul", "istanbul", "ıstanbul", "ISTANBUL", "\xffkim", "�kim", "zoë", "ZOË", "zoe",
	}
	for i, email := range stored {
		row := model.AccessAuditDaily{Date: "2026-11-19", Email: email, RootDomain: "x.example", Domain: fmt.Sprintf("d%d.example", i), Port: 443, HitCount: 1}
		if err := database.GetDB().Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, folds := range [][]string{{"kim"}, {"istanbul", "zoë"}, {"�kim"}, {"nobody"}} {
		t.Run(strings.Join(folds, ","), func(t *testing.T) {
			got, err := auditEmailSpellings(database.GetDB(), auditDailiesTable, folds)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			for _, email := range stored {
				if slices.Contains(folds, auditIdentityFold(email)) {
					want = append(want, email)
				}
			}
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("spellings = %q, want %q", got, want)
			}
		})
	}
}
