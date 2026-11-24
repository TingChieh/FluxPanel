package service

import (
	"fmt"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/gorm"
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
	rows := []model.AccessAuditAlert{
		// alice: an acked account/<id> row shadows the unacked raw child row.
		{CreatedAt: 900, Date: "2026-11-19", Email: formatAuditAccountKey(alice.Id), AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh, RuleName: "r", Target: "a.example", HitCount: 1, Acked: true},
		{CreatedAt: 900, Date: "2026-11-19", Email: "alice__exit-a", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh, RuleName: "r", Target: "a.example", HitCount: 1},
		// bob: an acked sibling raises the unacked group to high severity.
		{CreatedAt: 10, Date: "2026-11-18", Email: "bob__exit-a", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskWarn, RuleName: "r", Target: "b.example", HitCount: 1},
		{CreatedAt: 10, Date: "2026-11-18", Email: "bob__exit-b", AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh, RuleName: "r", Target: "b.example", HitCount: 1, Acked: true},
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
		{name: "limit 1", limit: 1, want: []string{"b.example"}},
		{name: "limit 2", limit: 2, want: []string{"b.example", "c.example"}},
		{name: "all", limit: 10, want: []string{"b.example", "c.example", "a.example"}},
		{name: "only unacked", onlyUnacked: true, limit: 10, want: []string{"b.example", "c.example"}},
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
				t.Fatalf("bob group = %+v, want unacked high severity with 2 hits", alerts[0])
			}
		})
	}
}
