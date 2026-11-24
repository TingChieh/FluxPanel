package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
)

func TestAccessAuditTrustedClientsReconcile(t *testing.T) {
	initAuditTestDB(t)
	db := database.GetDB()
	svc := &AccessAuditService{}
	alice := seedAuditLogicalAccount(t, "alice", map[string]string{"alice@example.test": "legacy"})
	emailOwner := seedAuditLogicalAccount(t, "email-owner", map[string]string{"other@example.test": "legacy"})
	ambiguous := seedAuditLogicalAccount(t, "ambiguous", nil)
	seedAuditLogicalAccount(t, "another", map[string]string{"AMBIGUOUS": "legacy"})
	cfg := DefaultAuditConfig()
	cfg.TrustedClients = []string{"ALICE", "alice@example.test", "other@example.test", "missing", "ambiguous", "account:alice"}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := upsertSettingKV(db, auditConfigSettingKey, string(raw)); err != nil {
		t.Fatal(err)
	}
	want := []string{formatAuditAccountKey(alice.Id), formatAuditAccountKey(emailOwner.Id), "missing", "ambiguous", "account:alice"}
	if got := svc.GetConfig().TrustedClients; !slices.Equal(got, want) {
		t.Fatalf("reconciled clients = %v, want %v", got, want)
	}
	var stored model.Setting
	if err := db.Where("`key` = ?", auditConfigSettingKey).First(&stored).Error; err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(stored.Value), &cfg); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(cfg.TrustedClients, want) {
		t.Fatalf("persisted clients = %v, want %v", cfg.TrustedClients, want)
	}
	assertTrust := func(accountID int, want bool) {
		t.Helper()
		idMap, err := loadAuditIdentityMap(db)
		if err != nil {
			t.Fatal(err)
		}
		if got := idMap.isTrustedKey(svc.GetConfig(), auditIdentityKey{accountID: accountID}); got != want {
			t.Fatalf("trust for account %d = %v, want %v", accountID, got, want)
		}
	}
	assertTrust(ambiguous.Id, false)
	if err := db.Model(&alice).Update("name", "renamed").Error; err != nil {
		t.Fatal(err)
	}
	assertTrust(alice.Id, true)
	if err := db.Delete(&alice).Error; err != nil {
		t.Fatal(err)
	}
	recreated := seedAuditLogicalAccount(t, "renamed", map[string]string{"account:alice": "legacy"})
	missing := seedAuditLogicalAccount(t, "missing", nil)
	if err := db.Delete(&ambiguous).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Where("email = ?", "AMBIGUOUS").Delete(&model.ClientRecord{}).Error; err != nil {
		t.Fatal(err)
	}
	newAmbiguous := seedAuditLogicalAccount(t, "ambiguous", nil)
	assertTrust(recreated.Id, false)
	assertTrust(newAmbiguous.Id, false)
	assertTrust(missing.Id, false)

	// API round trips carry only the public settings and must keep the raw-only decision.
	cfg = svc.GetConfig()
	raw, err = json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg = AuditConfig{}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}
	assertTrust(missing.Id, false)
	assertTrust(recreated.Id, false)
	assertTrust(newAmbiguous.Id, false)
	cfg.TrustedClients = append(cfg.TrustedClients, "renamed")
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}
	assertTrust(recreated.Id, true)
}

func TestAccessAuditTrustedClientsConcurrentSaveAndReconcile(t *testing.T) {
	initAuditTestDB(t)
	db := database.GetDB()
	svc := &AccessAuditService{}
	alice := seedAuditLogicalAccount(t, "alice", map[string]string{"alice@example.test": "legacy"})
	cfg := DefaultAuditConfig()
	cfg.TrustedClients = []string{"alice", "ALICE@example.test"}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := upsertSettingKV(db, auditConfigSettingKey, string(raw)); err != nil {
		t.Fatal(err)
	}
	want := []string{formatAuditAccountKey(alice.Id)}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 8 {
		wg.Go(func() {
			<-start
			if err := svc.SaveConfig(cfg, false); err != nil {
				t.Error(err)
			}
		})
		wg.Go(func() {
			<-start
			if got := svc.GetConfig().TrustedClients; !slices.Equal(got, want) {
				t.Errorf("trusted clients = %v, want %v", got, want)
			}
		})
	}
	close(start)
	wg.Wait()
	var rows []model.Setting
	if err := db.Where("`key` = ?", auditConfigSettingKey).Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("config rows = %d, want 1", len(rows))
	}
	if err := svc.SaveConfig(svc.GetConfig(), false); err != nil {
		t.Fatal(err)
	}
	var saved model.Setting
	if err := db.First(&saved, rows[0].Id).Error; err != nil {
		t.Fatal(err)
	}
	if saved.Value != rows[0].Value {
		t.Fatalf("idempotent save changed stored config")
	}
}

func TestAccessAuditTrustedClientsLegacyColonCollision(t *testing.T) {
	initAuditTestDB(t)
	db := database.GetDB()
	svc := &AccessAuditService{}
	alice := seedAuditLogicalAccount(t, "alice", map[string]string{"alice@example.test": "legacy"})
	literal := seedAuditLogicalAccount(t, "literal", map[string]string{
		"account:alice":          "legacy",
		"account:deleted":        "legacy",
		"account:raw@other.test": "legacy",
	})
	cfg := DefaultAuditConfig()
	cfg.TrustedClients = []string{"account:alice", "account:deleted", "alice@example.test"}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := upsertSettingKV(db, auditConfigSettingKey, string(raw)); err != nil {
		t.Fatal(err)
	}
	idMap, err := loadAuditIdentityMap(db)
	if err != nil {
		t.Fatal(err)
	}
	cfg = svc.GetConfig()
	want := []string{"account:alice", "account:deleted", formatAuditAccountKey(alice.Id)}
	if !slices.Equal(cfg.TrustedClients, want) {
		t.Fatalf("trusted clients = %v, want %v", cfg.TrustedClients, want)
	}
	if idMap.isTrustedKey(cfg, auditIdentityKey{accountID: literal.Id}) {
		t.Fatal("legacy account: entry trusted an unrelated literal account")
	}
	cfg.TrustedClients = []string{"account:raw@other.test"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}
	if got := svc.GetConfig().TrustedClients; !slices.Equal(got, []string{formatAuditAccountKey(literal.Id)}) {
		t.Fatalf("explicit literal trust = %v, want account/%d", got, literal.Id)
	}
}

func seedAuditLogicalAccount(t *testing.T, name string, children map[string]string) model.ClientAccount {
	t.Helper()
	db := database.GetDB()
	acc := model.ClientAccount{Name: name, Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatalf("create account %s: %v", name, err)
	}
	for email, landing := range children {
		rec := model.ClientRecord{
			Email:      email,
			UUID:       email + "-uuid",
			SubID:      email + "-sub",
			Enable:     true,
			AccountID:  &acc.Id,
			LandingTag: landing,
		}
		if err := db.Create(&rec).Error; err != nil {
			t.Fatalf("create client %s: %v", email, err)
		}
	}
	return acc
}

func TestResolveCanonicalAuditIdentity(t *testing.T) {
	initAuditTestDB(t)
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice":         "legacy",
		"alice__exit-a": "to-exit-a",
		"alice__exit-b": "to-exit-b",
	})

	if got := resolveCanonicalAuditIdentity("alice__exit-a"); got != "alice" {
		t.Fatalf("resolveCanonicalAuditIdentity(alice__exit-a) = %q, want alice", got)
	}
	if got := resolveCanonicalAuditIdentity("alice"); got != "alice" {
		t.Fatalf("resolveCanonicalAuditIdentity(alice) = %q, want alice", got)
	}
	if got := resolveCanonicalAuditIdentity("unbound-user"); got != "unbound-user" {
		t.Fatalf("resolveCanonicalAuditIdentity(unbound-user) = %q, want unbound-user", got)
	}
}

func TestAccessAuditMergesLandingsIntoLogicalUserSummaryAndDetailWithEvidence(t *testing.T) {
	initAuditTestDB(t)
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice":         "legacy",
		"alice__exit-a": "to-exit-a",
		"alice__exit-b": "to-exit-b",
		"alice__exit-c": "to-exit-c",
	})

	svc := &AccessAuditService{}
	lines := "" +
		"2026/11/19 10:00:01.000000 from tcp:198.51.100.10:50001 accepted tcp:api.github.com:443 [in-1 >> to-exit-a] email: alice__exit-a\n" +
		"2026/11/19 10:00:02.000000 from tcp:198.51.100.10:50002 accepted tcp:api.github.com:443 [in-2 >> to-exit-b] email: alice__exit-b\n" +
		"2026/11/19 10:00:03.000000 from tcp:198.51.100.10:50003 accepted tcp:youtube.com:443 [in-3 >> to-exit-c] email: alice__exit-c\n" +
		"2026/11/19 10:00:04.000000 from tcp:203.0.113.5:50004 accepted tcp:github.com:443 [in-1 >> direct] email: solo\n"
	ingestAuditLines(t, svc, lines)

	// Summary must merge alice's 3 landings into 1 row alongside unbound solo.
	summary, err := svc.GetSummary("2026-11-19", 1, AuditAllSources)
	if err != nil {
		t.Fatalf("GetSummary: %v", err)
	}
	if summary.ActiveClients != 2 || len(summary.Clients) != 2 {
		t.Fatalf("summary clients = %+v, want 2 (alice merged + solo)", summary.Clients)
	}
	if summary.Clients[0].Email != "alice" || summary.Clients[0].TotalHits != 3 || summary.Clients[0].UniqueRootDomains != 2 {
		t.Fatalf("alice summary = %+v, want email=alice hits=3 rootDomains=2", summary.Clients[0])
	}
	if len(summary.Sources) == 0 || summary.Sources[0].ActiveClients != 2 {
		t.Fatalf("local source activeClients = %+v, want 2 logical users", summary.Sources)
	}

	// Detail queried by either logical name or raw child email returns merged detail + original evidence.
	for _, query := range []string{"alice", "alice__exit-a"} {
		detail, err := svc.GetClientDetail(query, "2026-11-19", 1, true, AuditAllSources)
		if err != nil {
			t.Fatalf("GetClientDetail(%q): %v", query, err)
		}
		if detail.Email != "alice" || detail.TotalHits != 3 {
			t.Fatalf("detail(%q) = email:%s hits:%d, want alice / 3", query, detail.Email, detail.TotalHits)
		}
		var ghSub *AuditSubdomainItem
		for i := range detail.Domains {
			if detail.Domains[i].RootDomain == "github.com" && len(detail.Domains[i].Subdomains) == 1 {
				ghSub = &detail.Domains[i].Subdomains[0]
			}
		}
		if ghSub == nil || ghSub.HitCount != 2 {
			t.Fatalf("github subdomain for %q = %+v, want 1 row with HitCount=2", query, detail.Domains)
		}
		if !slices.Equal(ghSub.Emails, []string{"alice__exit-a", "alice__exit-b"}) {
			t.Fatalf("github subdomain emails = %v, want [alice__exit-a alice__exit-b]", ghSub.Emails)
		}
		if !slices.Equal(ghSub.Outbounds, []string{"to-exit-a", "to-exit-b"}) {
			t.Fatalf("github subdomain outbounds = %v, want [to-exit-a to-exit-b]", ghSub.Outbounds)
		}
		if len(detail.SourceIPs) != 1 || detail.SourceIPs[0].HitCount != 3 ||
			!slices.Equal(detail.SourceIPs[0].Emails, []string{"alice__exit-a", "alice__exit-b", "alice__exit-c"}) {
			t.Fatalf("sourceIPs = %+v, want merged 3 hits preserving all 3 raw emails", detail.SourceIPs)
		}
	}

	// Raw DB rows must remain untouched with original email and outbound evidence.
	var rawRows []model.AccessAuditDaily
	if err := database.GetDB().Where("date = ? AND domain = ?", "2026-11-19", "api.github.com").Order("email ASC").Find(&rawRows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rawRows) != 2 || rawRows[0].Email != "alice__exit-a" || rawRows[0].Outbound != "to-exit-a" ||
		rawRows[1].Email != "alice__exit-b" || rawRows[1].Outbound != "to-exit-b" {
		t.Fatalf("raw DB rows lost evidence: %+v", rawRows)
	}
}

func TestAccessAuditSharingDetectionMergesAcrossLandingsAndNodes(t *testing.T) {
	initAuditTestDB(t)
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
		"alice__exit-b": "to-exit-b",
		"alice__exit-c": "to-exit-c",
	})
	seedAuditLogicalAccount(t, "bob", map[string]string{
		"bob__exit-a": "to-exit-a",
		"bob__exit-b": "to-exit-b",
		"bob__exit-c": "to-exit-c",
	})

	svc := &AccessAuditService{}
	var b strings.Builder
	// alice: 3 distinct public networks split across 3 different landings in the same 10m windows -> MUST alert under "alice".
	for _, min := range []int{2, 12} {
		writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.1", "alice__exit-a")
		writeBurst(&b, "2026/11/19", 15, min, 3, "203.0.113.2", "alice__exit-b")
		writeBurst(&b, "2026/11/19", 15, min, 3, "192.0.2.3", "alice__exit-c")
	}
	// bob: 1 single public network switching across all 3 landings -> MUST NOT alert.
	for _, min := range []int{2, 12} {
		writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.10", "bob__exit-a")
		writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.20", "bob__exit-b")
		writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.30", "bob__exit-c")
	}
	ingestAuditLines(t, svc, b.String())

	aliceAlerts, err := svc.GetAlerts("2026-11-19", "alice", false, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(aliceAlerts) != 1 || aliceAlerts[0].Email != "alice" || aliceAlerts[0].AlertType != AuditAlertAccountSharing || aliceAlerts[0].HitCount != 3 {
		t.Fatalf("alice alerts = %+v, want 1 account_sharing alert for canonical alice with HitCount=3", aliceAlerts)
	}
	if got := sharingAlertsFor(t, svc, "2026-11-19", "bob"); len(got) != 0 {
		t.Fatalf("bob single-network across 3 landings raised false alert: %v", got)
	}

	// Cross-node merge: charlie has 2 networks locally on exit-a/exit-b + 3rd network imported from node 1 on exit-c.
	seedAuditLogicalAccount(t, "charlie", map[string]string{
		"charlie__exit-a": "to-exit-a",
		"charlie__exit-b": "to-exit-b",
		"charlie__exit-c": "to-exit-c",
	})
	var cb strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&cb, "2026/11/19", 16, min, 3, "198.51.100.5", "charlie__exit-a")
		writeBurst(&cb, "2026/11/19", 16, min, 3, "203.0.113.5", "charlie__exit-b")
	}
	ingestAuditLines(t, svc, cb.String())
	if got := sharingAlertsFor(t, svc, "2026-11-19", "charlie"); len(got) != 0 {
		t.Fatalf("precondition: 2 networks must not alert yet: %v", got)
	}
	var slots auditSlotMask
	slots.set(16*auditSlotsPerHr + 0)
	slots.set(16*auditSlotsPerHr + 1)
	loc := auditLocation()
	ts1 := time.Date(2026, 11, 19, 16, 2, 0, 0, loc).Unix()
	ts2 := time.Date(2026, 11, 19, 16, 12, 0, 0, loc).Unix()
	exp := newAuditExportHeader(loc, "2026-11-19", "2026-11-19")
	exp.IPs = []entity.AuditExportIP{{
		Date: "2026-11-19", Email: "charlie__exit-c", SrcIP: "192.0.2.5", Subnet: "192.0.2.0/24",
		HitCount: 6, FirstSeen: ts1, LastSeen: ts2, ActiveHours: 1 << 16, ActiveSlots: slots.encode(),
	}}
	if err := svc.ImportNodeExport(1, "2026-11-19", "2026-11-19", exp); err != nil {
		t.Fatalf("ImportNodeExport: %v", err)
	}
	charlieAlerts, err := svc.GetAlerts("2026-11-19", "charlie", false, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(charlieAlerts) != 1 || charlieAlerts[0].Email != "charlie" || charlieAlerts[0].AlertType != AuditAlertAccountSharing {
		t.Fatalf("cross-node charlie alerts = %+v, want 1 sharing alert under canonical charlie", charlieAlerts)
	}
}

func TestAccessAuditTrustedClientsMatchesLogicalNameAndOriginalEmail(t *testing.T) {
	t.Run("trusted original email suppresses sharing across bound landing children", func(t *testing.T) {
		initAuditTestDB(t)
		seedAuditLogicalAccount(t, "alice-logical", map[string]string{
			"alice-legacy":  "legacy",
			"alice__exit-a": "to-exit-a",
			"alice__exit-b": "to-exit-b",
			"alice__exit-c": "to-exit-c",
		})
		svc := &AccessAuditService{}
		var b strings.Builder
		for _, min := range []int{2, 12} {
			writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.1", "alice__exit-a")
			writeBurst(&b, "2026/11/19", 15, min, 3, "203.0.113.2", "alice__exit-b")
			writeBurst(&b, "2026/11/19", 15, min, 3, "192.0.2.3", "alice__exit-c")
		}
		ingestAuditLines(t, svc, b.String())
		if got := sharingAlertsFor(t, svc, "2026-11-19", "alice-logical"); len(got) != 1 {
			t.Fatalf("precondition: want 1 sharing alert, got %v", got)
		}

		// Trusting the original pre-migration email must exempt the whole logical account.
		cfg := svc.GetConfig()
		cfg.TrustedClients = []string{"ALICE-LEGACY"}
		if err := svc.SaveConfig(cfg, true); err != nil {
			t.Fatal(err)
		}
		if got := sharingAlertsFor(t, svc, "2026-11-19", "alice-logical"); len(got) != 0 {
			t.Fatalf("trusted original email did not suppress sharing alerts: %v", got)
		}
	})

	t.Run("trusted logical name and TrustAlert clear alerts across landings and dedupe sensitive alerts", func(t *testing.T) {
		initAuditTestDB(t)
		bob := seedAuditLogicalAccount(t, "bob", map[string]string{
			"bob__exit-a": "to-exit-a",
			"bob__exit-b": "to-exit-b",
			"bob__exit-c": "to-exit-c",
		})
		svc := &AccessAuditService{}
		cfg := svc.GetConfig()
		cfg.SensitiveDomains = []string{"restricted.example"}
		if err := svc.SaveConfig(cfg, false); err != nil {
			t.Fatal(err)
		}

		var b strings.Builder
		for _, min := range []int{2, 12} {
			writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.1", "bob__exit-a")
			writeBurst(&b, "2026/11/19", 15, min, 3, "203.0.113.2", "bob__exit-b")
			writeBurst(&b, "2026/11/19", 15, min, 3, "192.0.2.3", "bob__exit-c")
		}
		b.WriteString("2026/11/19 15:05:01.000000 from tcp:198.51.100.1:50001 accepted tcp:sub.restricted.example:443 [in-1 >> to-exit-a] email: bob__exit-a\n")
		b.WriteString("2026/11/19 15:05:02.000000 from tcp:198.51.100.1:50002 accepted tcp:sub.restricted.example:443 [in-2 >> to-exit-b] email: bob__exit-b\n")
		ingestAuditLines(t, svc, b.String())

		alerts, err := svc.GetAlerts("2026-11-19", "bob__exit-a", false, 20)
		if err != nil {
			t.Fatal(err)
		}
		if len(alerts) != 2 {
			t.Fatalf("alerts = %+v, want 2 (1 merged sensitive alert + 1 sharing alert)", alerts)
		}
		var sharingID uint
		var sensitiveHits int64
		for _, a := range alerts {
			if a.Email != "bob" {
				t.Fatalf("alert email = %q, want canonical bob", a.Email)
			}
			if a.AlertType == AuditAlertAccountSharing {
				sharingID = a.Id
			}
			if a.AlertType == AuditAlertSensitiveDomain {
				sensitiveHits = a.HitCount
			}
		}
		if sensitiveHits != 2 {
			t.Fatalf("merged sensitive alert HitCount = %d, want 2 across both landings", sensitiveHits)
		}
		if err := svc.TrustAlert(sharingID, AuditTrustClient); err != nil {
			t.Fatalf("TrustAlert: %v", err)
		}
		if got := sharingAlertsFor(t, svc, "2026-11-19", "bob"); len(got) != 0 {
			t.Fatalf("TrustAlert(client) did not clear sharing alert: %v", got)
		}
		wantTrust := fmt.Sprintf("account/%d", bob.Id)
		if got := svc.GetConfig().TrustedClients; !slices.Equal(got, []string{wantTrust}) {
			t.Fatalf("TrustedClients = %v, want [%s]", got, wantTrust)
		}
	})
}

func TestAccessAuditCanonicalNameDistinctFromAnotherAccountsChildEmail(t *testing.T) {
	initAuditTestDB(t)
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
	})
	seedAuditLogicalAccount(t, "bob", map[string]string{
		"alice": "legacy",
	})

	svc := &AccessAuditService{}
	var b strings.Builder
	// alice__exit-a triggers a sharing alert for account "alice" while hitting github.com.
	for _, min := range []int{2, 12} {
		writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.1", "alice__exit-a")
		writeBurst(&b, "2026/11/19", 15, min, 3, "203.0.113.2", "alice__exit-a")
		writeBurst(&b, "2026/11/19", 15, min, 3, "192.0.2.3", "alice__exit-a")
	}
	// Raw email "alice" is bound to account "bob" and visits youtube.com from one network.
	b.WriteString("2026/11/19 15:05:00.000000 from tcp:198.51.100.9:50001 accepted tcp:youtube.com:443 [in-1 >> direct] email: alice\n")
	ingestAuditLines(t, svc, b.String())

	// Querying by child alice__exit-a or canonical name "alice" must stay on account "alice" and never cross into "bob".
	for _, q := range []string{"alice__exit-a", "alice"} {
		detail, err := svc.GetClientDetail(q, "2026-11-19", 1, true, AuditAllSources)
		if err != nil {
			t.Fatalf("GetClientDetail(%q): %v", q, err)
		}
		if detail.Email != "alice" || detail.TotalHits != 18 || len(detail.Domains) != 1 || detail.Domains[0].RootDomain != "github.com" {
			t.Fatalf("GetClientDetail(%q) = email:%s hits:%d domains:%+v, want alice / 18 / [github.com]", q, detail.Email, detail.TotalHits, detail.Domains)
		}
		if len(detail.Alerts) != 1 || detail.Alerts[0].Email != "alice" || detail.Alerts[0].AlertType != AuditAlertAccountSharing {
			t.Fatalf("GetClientDetail(%q) alerts = %+v, want 1 sharing alert on alice", q, detail.Alerts)
		}
	}

	bobDetail, err := svc.GetClientDetail("bob", "2026-11-19", 1, true, AuditAllSources)
	if err != nil {
		t.Fatalf("GetClientDetail(bob): %v", err)
	}
	if bobDetail.Email != "bob" || bobDetail.TotalHits != 1 || len(bobDetail.Domains) != 1 || bobDetail.Domains[0].RootDomain != "youtube.com" {
		t.Fatalf("bob detail = email:%s hits:%d domains:%+v, want bob / 1 / [youtube.com]", bobDetail.Email, bobDetail.TotalHits, bobDetail.Domains)
	}
	if len(bobDetail.Alerts) != 0 {
		t.Fatalf("bob alerts = %+v, want none", bobDetail.Alerts)
	}
}

func TestAccessAuditAckAlertAcknowledgesAllMergedChildAlerts(t *testing.T) {
	initAuditTestDB(t)
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
		"alice__exit-b": "to-exit-b",
	})

	db := database.GetDB()
	ts := time.Date(2026, 11, 19, 12, 0, 0, 0, auditLocation()).Unix()
	rows := []model.AccessAuditAlert{
		{
			CreatedAt: ts, Date: "2026-11-19", Email: "alice__exit-a",
			AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
			RuleName: "domain:restricted.example", Target: "sub.restricted.example:443",
			HitCount: 2, Detail: "Matched rule", Acked: false,
		},
		{
			CreatedAt: ts + 10, Date: "2026-11-19", Email: "alice__exit-b",
			AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
			RuleName: "domain:restricted.example", Target: "sub.restricted.example:443",
			HitCount: 3, Detail: "Matched rule", Acked: false,
		},
	}
	for _, r := range rows {
		if err := db.Create(&r).Error; err != nil {
			t.Fatal(err)
		}
	}

	svc := &AccessAuditService{}
	unacked, err := svc.GetAlerts("2026-11-19", "alice", true, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(unacked) != 1 || unacked[0].Email != "alice" || unacked[0].HitCount != 5 {
		t.Fatalf("merged unacked alerts = %+v, want 1 row for alice with HitCount=5", unacked)
	}

	if err := svc.AckAlert(unacked[0].Id); err != nil {
		t.Fatalf("AckAlert: %v", err)
	}
	after, err := svc.GetAlerts("2026-11-19", "alice", true, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != 0 {
		t.Fatalf("unacked alerts after AckAlert = %+v, want 0", after)
	}
	summary, err := svc.GetSummary("2026-11-19", 1, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	if summary.UnackedAlerts != 0 {
		t.Fatalf("summary.UnackedAlerts = %d, want 0", summary.UnackedAlerts)
	}
}

func TestAccessAuditTrustOneAccountDoesNotClearAnotherAccountsAlert(t *testing.T) {
	initAuditTestDB(t)
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
	})
	seedAuditLogicalAccount(t, "bob", map[string]string{
		"alice": "legacy",
	})

	svc := &AccessAuditService{}
	var b strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.1", "alice__exit-a")
		writeBurst(&b, "2026/11/19", 15, min, 3, "203.0.113.2", "alice__exit-a")
		writeBurst(&b, "2026/11/19", 15, min, 3, "192.0.2.3", "alice__exit-a")
		writeBurst(&b, "2026/11/19", 16, min, 3, "198.51.100.11", "alice")
		writeBurst(&b, "2026/11/19", 16, min, 3, "203.0.113.12", "alice")
		writeBurst(&b, "2026/11/19", 16, min, 3, "192.0.2.13", "alice")
	}
	ingestAuditLines(t, svc, b.String())

	aliceAlerts, err := svc.GetAlerts("2026-11-19", "alice", false, 20)
	if err != nil || len(aliceAlerts) != 1 {
		t.Fatalf("precondition alice alerts = %+v (%v), want 1", aliceAlerts, err)
	}
	bobAlerts, err := svc.GetAlerts("2026-11-19", "bob", false, 20)
	if err != nil || len(bobAlerts) != 1 {
		t.Fatalf("precondition bob alerts = %+v (%v), want 1", bobAlerts, err)
	}

	// Trusting logical account alice must clear alice's alert without clearing bob's alert.
	if err := svc.TrustAlert(aliceAlerts[0].Id, AuditTrustClient); err != nil {
		t.Fatalf("TrustAlert(alice): %v", err)
	}
	if got := sharingAlertsFor(t, svc, "2026-11-19", "alice"); len(got) != 0 {
		t.Fatalf("alice sharing alerts after trust = %v, want 0", got)
	}
	if got := sharingAlertsFor(t, svc, "2026-11-19", "bob"); len(got) != 1 {
		t.Fatalf("bob sharing alerts after trusting alice = %v, want 1 preserved", got)
	}
}

func TestAccessAuditPreBindingAlertFollowsBoundAccountNotSameNameAccount(t *testing.T) {
	initAuditTestDB(t)
	svc := &AccessAuditService{}

	// Raw email "alice" triggers a sharing alert BEFORE any logical account exists.
	var b strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.1", "alice")
		writeBurst(&b, "2026/11/19", 15, min, 3, "203.0.113.2", "alice")
		writeBurst(&b, "2026/11/19", 15, min, 3, "192.0.2.3", "alice")
	}
	ingestAuditLines(t, svc, b.String())

	// Bind raw email "alice" to account "bob" while creating independent account "alice".
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
	})
	seedAuditLogicalAccount(t, "bob", map[string]string{
		"alice": "legacy",
	})

	aliceDetail, err := svc.GetClientDetail("alice", "2026-11-19", 1, true, AuditAllSources)
	if err != nil {
		t.Fatalf("GetClientDetail(alice): %v", err)
	}
	if len(aliceDetail.Alerts) != 0 {
		t.Fatalf("account alice stole bob's pre-binding alert: %+v", aliceDetail.Alerts)
	}
	bobDetail, err := svc.GetClientDetail("bob", "2026-11-19", 1, true, AuditAllSources)
	if err != nil {
		t.Fatalf("GetClientDetail(bob): %v", err)
	}
	if bobDetail.TotalHits != 18 || len(bobDetail.Alerts) != 1 || bobDetail.Alerts[0].Email != "bob" {
		t.Fatalf("bob detail = hits:%d alerts:%+v, want 18 hits and 1 alert under bob", bobDetail.TotalHits, bobDetail.Alerts)
	}

	// Acking that pre-binding alert must clear bob's unacked count without touching alice.
	if err := svc.AckAlert(bobDetail.Alerts[0].Id); err != nil {
		t.Fatalf("AckAlert: %v", err)
	}
	unackedBob, err := svc.GetAlerts("2026-11-19", "bob", true, 20)
	if err != nil || len(unackedBob) != 0 {
		t.Fatalf("bob unacked alerts after ack = %+v (%v), want 0", unackedBob, err)
	}
}

func TestAccessAuditRoutineRefreshAfterBindingPreservesAckAndDoesNotDoubleCount(t *testing.T) {
	initAuditTestDB(t)
	svc := &AccessAuditService{}
	cfg := svc.GetConfig()
	cfg.SensitiveDomains = []string{"restricted.example"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}

	// 1) Pre-binding sensitive hit -> alert with HitCount=1 -> admin acknowledges it.
	ingestAuditLines(t, svc, "2026/11/19 10:00:01.000000 from tcp:198.51.100.1:50001 accepted tcp:sub.restricted.example:443 [in-1 >> to-exit-a] email: alice__exit-a\n")
	alertsBefore, err := svc.GetAlerts("2026-11-19", "alice__exit-a", false, 20)
	if err != nil || len(alertsBefore) != 1 || alertsBefore[0].HitCount != 1 {
		t.Fatalf("pre-binding alerts = %+v (%v), want 1 alert with HitCount=1", alertsBefore, err)
	}
	if err := svc.AckAlert(alertsBefore[0].Id); err != nil {
		t.Fatalf("AckAlert: %v", err)
	}

	// 2) Bind child to logical account "alice", then ingest a normal same-day domain.
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
	})
	ingestAuditLines(t, svc, "2026/11/19 10:05:00.000000 from tcp:198.51.100.1:50002 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: alice__exit-a\n")

	// 3) Sensitive alert must keep HitCount=1 and stay acknowledged (no double count, no resurrection).
	alertsAfter, err := svc.GetAlerts("2026-11-19", "alice", false, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(alertsAfter) != 1 || alertsAfter[0].HitCount != 1 || !alertsAfter[0].Acked || alertsAfter[0].Email != "alice" {
		t.Fatalf("alerts after binding + normal ingest = %+v, want 1 acked alert for alice with HitCount=1", alertsAfter)
	}
	summary, err := svc.GetSummary("2026-11-19", 1, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	if summary.UnackedAlerts != 0 || summary.HighRiskAlerts != 1 {
		t.Fatalf("summary = high:%d unacked:%d, want high:1 unacked:0", summary.HighRiskAlerts, summary.UnackedAlerts)
	}
}

func TestAccessAuditCaseVariantsMatchAcrossSummaryDetailAndAlerts(t *testing.T) {
	initAuditTestDB(t)
	seedAuditLogicalAccount(t, "alpha", map[string]string{
		"alpha-child": "to-exit-a",
	})

	svc := &AccessAuditService{}
	var b strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.1", "ALPHA-CHILD")
		writeBurst(&b, "2026/11/19", 15, min, 3, "203.0.113.2", "ALPHA-CHILD")
		writeBurst(&b, "2026/11/19", 15, min, 3, "192.0.2.3", "ALPHA-CHILD")
	}
	ingestAuditLines(t, svc, b.String())

	summary, err := svc.GetSummary("2026-11-19", 1, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	if len(summary.Clients) != 1 || summary.Clients[0].Email != "alpha" || summary.Clients[0].TotalHits != 18 || !summary.Clients[0].SharingAlert {
		t.Fatalf("summary = %+v, want alpha with 18 hits and SharingAlert=true", summary.Clients)
	}

	detail, err := svc.GetClientDetail("alpha", "2026-11-19", 1, true, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	if detail.TotalHits != 18 || len(detail.Alerts) != 1 || detail.Alerts[0].Email != "alpha" {
		t.Fatalf("detail = hits:%d alerts:%+v, want 18 hits and 1 sharing alert", detail.TotalHits, detail.Alerts)
	}
	// Original raw email casing evidence must be preserved unchanged in detail rows.
	if len(detail.Domains) != 1 || len(detail.Domains[0].Subdomains) != 1 || !slices.Equal(detail.Domains[0].Subdomains[0].Emails, []string{"ALPHA-CHILD"}) {
		t.Fatalf("detail subdomain emails = %+v, want original [ALPHA-CHILD]", detail.Domains)
	}
}

func TestAccessAuditTrustAndAlertsFollowRenamedAccountNotNewSameNameAccount(t *testing.T) {
	initAuditTestDB(t)
	acc1 := seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
		"alice__exit-b": "to-exit-b",
		"alice__exit-c": "to-exit-c",
	})
	svc := &AccessAuditService{}
	cfg := svc.GetConfig()
	cfg.SensitiveDomains = []string{"restricted.example"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}

	var b strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.1", "alice__exit-a")
		writeBurst(&b, "2026/11/19", 15, min, 3, "203.0.113.2", "alice__exit-b")
		writeBurst(&b, "2026/11/19", 15, min, 3, "192.0.2.3", "alice__exit-c")
	}
	b.WriteString("2026/11/19 15:05:00.000000 from tcp:198.51.100.1:50001 accepted tcp:sub.restricted.example:443 [in-1 >> to-exit-a] email: alice__exit-a\n")
	ingestAuditLines(t, svc, b.String())

	alertsBefore, err := svc.GetAlerts("2026-11-19", "alice", false, 20)
	if err != nil || len(alertsBefore) != 2 {
		t.Fatalf("precondition alerts = %+v (%v), want 2", alertsBefore, err)
	}
	var sharingID uint
	for _, a := range alertsBefore {
		if a.AlertType == AuditAlertAccountSharing {
			sharingID = a.Id
		}
	}
	if err := svc.TrustAlert(sharingID, AuditTrustClient); err != nil {
		t.Fatalf("TrustAlert: %v", err)
	}

	// Rename account 1 from "alice" to "alice-renamed".
	if err := database.GetDB().Model(&model.ClientAccount{}).Where("id = ?", acc1.Id).Update("name", "alice-renamed").Error; err != nil {
		t.Fatalf("rename account: %v", err)
	}
	// Ingest additional sharing bursts for acc1; trust must still follow account ID 1 after rename.
	var bRenamed strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&bRenamed, "2026/11/19", 17, min, 3, "198.51.100.41", "alice__exit-a")
		writeBurst(&bRenamed, "2026/11/19", 17, min, 3, "203.0.113.42", "alice__exit-b")
		writeBurst(&bRenamed, "2026/11/19", 17, min, 3, "192.0.2.43", "alice__exit-c")
	}
	ingestAuditLines(t, svc, bRenamed.String())
	renamedAlerts, err := svc.GetAlerts("2026-11-19", "alice-renamed", false, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(renamedAlerts) != 1 || renamedAlerts[0].Email != "alice-renamed" || renamedAlerts[0].AlertType != AuditAlertSensitiveDomain {
		t.Fatalf("renamed account lost old alerts or lost trust: %+v", renamedAlerts)
	}

	// Create a brand new account named "alice" and ingest sharing logs; it must NOT inherit acc1's trust or alerts.
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice2__exit-a": "to-exit-a",
		"alice2__exit-b": "to-exit-b",
		"alice2__exit-c": "to-exit-c",
	})
	var b2 strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&b2, "2026/11/19", 16, min, 3, "198.51.100.21", "alice2__exit-a")
		writeBurst(&b2, "2026/11/19", 16, min, 3, "203.0.113.22", "alice2__exit-b")
		writeBurst(&b2, "2026/11/19", 16, min, 3, "192.0.2.23", "alice2__exit-c")
	}
	ingestAuditLines(t, svc, b2.String())

	newAliceAlerts, err := svc.GetAlerts("2026-11-19", "alice", false, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(newAliceAlerts) != 1 || newAliceAlerts[0].Email != "alice" || newAliceAlerts[0].AlertType != AuditAlertAccountSharing {
		t.Fatalf("new account alice inherited trust or wrong alerts: %+v", newAliceAlerts)
	}
}

func TestAccessAuditRawEmailWithAccountPrefixDoesNotCollideWithLogicalAccount(t *testing.T) {
	initAuditTestDB(t)
	if err := validateClientEmail("account:alice"); err != nil {
		t.Fatalf("precondition: raw email account:alice should be valid: %v", err)
	}
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
	})
	svc := &AccessAuditService{}

	var b strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&b, "2026/11/19", 15, min, 3, "198.51.100.1", "account:alice")
		writeBurst(&b, "2026/11/19", 15, min, 3, "203.0.113.2", "account:alice")
		writeBurst(&b, "2026/11/19", 15, min, 3, "192.0.2.3", "account:alice")
	}
	ingestAuditLines(t, svc, b.String())

	aliceAlerts, err := svc.GetAlerts("2026-11-19", "alice", false, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(aliceAlerts) != 0 {
		t.Fatalf("logical account alice collided with raw email account:alice: %+v", aliceAlerts)
	}
	rawAlerts, err := svc.GetAlerts("2026-11-19", "account:alice", false, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(rawAlerts) != 1 || rawAlerts[0].Email != "account:alice" {
		t.Fatalf("raw account:alice alerts = %+v, want 1 alert for account:alice", rawAlerts)
	}

	// Trusting raw account:alice must NOT exempt unrelated logical account alice.
	if err := svc.TrustAlert(rawAlerts[0].Id, AuditTrustClient); err != nil {
		t.Fatalf("TrustAlert(account:alice): %v", err)
	}
	var b2 strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&b2, "2026/11/19", 16, min, 3, "198.51.100.31", "alice__exit-a")
		writeBurst(&b2, "2026/11/19", 16, min, 3, "203.0.113.32", "alice__exit-a")
		writeBurst(&b2, "2026/11/19", 16, min, 3, "192.0.2.33", "alice__exit-a")
	}
	ingestAuditLines(t, svc, b2.String())
	if got := sharingAlertsFor(t, svc, "2026-11-19", "alice"); len(got) != 1 {
		t.Fatalf("logical account alice was exempted by trusting raw account:alice: %v", got)
	}
}

func TestAccessAuditRefreshPreservesAckIDAndRejectsMissingAlertID(t *testing.T) {
	initAuditTestDB(t)
	svc := &AccessAuditService{}
	cfg := svc.GetConfig()
	cfg.SensitiveDomains = []string{"restricted.example"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}

	// 1) Pre-binding raw alert -> bind to logical account -> caller fetches pending alert ID.
	ingestAuditLines(t, svc, "2026/11/19 10:00:01.000000 from tcp:198.51.100.1:50001 accepted tcp:sub.restricted.example:443 [in-1 >> to-exit-a] email: alice__exit-a\n")
	seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
	})
	pending, err := svc.GetAlerts("2026-11-19", "alice", true, 20)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending before refresh = %+v (%v), want 1", pending, err)
	}
	fetchedID := pending[0].Id

	// 2) Unrelated normal domain triggers routine refresh; previously fetched ID must remain actionable.
	ingestAuditLines(t, svc, "2026/11/19 10:05:00.000000 from tcp:198.51.100.1:50002 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: alice__exit-a\n")
	if err := svc.AckAlert(fetchedID); err != nil {
		t.Fatalf("AckAlert(%d) after refresh failed: %v", fetchedID, err)
	}
	pendingAfter, err := svc.GetAlerts("2026-11-19", "alice", true, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(pendingAfter) != 0 {
		t.Fatalf("canonical alert stayed unacked after AckAlert(%d): %+v", fetchedID, pendingAfter)
	}

	// 3) Acking a truly missing alert ID must return ErrAuditAlertNotFound instead of silent nil.
	if err := svc.AckAlert(999999); !errors.Is(err, ErrAuditAlertNotFound) {
		t.Fatalf("AckAlert(999999) err = %v, want ErrAuditAlertNotFound", err)
	}
}

func TestAccessAuditUnicodeCaseVariantsMatchAcrossSummaryDetailAlertsAndAck(t *testing.T) {
	initAuditTestDB(t)
	seedAuditLogicalAccount(t, "review", map[string]string{
		"équipe-child": "to-exit-a",
	})
	svc := &AccessAuditService{}
	cfg := svc.GetConfig()
	cfg.SensitiveDomains = []string{"restricted.example"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}

	lines := "" +
		"2026/11/19 10:00:01.000000 from tcp:198.51.100.1:50001 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: Équipe-child\n" +
		"2026/11/19 10:00:02.000000 from tcp:198.51.100.1:50002 accepted tcp:sub.restricted.example:443 [in-1 >> to-exit-a] email: Équipe-child\n"
	ingestAuditLines(t, svc, lines)

	summary, err := svc.GetSummary("2026-11-19", 1, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	if len(summary.Clients) != 1 || summary.Clients[0].Email != "review" || summary.Clients[0].TotalHits != 2 {
		t.Fatalf("summary = %+v, want review with 2 hits", summary.Clients)
	}

	detail, err := svc.GetClientDetail("review", "2026-11-19", 1, true, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	if detail.TotalHits != 2 || len(detail.Alerts) != 1 || detail.Alerts[0].Email != "review" {
		t.Fatalf("detail = hits:%d alerts:%+v, want 2 hits and 1 alert", detail.TotalHits, detail.Alerts)
	}
	if len(detail.SourceIPs) != 1 || !slices.Equal(detail.SourceIPs[0].Emails, []string{"Équipe-child"}) {
		t.Fatalf("detail sourceIPs = %+v, want original [Équipe-child]", detail.SourceIPs)
	}

	alerts, err := svc.GetAlerts("2026-11-19", "review", true, 20)
	if err != nil || len(alerts) != 1 {
		t.Fatalf("GetAlerts(review) = %+v (%v), want 1 alert", alerts, err)
	}
	if err := svc.AckAlert(alerts[0].Id); err != nil {
		t.Fatalf("AckAlert(unicode): %v", err)
	}
	after, err := svc.GetAlerts("2026-11-19", "review", true, 20)
	if err != nil || len(after) != 0 {
		t.Fatalf("unacked after AckAlert = %+v (%v), want 0", after, err)
	}
}

func TestAccessAuditPendingFilterAndLimitAppliedAfterCanonicalMerge(t *testing.T) {
	initAuditTestDB(t)
	acc := seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
		"alice__exit-b": "to-exit-b",
	})
	db := database.GetDB()
	ts := time.Date(2026, 11, 19, 12, 0, 0, 0, auditLocation()).Unix()

	canonAlert := model.AccessAuditAlert{
		CreatedAt: ts + 20, Date: "2026-11-19", Email: fmt.Sprintf("account/%d", acc.Id),
		AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
		RuleName: "domain:restricted.example", Target: "sub.restricted.example:443",
		HitCount: 3, Detail: "Canonical", Acked: true,
	}
	rawAlert := model.AccessAuditAlert{
		CreatedAt: ts + 10, Date: "2026-11-19", Email: "alice__exit-b",
		AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
		RuleName: "domain:restricted.example", Target: "sub.restricted.example:443",
		HitCount: 1, Detail: "Raw", Acked: false,
	}
	if err := db.Create(&canonAlert).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&rawAlert).Error; err != nil {
		t.Fatal(err)
	}

	svc := &AccessAuditService{}
	full, err := svc.GetAlerts("2026-11-19", "alice", false, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(full) != 1 || full[0].Id != canonAlert.Id || !full[0].Acked {
		t.Fatalf("full alerts = %+v, want only canonical acked ID %d", full, canonAlert.Id)
	}
	pending, err := svc.GetAlerts("2026-11-19", "alice", true, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending alerts leaked unacked raw duplicate: %+v", pending)
	}

	// Verify LIMIT applies after merging and ack filtering (acked rows must not starve pending rows).
	for i := range 3 {
		if err := db.Create(&model.AccessAuditAlert{
			CreatedAt: ts + int64(100+i), Date: "2026-11-19", Email: fmt.Sprintf("other-%d", i),
			AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
			RuleName: "domain:restricted.example", Target: fmt.Sprintf("h%d.restricted.example:443", i),
			HitCount: 1, Detail: "Pending", Acked: false,
		}).Error; err != nil {
			t.Fatal(err)
		}
	}
	limited, err := svc.GetAlerts("2026-11-19", "", true, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(limited) != 2 {
		t.Fatalf("limited pending alerts len = %d, want 2: %+v", len(limited), limited)
	}
}
