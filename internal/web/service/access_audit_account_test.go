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

	"gorm.io/gorm"
)

func TestAccessAuditTrustedClientsReconcile(t *testing.T) {
	initAuditTestDB(t)
	db := database.GetDB()
	svc := &AccessAuditService{}
	alice := seedAuditLogicalAccount(t, "alice", map[string]string{"alice@example.test": "legacy"})
	emailOwner := seedAuditLogicalAccount(t, "email-owner", map[string]string{"other@example.test": "legacy"})
	cased := seedAuditLogicalAccount(t, "cased", nil)
	ambiguous := seedAuditLogicalAccount(t, "ambiguous", nil)
	seedAuditLogicalAccount(t, "another", map[string]string{"AMBIGUOUS": "legacy"})
	cfg := DefaultAuditConfig()
	cfg.TrustedClients = []string{"ALICE", "alice@example.test", "other@example.test", fmt.Sprintf("ACCOUNT/%d", cased.Id), "missing", "ambiguous", "account:alice"}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := upsertSettingKV(db, auditConfigSettingKey, string(raw)); err != nil {
		t.Fatal(err)
	}
	want := []string{formatAuditAccountKey(alice.Id), formatAuditAccountKey(emailOwner.Id), formatAuditAccountKey(cased.Id), "missing", "ambiguous", "account:alice"}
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
	assertRawTrust := func(rawEmail string, want bool) {
		t.Helper()
		idMap, err := loadAuditIdentityMap(db)
		if err != nil {
			t.Fatal(err)
		}
		if got := idMap.isTrustedKey(svc.GetConfig(), auditIdentityKey{rawLower: auditIdentityFold(rawEmail)}); got != want {
			t.Fatalf("trust for raw %q = %v, want %v", rawEmail, got, want)
		}
	}
	var nilIDMap *auditIdentityMap
	if nilIDMap.isTrustedKey(svc.GetConfig(), auditIdentityKey{accountID: alice.Id}) {
		t.Fatal("nil auditIdentityMap trusted an account key")
	}
	assertTrust(cased.Id, true)
	assertTrust(ambiguous.Id, false)
	assertRawTrust("missing", true)
	assertRawTrust("ambiguous", false)
	assertRawTrust("account:alice", false)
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
	assertRawTrust("account:alice", false)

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
	assertRawTrust("missing", true)
	assertRawTrust("account:alice", false)
	cfg.TrustedClients = append(cfg.TrustedClients, "renamed")
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}
	assertTrust(recreated.Id, true)
}

func TestAccessAuditTrustedClientsConcurrentSaveAndReconcile(t *testing.T) {
	t.Run("concurrent SaveConfig and GetConfig converge idempotently", func(t *testing.T) {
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
	})

	t.Run("concurrent GetConfig and TrustAlert remain race-free and idempotent", func(t *testing.T) {
		initAuditTestDB(t)
		db := database.GetDB()
		svc := &AccessAuditService{}
		alice := seedAuditLogicalAccount(t, "alice", map[string]string{"alice__exit-a": "to-exit-a"})
		bob := seedAuditLogicalAccount(t, "bob", map[string]string{"bob__exit-a": "to-exit-a"})
		carol := seedAuditLogicalAccount(t, "carol", map[string]string{"carol__exit-a": "to-exit-a"})
		ingestAuditLines(t, svc, sharingLinesFor("bob__exit-a", "198.51.100.1", "203.0.113.2", "192.0.2.3")+
			sharingLinesFor("carol__exit-a", "198.51.100.11", "203.0.113.12", "192.0.2.13"))
		bobAlerts, err := svc.GetAlerts("2026-11-19", "bob", false, 10)
		if err != nil || len(bobAlerts) != 1 {
			t.Fatalf("bob alerts = %+v (%v), want 1", bobAlerts, err)
		}
		carolAlerts, err := svc.GetAlerts("2026-11-19", "carol", false, 10)
		if err != nil || len(carolAlerts) != 1 {
			t.Fatalf("carol alerts = %+v (%v), want 1", carolAlerts, err)
		}

		cfg := DefaultAuditConfig()
		cfg.TrustedClients = []string{"ALICE"}
		raw, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := upsertSettingKV(db, auditConfigSettingKey, string(raw)); err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 4 {
			wg.Go(func() {
				<-start
				_ = svc.GetConfig()
			})
		}
		wg.Go(func() {
			<-start
			if err := svc.TrustAlert(bobAlerts[0].Id, AuditTrustClient); err != nil {
				t.Error(err)
			}
		})
		wg.Go(func() {
			<-start
			if err := svc.TrustAlert(carolAlerts[0].Id, AuditTrustClient); err != nil {
				t.Error(err)
			}
		})
		close(start)
		wg.Wait()

		got := svc.GetConfig().TrustedClients
		wantBob := formatAuditAccountKey(bob.Id)
		wantCarol := formatAuditAccountKey(carol.Id)
		wantAlice := formatAuditAccountKey(alice.Id)
		if len(got) != 3 || got[0] != wantAlice || !slices.Contains(got, wantBob) || !slices.Contains(got, wantCarol) {
			t.Fatalf("unexpected TrustedClients after concurrent GetConfig+TrustAlert = %v", got)
		}
		if got := sharingAlertsFor(t, svc, "2026-11-19", "bob"); len(got) != 0 {
			t.Fatalf("bob sharing alerts remained after TrustAlert: %v", got)
		}
		if got := sharingAlertsFor(t, svc, "2026-11-19", "carol"); len(got) != 0 {
			t.Fatalf("carol sharing alerts remained after TrustAlert: %v", got)
		}

		var before model.Setting
		if err := db.Where("`key` = ?", auditConfigSettingKey).First(&before).Error; err != nil {
			t.Fatal(err)
		}
		if err := svc.SaveConfig(svc.GetConfig(), false); err != nil {
			t.Fatalf("idempotent SaveConfig failed: %v", err)
		}
		var after model.Setting
		if err := db.Where("`key` = ?", auditConfigSettingKey).First(&after).Error; err != nil {
			t.Fatal(err)
		}
		if after.Value != before.Value {
			t.Fatalf("idempotent save changed stored config: %s vs %s", before.Value, after.Value)
		}
	})
}

func TestAccessAuditTrustedClientsLegacyColonCollision(t *testing.T) {
	t.Run("bound account: emails fail closed when colliding with account names", func(t *testing.T) {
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
		if idMap.isTrustedKey(cfg, auditIdentityKey{rawLower: "account:alice"}) || idMap.isTrustedKey(cfg, auditIdentityKey{rawLower: "account:deleted"}) {
			t.Fatal("legacy account: entry trusted raw literal keys despite collision")
		}
		cfg.TrustedClients = []string{"account:raw@other.test"}
		if err := svc.SaveConfig(cfg, false); err != nil {
			t.Fatal(err)
		}
		if got := svc.GetConfig().TrustedClients; !slices.Equal(got, []string{formatAuditAccountKey(literal.Id)}) {
			t.Fatalf("explicit literal trust = %v, want account/%d", got, literal.Id)
		}
	})

	t.Run("unbound account: legacy and colliding entries fail closed", func(t *testing.T) {
		initAuditTestDB(t)
		db := database.GetDB()
		svc := &AccessAuditService{}
		alice := seedAuditLogicalAccount(t, "alice", map[string]string{"alice__exit-a": "to-exit-a"})
		cfg := DefaultAuditConfig()
		cfg.TrustedClients = []string{"account:alice", "account:deleted"}
		raw, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := upsertSettingKV(db, auditConfigSettingKey, string(raw)); err != nil {
			t.Fatal(err)
		}
		gotCfg := svc.GetConfig()
		idMap, err := loadAuditIdentityMap(db)
		if err != nil {
			t.Fatal(err)
		}
		if idMap.isTrustedKey(gotCfg, auditIdentityKey{accountID: alice.Id}) {
			t.Fatal("legacy account:alice trusted logical account alice")
		}
		if idMap.isTrustedKey(gotCfg, auditIdentityKey{rawLower: "account:alice"}) {
			t.Fatal("legacy account:alice failed open for unbound raw client account:alice")
		}
		if idMap.isTrustedKey(gotCfg, auditIdentityKey{rawLower: "account:deleted"}) {
			t.Fatal("legacy account:deleted failed open for unbound raw client account:deleted")
		}
		// Sharing traffic from unbound account:alice / account:deleted must still alert.
		ingestAuditLines(t, svc, sharingLinesFor("account:alice", "198.51.100.1", "203.0.113.2", "192.0.2.3"))
		ingestAuditLines(t, svc, sharingLinesFor("account:deleted", "198.51.100.11", "203.0.113.12", "192.0.2.13"))
		if got := sharingAlertsFor(t, svc, "2026-11-19", "account:alice"); len(got) != 1 {
			t.Fatalf("unbound account:alice sharing alerts = %v, want 1", got)
		}
		if got := sharingAlertsFor(t, svc, "2026-11-19", "account:deleted"); len(got) != 1 {
			t.Fatalf("unbound account:deleted sharing alerts = %v, want 1", got)
		}

		// Manual SaveConfig of "account:alice" while logical account "alice" exists also fails closed,
		// while a non-colliding unbound "account:unbound@other.test" retains literal unbound trust.
		gotCfg.TrustedClients = []string{"account:alice", "account:unbound@other.test"}
		if err := svc.SaveConfig(gotCfg, true); err != nil {
			t.Fatal(err)
		}
		afterSave := svc.GetConfig()
		if idMap.isTrustedKey(afterSave, auditIdentityKey{accountID: alice.Id}) {
			t.Fatal("manual account:alice trusted logical account alice")
		}
		if idMap.isTrustedKey(afterSave, auditIdentityKey{rawLower: "account:alice"}) {
			t.Fatal("manual account:alice failed open for unbound raw client account:alice")
		}
		if !idMap.isTrustedKey(afterSave, auditIdentityKey{rawLower: "account:unbound@other.test"}) {
			t.Fatal("explicit non-colliding account:unbound@other.test lost literal unbound trust")
		}
	})
}

func TestAccessAuditLegacyTrustedClientEndToEndLifecycle(t *testing.T) {
	initAuditTestDB(t)
	db := database.GetDB()
	svc := &AccessAuditService{}

	alice := seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
		"alice__exit-b": "to-exit-b",
		"alice__exit-c": "to-exit-c",
	})
	emailOwner := seedAuditLogicalAccount(t, "email-owner", map[string]string{
		"email-child@example.test": "legacy",
		"email-owner__exit-b":      "to-exit-b",
		"email-owner__exit-c":      "to-exit-c",
	})
	seedAuditLogicalAccount(t, "conflict-user", map[string]string{
		"conflict__exit-a": "to-exit-a",
		"conflict__exit-b": "to-exit-b",
		"conflict__exit-c": "to-exit-c",
	})
	// Unbound client record whose email collides with logical account "conflict-user".
	if err := db.Create(&model.ClientRecord{
		Email:  "conflict-user",
		UUID:   "conflict-unbound-uuid",
		SubID:  "conflict-unbound-sub",
		Enable: true,
	}).Error; err != nil {
		t.Fatal(err)
	}

	legacyCfg := DefaultAuditConfig()
	legacyCfg.TrustedClients = []string{"ALICE", "email-child@example.test", "missing-future", "conflict-user", "account:alice"}
	raw, err := json.Marshal(legacyCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := upsertSettingKV(db, auditConfigSettingKey, string(raw)); err != nil {
		t.Fatal(err)
	}

	reconciled := svc.GetConfig()
	want := []string{
		formatAuditAccountKey(alice.Id),
		formatAuditAccountKey(emailOwner.Id),
		"missing-future",
		"conflict-user",
		"account:alice",
	}
	if !slices.Equal(reconciled.TrustedClients, want) {
		t.Fatalf("reconciled TrustedClients = %v, want %v", reconciled.TrustedClients, want)
	}

	var b strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&b, "2026/11/19", 14, min, 3, "198.51.100.1", "alice__exit-a")
		writeBurst(&b, "2026/11/19", 14, min, 3, "203.0.113.2", "alice__exit-b")
		writeBurst(&b, "2026/11/19", 14, min, 3, "192.0.2.3", "alice__exit-c")

		writeBurst(&b, "2026/11/19", 14, min, 3, "198.51.100.11", "email-child@example.test")
		writeBurst(&b, "2026/11/19", 14, min, 3, "203.0.113.12", "email-owner__exit-b")
		writeBurst(&b, "2026/11/19", 14, min, 3, "192.0.2.13", "email-owner__exit-c")

		writeBurst(&b, "2026/11/19", 14, min, 3, "198.51.100.21", "conflict__exit-a")
		writeBurst(&b, "2026/11/19", 14, min, 3, "203.0.113.22", "conflict__exit-b")
		writeBurst(&b, "2026/11/19", 14, min, 3, "192.0.2.23", "conflict__exit-c")

		writeBurst(&b, "2026/11/19", 14, min, 3, "198.51.100.31", "conflict-user")
		writeBurst(&b, "2026/11/19", 14, min, 3, "203.0.113.32", "conflict-user")
		writeBurst(&b, "2026/11/19", 14, min, 3, "192.0.2.33", "conflict-user")

		writeBurst(&b, "2026/11/19", 14, min, 3, "198.51.100.41", "account:alice")
		writeBurst(&b, "2026/11/19", 14, min, 3, "203.0.113.42", "account:alice")
		writeBurst(&b, "2026/11/19", 14, min, 3, "192.0.2.43", "account:alice")
	}
	ingestAuditLines(t, svc, b.String())

	if got := sharingAlertsFor(t, svc, "2026-11-19", "alice"); len(got) != 0 {
		t.Fatalf("trusted logical alice alerted: %v", got)
	}
	if got := sharingAlertsFor(t, svc, "2026-11-19", "email-owner"); len(got) != 0 {
		t.Fatalf("trusted email-owner alerted: %v", got)
	}
	if got := sharingAlertsFor(t, svc, "2026-11-19", "conflict-user"); len(got) != 1 {
		t.Fatalf("ambiguous logical conflict-user sharing alerts = %v, want 1", got)
	}
	if got := sharingAlertsFor(t, svc, "2026-11-19", "account:alice"); len(got) != 1 {
		t.Fatalf("legacy account:alice unbound sharing alerts = %v, want 1", got)
	}
	// Verify unbound "conflict-user" client also has a raw sharing alert in DB.
	var rawConflictAlerts []model.AccessAuditAlert
	if err := db.Where("date = ? AND email = ? AND alert_type = ?", "2026-11-19", "conflict-user", AuditAlertAccountSharing).Find(&rawConflictAlerts).Error; err != nil {
		t.Fatal(err)
	}
	if len(rawConflictAlerts) != 1 {
		t.Fatalf("ambiguous unbound conflict-user raw alerts = %+v, want 1", rawConflictAlerts)
	}

	// Rename alice -> alice-v2: trust must follow account ID.
	if err := db.Model(&alice).Update("name", "alice-v2").Error; err != nil {
		t.Fatal(err)
	}
	var bRenamed strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&bRenamed, "2026/11/19", 16, min, 3, "198.51.100.51", "alice__exit-a")
		writeBurst(&bRenamed, "2026/11/19", 16, min, 3, "203.0.113.52", "alice__exit-b")
		writeBurst(&bRenamed, "2026/11/19", 16, min, 3, "192.0.2.53", "alice__exit-c")
	}
	ingestAuditLines(t, svc, bRenamed.String())
	if got := sharingAlertsFor(t, svc, "2026-11-19", "alice-v2"); len(got) != 0 {
		t.Fatalf("renamed alice-v2 lost trust: %v", got)
	}

	// Delete original alice, recreate same-name "alice" AND create "missing-future":
	// neither may inherit old trust.
	if err := db.Delete(&alice).Error; err != nil {
		t.Fatal(err)
	}
	recreated := seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice2__exit-a": "to-exit-a",
		"alice2__exit-b": "to-exit-b",
		"alice2__exit-c": "to-exit-c",
	})
	seedAuditLogicalAccount(t, "missing-future", map[string]string{
		"future__exit-a": "to-exit-a",
		"future__exit-b": "to-exit-b",
		"future__exit-c": "to-exit-c",
	})
	var bRecreated strings.Builder
	for _, min := range []int{2, 12} {
		writeBurst(&bRecreated, "2026/11/19", 17, min, 3, "198.51.100.61", "alice2__exit-a")
		writeBurst(&bRecreated, "2026/11/19", 17, min, 3, "203.0.113.62", "alice2__exit-b")
		writeBurst(&bRecreated, "2026/11/19", 17, min, 3, "192.0.2.63", "alice2__exit-c")

		writeBurst(&bRecreated, "2026/11/19", 17, min, 3, "198.51.100.71", "future__exit-a")
		writeBurst(&bRecreated, "2026/11/19", 17, min, 3, "203.0.113.72", "future__exit-b")
		writeBurst(&bRecreated, "2026/11/19", 17, min, 3, "192.0.2.73", "future__exit-c")
	}
	ingestAuditLines(t, svc, bRecreated.String())
	if got := sharingAlertsFor(t, svc, "2026-11-19", "alice"); len(got) != 1 {
		t.Fatalf("recreated alice inherited deleted account trust: %v", got)
	}
	if got := sharingAlertsFor(t, svc, "2026-11-19", "missing-future"); len(got) != 1 {
		t.Fatalf("new missing-future account inherited unresolved trust: %v", got)
	}

	// Explicitly re-adding recreated "alice" resolves to its new account ID and clears its alert.
	cfg := svc.GetConfig()
	cfg.TrustedClients = append(cfg.TrustedClients, "alice")
	if err := svc.SaveConfig(cfg, true); err != nil {
		t.Fatal(err)
	}
	afterAdd := svc.GetConfig().TrustedClients
	if !slices.Contains(afterAdd, formatAuditAccountKey(recreated.Id)) || slices.Contains(afterAdd, "alice") {
		t.Fatalf("explicitly re-added alice = %v, want %s", afterAdd, formatAuditAccountKey(recreated.Id))
	}
	if got := sharingAlertsFor(t, svc, "2026-11-19", "alice"); len(got) != 0 {
		t.Fatalf("recreated alice still alerted after explicit trust: %v", got)
	}
	if got := sharingAlertsFor(t, svc, "2026-11-19", "missing-future"); len(got) != 1 {
		t.Fatalf("missing-future unexpectedly cleared: %v", got)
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

	// Case 1: Already-acknowledged duplicate legacy raw row coexisting with an acknowledged
	// canonical row stays acknowledged without double-counting and does not leak into onlyUnacked.
	canonAlert := model.AccessAuditAlert{
		CreatedAt: ts + 20, Date: "2026-11-19", Email: fmt.Sprintf("account/%d", acc.Id),
		AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
		RuleName: "domain:restricted.example", Target: "sub.restricted.example:443",
		HitCount: 3, Detail: "Canonical", Acked: true,
	}
	ackedRawDup := model.AccessAuditAlert{
		CreatedAt: ts + 10, Date: "2026-11-19", Email: "alice__exit-b",
		AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
		RuleName: "domain:restricted.example", Target: "sub.restricted.example:443",
		HitCount: 1, Detail: "Raw", Acked: true,
	}
	if err := db.Create(&canonAlert).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&ackedRawDup).Error; err != nil {
		t.Fatal(err)
	}

	svc := &AccessAuditService{}
	full, err := svc.GetAlerts("2026-11-19", "alice", false, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(full) != 1 || full[0].Id != canonAlert.Id || !full[0].Acked || full[0].HitCount != 3 {
		t.Fatalf("full alerts = %+v, want only canonical acked ID %d with HitCount=3", full, canonAlert.Id)
	}
	pending, err := svc.GetAlerts("2026-11-19", "alice", true, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending alerts leaked acked raw duplicate: %+v", pending)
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

	// Case 2: A newly bound client's distinct pre-binding unacknowledged alert must NOT be
	// hidden by the account's previously acknowledged canonical alert.
	bob := seedAuditLogicalAccount(t, "bob", map[string]string{
		"bob__exit-a": "to-exit-a",
	})
	if err := db.Create(&model.ClientRecord{
		Email: "bob-prebind", UUID: "bob-prebind-uuid", SubID: "bob-prebind-sub", Enable: true,
	}).Error; err != nil {
		t.Fatal(err)
	}
	bobCanon := model.AccessAuditAlert{
		CreatedAt: ts + 20, Date: "2026-11-19", Email: formatAuditAccountKey(bob.Id),
		AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
		RuleName: "domain:restricted.example", Target: "sub.restricted.example:443",
		HitCount: 3, Detail: "Bob canonical", Acked: true,
	}
	bobPrebind := model.AccessAuditAlert{
		CreatedAt: ts + 10, Date: "2026-11-19", Email: "bob-prebind",
		AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
		RuleName: "domain:restricted.example", Target: "sub.restricted.example:443",
		HitCount: 1, Detail: "Bob pre-binding", Acked: false,
	}
	if err := db.Create(&bobCanon).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&bobPrebind).Error; err != nil {
		t.Fatal(err)
	}
	if _, _, err := (&AccountService{}).BindClients(nil, nil, bob.Id, ClientAccountBindRequest{
		Emails: []string{"bob-prebind"},
	}); err != nil {
		t.Fatalf("BindClients(bob-prebind): %v", err)
	}

	bobFull, err := svc.GetAlerts("2026-11-19", "bob", false, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(bobFull) != 1 || bobFull[0].Id != bobCanon.Id || bobFull[0].Acked {
		t.Fatalf("bob full alerts after binding = %+v, want 1 unacked canonical alert ID %d", bobFull, bobCanon.Id)
	}
	bobPending, err := svc.GetAlerts("2026-11-19", "bob", true, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(bobPending) != 1 || bobPending[0].Id != bobCanon.Id || bobPending[0].Acked {
		t.Fatalf("bob pending alerts after binding = %+v, want 1 unacked canonical alert ID %d", bobPending, bobCanon.Id)
	}
	if err := svc.AckAlert(bobPending[0].Id); err != nil {
		t.Fatalf("AckAlert(bob): %v", err)
	}
	bobPendingAfterAck, err := svc.GetAlerts("2026-11-19", "bob", true, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(bobPendingAfterAck) != 0 {
		t.Fatalf("bob pending alerts after ack = %+v, want 0", bobPendingAfterAck)
	}
}

func TestAccessAuditSameNameAccountAndUnboundRawIdentityDisambiguation(t *testing.T) {
	initAuditTestDB(t)
	db := database.GetDB()
	svc := &AccessAuditService{}

	cfg := svc.GetConfig()
	cfg.SensitiveDomains = []string{"acct-secret.example", "raw-secret.example", "unicode-acct.example", "unicode-raw.example"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}

	conflictAcc := seedAuditLogicalAccount(t, "conflict-user", map[string]string{
		"conflict__exit-a": "to-exit-a",
		"conflict__exit-b": "to-exit-b",
		"conflict__exit-c": "to-exit-c",
	})
	if err := db.Create(&model.ClientRecord{
		Email:  "conflict-user",
		UUID:   "conflict-unbound-uuid-2",
		SubID:  "conflict-unbound-sub-2",
		Enable: true,
	}).Error; err != nil {
		t.Fatal(err)
	}

	aliceAcc := seedAuditLogicalAccount(t, "alice", map[string]string{
		"alice__exit-a": "to-exit-a",
	})
	if err := db.Create(&model.ClientRecord{
		Email:  "bob",
		UUID:   "bob-unbound-uuid",
		SubID:  "bob-unbound-sub",
		Enable: true,
	}).Error; err != nil {
		t.Fatal(err)
	}

	unicodeAcc := seedAuditLogicalAccount(t, "équipe-conflict", map[string]string{
		"eq__exit-a": "to-exit-a",
	})
	if err := db.Create(&model.ClientRecord{
		Email:  "Équipe-Conflict",
		UUID:   "unicode-unbound-uuid",
		SubID:  "unicode-unbound-sub",
		Enable: true,
	}).Error; err != nil {
		t.Fatal(err)
	}

	var b strings.Builder
	// Logical conflict-user: 2 sharing windows + acct-secret.example + acct-work.example (total 8 hits)
	for _, min := range []int{2, 12} {
		writeBurst(&b, "2026/11/19", 10, min, 3, "198.51.100.1", "conflict__exit-a")
		writeBurst(&b, "2026/11/19", 10, min, 3, "203.0.113.2", "conflict__exit-b")
		writeBurst(&b, "2026/11/19", 10, min, 3, "192.0.2.3", "conflict__exit-c")
	}
	b.WriteString("2026/11/19 10:15:00.000000 from tcp:198.51.100.1:50001 accepted tcp:acct-secret.example:443 [in-1 >> to-exit-a] email: conflict__exit-a\n")
	b.WriteString("2026/11/19 10:15:01.000000 from tcp:198.51.100.1:50002 accepted tcp:acct-work.example:443 [in-1 >> to-exit-b] email: conflict__exit-b\n")

	// Unbound raw conflict-user: 1 sharing subnet only + raw-secret.example + raw-only.example
	b.WriteString("2026/11/19 11:00:01.000000 from tcp:198.51.100.99:50001 accepted tcp:raw-secret.example:443 [in-1 >> direct] email: conflict-user\n")
	b.WriteString("2026/11/19 11:00:02.000000 from tcp:198.51.100.99:50002 accepted tcp:raw-only.example:443 [in-1 >> direct] email: conflict-user\n")
	b.WriteString("2026/11/19 11:00:03.000000 from tcp:198.51.100.99:50003 accepted tcp:raw-only.example:443 [in-1 >> direct] email: conflict-user\n")

	// Unambiguous alice (logical) and bob (unbound raw)
	b.WriteString("2026/11/19 12:00:01.000000 from tcp:203.0.113.50:50001 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: alice__exit-a\n")
	b.WriteString("2026/11/19 12:00:02.000000 from tcp:203.0.113.51:50001 accepted tcp:openai.com:443 [in-1 >> direct] email: bob\n")

	// Unicode colliding pair
	b.WriteString("2026/11/19 13:00:01.000000 from tcp:192.0.2.50:50001 accepted tcp:unicode-acct.example:443 [in-1 >> to-exit-a] email: eq__exit-a\n")
	b.WriteString("2026/11/19 13:00:02.000000 from tcp:192.0.2.51:50001 accepted tcp:unicode-raw.example:443 [in-1 >> direct] email: Équipe-Conflict\n")

	ingestAuditLines(t, svc, b.String())

	summary, err := svc.GetSummary("2026-11-19", 1, AuditAllSources)
	if err != nil {
		t.Fatalf("GetSummary: %v", err)
	}
	byIdentity := make(map[string]AuditClientSummary, len(summary.Clients))
	var conflictRows []AuditClientSummary
	for _, c := range summary.Clients {
		if c.Identity == "" {
			t.Fatalf("summary row missing Identity: %+v", c)
		}
		byIdentity[c.Identity] = c
		if c.Email == "conflict-user" {
			conflictRows = append(conflictRows, c)
		}
	}
	if len(conflictRows) != 2 {
		t.Fatalf("conflict-user summary rows = %+v, want 2 distinct rows", conflictRows)
	}

	wantAcctID := formatAuditAccountKey(conflictAcc.Id)
	wantRawID := formatAuditRawKey("conflict-user")
	acctSum, ok := byIdentity[wantAcctID]
	if !ok {
		t.Fatalf("missing logical conflict-user summary %q in %+v", wantAcctID, summary.Clients)
	}
	rawSum, ok := byIdentity[wantRawID]
	if !ok {
		t.Fatalf("missing unbound raw conflict-user summary %q in %+v", wantRawID, summary.Clients)
	}
	if acctSum.Email != "conflict-user" || rawSum.Email != "conflict-user" {
		t.Fatalf("display emails = (%q, %q), want both conflict-user", acctSum.Email, rawSum.Email)
	}
	if acctSum.TotalHits != 20 || acctSum.HighRiskHits != 1 || !acctSum.SharingAlert {
		t.Fatalf("logical conflict-user summary = %+v, want hits=20 highRisk=1 sharing=true", acctSum)
	}
	if rawSum.TotalHits != 3 || rawSum.HighRiskHits != 1 || rawSum.SharingAlert {
		t.Fatalf("raw conflict-user summary = %+v, want hits=3 highRisk=1 sharing=false", rawSum)
	}

	// Detail by stable identity targets only the intended record.
	acctDetail, err := svc.GetClientDetail(wantAcctID, "2026-11-19", 1, true, AuditAllSources)
	if err != nil {
		t.Fatalf("GetClientDetail(%s): %v", wantAcctID, err)
	}
	if acctDetail.Identity != wantAcctID || acctDetail.Email != "conflict-user" || acctDetail.TotalHits != 20 {
		t.Fatalf("acctDetail = %+v", acctDetail)
	}
	if !slices.Contains(acctDetail.MemberEmails, "conflict__exit-a") {
		t.Fatalf("acctDetail.MemberEmails = %v, want conflict__exit-a", acctDetail.MemberEmails)
	}
	if len(acctDetail.SourceIPs) != 3 {
		t.Fatalf("acctDetail.SourceIPs = %+v, want 3 logical IPs", acctDetail.SourceIPs)
	}
	for _, g := range acctDetail.Domains {
		if g.RootDomain == "raw-secret.example" || g.RootDomain == "raw-only.example" {
			t.Fatalf("acctDetail leaked raw domain %q", g.RootDomain)
		}
	}

	rawDetail, err := svc.GetClientDetail(wantRawID, "2026-11-19", 1, true, AuditAllSources)
	if err != nil {
		t.Fatalf("GetClientDetail(%s): %v", wantRawID, err)
	}
	if rawDetail.Identity != wantRawID || rawDetail.Email != "conflict-user" || rawDetail.TotalHits != 3 {
		t.Fatalf("rawDetail = %+v", rawDetail)
	}
	if len(rawDetail.MemberEmails) != 0 {
		t.Fatalf("rawDetail.MemberEmails = %v, want empty", rawDetail.MemberEmails)
	}
	if len(rawDetail.SourceIPs) != 1 || rawDetail.SourceIPs[0].SrcIP != "198.51.100.99" {
		t.Fatalf("rawDetail.SourceIPs = %+v, want only 198.51.100.99", rawDetail.SourceIPs)
	}
	var sawRawOnly bool
	for _, g := range rawDetail.Domains {
		if g.RootDomain == "acct-secret.example" || g.RootDomain == "acct-work.example" {
			t.Fatalf("rawDetail leaked logical account domain %q", g.RootDomain)
		}
		if g.RootDomain == "raw-only.example" {
			sawRawOnly = true
		}
	}
	if !sawRawOnly {
		t.Fatalf("rawDetail missing raw-only.example: %+v", rawDetail.Domains)
	}

	// Alert filtering by stable identity returns only that record's alerts.
	acctAlerts, err := svc.GetAlerts("2026-11-19", wantAcctID, false, 50)
	if err != nil {
		t.Fatalf("GetAlerts(%s): %v", wantAcctID, err)
	}
	if len(acctAlerts) != 2 {
		t.Fatalf("acctAlerts len = %d, want 2: %+v", len(acctAlerts), acctAlerts)
	}
	for _, a := range acctAlerts {
		if a.Identity != wantAcctID || a.Email != "conflict-user" {
			t.Fatalf("acctAlert identity/email = %q/%q, want %q/conflict-user", a.Identity, a.Email, wantAcctID)
		}
		if strings.Contains(a.Target, "raw-secret.example") {
			t.Fatalf("acctAlerts leaked raw alert: %+v", a)
		}
	}

	rawAlerts, err := svc.GetAlerts("2026-11-19", wantRawID, false, 50)
	if err != nil {
		t.Fatalf("GetAlerts(%s): %v", wantRawID, err)
	}
	if len(rawAlerts) != 1 || rawAlerts[0].Identity != wantRawID || rawAlerts[0].Email != "conflict-user" || !strings.HasPrefix(rawAlerts[0].Target, "raw-secret.example") {
		t.Fatalf("rawAlerts = %+v, want 1 raw-secret.example alert with identity %q", rawAlerts, wantRawID)
	}

	// Bare unambiguous account name & bare colliding name still resolve to the logical account;
	// unambiguous unbound raw name resolves to raw/<email>.
	aliceDetail, err := svc.GetClientDetail("alice", "2026-11-19", 1, true, AuditAllSources)
	if err != nil || aliceDetail.Identity != formatAuditAccountKey(aliceAcc.Id) || aliceDetail.Email != "alice" {
		t.Fatalf("aliceDetail = %+v (%v), want identity %s", aliceDetail, err, formatAuditAccountKey(aliceAcc.Id))
	}
	bareConflictDetail, err := svc.GetClientDetail("conflict-user", "2026-11-19", 1, true, AuditAllSources)
	if err != nil || bareConflictDetail.Identity != wantAcctID {
		t.Fatalf("bare conflict-user detail = %+v (%v), want %s", bareConflictDetail, err, wantAcctID)
	}
	bobDetail, err := svc.GetClientDetail("bob", "2026-11-19", 1, true, AuditAllSources)
	if err != nil || bobDetail.Identity != formatAuditRawKey("bob") || bobDetail.Email != "bob" {
		t.Fatalf("bobDetail = %+v (%v), want raw/bob", bobDetail, err)
	}

	// Unicode colliding pair: raw/équipe-conflict preserves display casing Équipe-Conflict.
	unicodeRawID := formatAuditRawKey("équipe-conflict")
	unicodeAcctID := formatAuditAccountKey(unicodeAcc.Id)
	if byIdentity[unicodeAcctID].Email != "équipe-conflict" || byIdentity[unicodeRawID].Email != "Équipe-Conflict" {
		t.Fatalf("unicode summaries = acct:%+v raw:%+v", byIdentity[unicodeAcctID], byIdentity[unicodeRawID])
	}
	unicodeRawDetail, err := svc.GetClientDetail(unicodeRawID, "2026-11-19", 1, true, AuditAllSources)
	if err != nil || unicodeRawDetail.Identity != unicodeRawID || unicodeRawDetail.Email != "Équipe-Conflict" || len(unicodeRawDetail.Alerts) != 1 || !strings.HasPrefix(unicodeRawDetail.Alerts[0].Target, "unicode-raw.example") {
		t.Fatalf("unicodeRawDetail = %+v (%v)", unicodeRawDetail, err)
	}

	// Deterministic summary ordering when metrics tie (account/ sorts before raw/ for identical display email).
	if err := db.Where("1 = 1").Delete(&model.AccessAuditAlert{}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Where("1 = 1").Delete(&model.AccessAuditDaily{}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Where("1 = 1").Delete(&model.AccessAuditClientIP{}).Error; err != nil {
		t.Fatal(err)
	}
	ingestAuditLines(t, svc, ""+
		"2026/11/19 14:00:01.000000 from tcp:198.51.100.1:50001 accepted tcp:github.com:443 [in-1 >> direct] email: conflict-user\n"+
		"2026/11/19 14:00:02.000000 from tcp:198.51.100.2:50001 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: conflict__exit-a\n")
	tied, err := svc.GetSummary("2026-11-19", 1, AuditAllSources)
	if err != nil || len(tied.Clients) != 2 {
		t.Fatalf("tied summary = %+v (%v), want 2", tied.Clients, err)
	}
	if tied.Clients[0].Identity != wantAcctID || tied.Clients[1].Identity != wantRawID {
		t.Fatalf("tied summary order = [%s, %s], want [%s, %s]", tied.Clients[0].Identity, tied.Clients[1].Identity, wantAcctID, wantRawID)
	}

	// Old JSON response consumers still see expected legacy fields intact alongside additive identity.
	rawJSON, err := json.Marshal(tied.Clients[0])
	if err != nil {
		t.Fatal(err)
	}
	var legacyMap map[string]any
	if err := json.Unmarshal(rawJSON, &legacyMap); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"email", "identity", "totalHits", "uniqueRootDomains", "uniqueIps", "uniqueSubnets", "topDomains"} {
		if _, exists := legacyMap[key]; !exists {
			t.Fatalf("summary JSON missing field %q: %s", key, string(rawJSON))
		}
	}
}

func seedSensitiveAuditHits(t *testing.T, svc *AccessAuditService, emails ...string) {
	t.Helper()
	cfg := svc.GetConfig()
	cfg.SensitiveDomains = []string{"restricted.example"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for i, email := range emails {
		fmt.Fprintf(&b, "2026/11/19 10:00:%02d.000000 from tcp:198.51.100.%d:50001 accepted tcp:sub.restricted.example:443 [in-1 >> to-exit-a] email: %s\n", i+1, i+1, email)
	}
	ingestAuditLines(t, svc, b.String())
}

// Regression: Équipe/équipe (and İ+U+0301/í, keyed apart before the final NFKC)
// both persisted, and the name map picked one, so detail/alerts showed another account.
func TestAccessAuditAmbiguousAccountNameFailsClosedForDetailAndAlerts(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second string
		queries       []string
	}{
		{"accented case", "Équipe", "équipe", []string{"ÉQUIPE", "équipe", "Équipe", "E\u0301QUIPE"}},
		{"Turkish dotted I plus acute", "\u00edzmir", "\u0130\u0301zmir", []string{"\u00edzmir", "i\u0301zmir", "\u00cdZMIR", "\u0130\u0301zmir"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initAuditTestDB(t)
			first := seedAuditLogicalAccount(t, tc.first, map[string]string{"eq-one": "to-exit-a"})
			second := seedAuditLogicalAccount(t, tc.second, map[string]string{"eq-two": "to-exit-a"})
			svc := &AccessAuditService{}
			seedSensitiveAuditHits(t, svc, "eq-one", "eq-two", "eq-two")
			wantMsg := fmt.Sprintf("%s: matches account/%d, account/%d; query by account/<id>", ErrAuditIdentityAmbiguous, first.Id, second.Id)

			for _, query := range tc.queries {
				detail, err := svc.GetClientDetail(query, "2026-11-19", 1, true, AuditAllSources)
				if !errors.Is(err, ErrAuditIdentityAmbiguous) || !strings.HasSuffix(err.Error(), wantMsg) {
					t.Fatalf("GetClientDetail(%+q) err = %v, want %q", query, err, wantMsg)
				}
				if detail.TotalHits != 0 || len(detail.Alerts) != 0 || len(detail.MemberEmails) != 0 || detail.Identity != "" {
					t.Fatalf("GetClientDetail(%+q) leaked data: identity=%q hits=%d alerts=%d members=%v", query, detail.Identity, detail.TotalHits, len(detail.Alerts), detail.MemberEmails)
				}
				alerts, err := svc.GetAlerts("2026-11-19", query, false, 20)
				if !errors.Is(err, ErrAuditIdentityAmbiguous) || len(alerts) != 0 {
					t.Fatalf("GetAlerts(%+q) = %+v (%v), want ambiguity error and no alerts", query, alerts, err)
				}
			}

			for _, want := range []struct {
				acc     model.ClientAccount
				member  string
				hits    int64
				display string
			}{
				{first, "eq-one", 1, tc.first},
				{second, "eq-two", 2, tc.second},
			} {
				stable := fmt.Sprintf("account/%d", want.acc.Id)
				detail, err := svc.GetClientDetail(stable, "2026-11-19", 1, true, AuditAllSources)
				if err != nil {
					t.Fatalf("GetClientDetail(%s): %v", stable, err)
				}
				if detail.Identity != stable || detail.Email != want.display || detail.TotalHits != want.hits ||
					!slices.Equal(detail.MemberEmails, []string{want.member}) || len(detail.Alerts) != 1 || detail.Alerts[0].Identity != stable {
					t.Fatalf("GetClientDetail(%s) = identity:%q email:%q hits:%d members:%v alerts:%+v", stable, detail.Identity, detail.Email, detail.TotalHits, detail.MemberEmails, detail.Alerts)
				}
				alerts, err := svc.GetAlerts("2026-11-19", stable, false, 20)
				if err != nil || len(alerts) != 1 || alerts[0].Identity != stable || alerts[0].Email != want.display {
					t.Fatalf("GetAlerts(%s) = %+v (%v), want only its own alert", stable, alerts, err)
				}
			}
		})
	}
}

// Regression: two accounts' children whose emails differ only by Unicode case
// were merged in the lowered-email map, so a case-variant query picked one.
func TestAccessAuditAmbiguousChildEmailCaseVariantDoesNotResolveToEitherAccount(t *testing.T) {
	initAuditTestDB(t)
	seedAuditLogicalAccount(t, "acct-upper", map[string]string{"Élan": "to-exit-a"})
	seedAuditLogicalAccount(t, "acct-lower", map[string]string{"élan": "to-exit-a"})
	svc := &AccessAuditService{}
	seedSensitiveAuditHits(t, svc, "Élan", "élan")

	detail, err := svc.GetClientDetail("ÉLAN", "2026-11-19", 1, true, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	if detail.Identity != "raw/élan" || detail.TotalHits != 0 || len(detail.Alerts) != 0 || len(detail.MemberEmails) != 0 {
		t.Fatalf("GetClientDetail(ÉLAN) = identity:%q hits:%d alerts:%d members:%v, want unbound raw identity with no data", detail.Identity, detail.TotalHits, len(detail.Alerts), detail.MemberEmails)
	}
	exact, err := svc.GetClientDetail("élan", "2026-11-19", 1, true, AuditAllSources)
	if err != nil || exact.Email != "acct-lower" || exact.TotalHits != 1 {
		t.Fatalf("GetClientDetail(élan exact) = email:%q hits:%d (%v), want acct-lower with 1 hit", exact.Email, exact.TotalHits, err)
	}
}

// Regression: a name trust entry was bound by exact Go lower-case to one of two
// NFC/NFD-confusable accounts instead of staying inert.
func TestAccessAuditTrustedNameMatchingConfusableAccountsStaysInert(t *testing.T) {
	initAuditTestDB(t)
	seedAuditLogicalAccount(t, "\u00c9quipe", nil)
	seedAuditLogicalAccount(t, "E\u0301quipe", nil)
	svc := &AccessAuditService{}
	cfg := svc.GetConfig()
	cfg.TrustedClients = []string{"\u00e9quipe"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}
	if got := svc.GetConfig().TrustedClients; !slices.Equal(got, []string{"\u00e9quipe"}) {
		t.Fatalf("TrustedClients = %q, want the unresolved name entry, not an account/<id>", got)
	}
}

// Catches manual trust matching account names by strings.ToLower while audit lookup
// uses accountNameKey: "STRASSE" stayed a bare raw entry, so Straße was never trusted.
func TestAccessAuditManualTrustResolvesCanonicalAccountName(t *testing.T) {
	initAuditTestDB(t)
	db := database.GetDB()
	street := seedAuditLogicalAccount(t, "Straße", map[string]string{"street-a": "legacy"})
	team := seedAuditLogicalAccount(t, "Équipe", map[string]string{"team-a": "legacy"})
	izmirA := seedAuditLogicalAccount(t, "İzmir", nil)
	izmirB := seedAuditLogicalAccount(t, "izmir", nil)
	measure := seedAuditLogicalAccount(t, "Maße", nil)
	seedAuditLogicalAccount(t, "other", map[string]string{"MASSE": "legacy"})
	if err := db.Create(&model.ClientRecord{Email: "loose@example.test", UUID: "loose-uuid", SubID: "loose-sub", Enable: true}).Error; err != nil {
		t.Fatal(err)
	}
	svc := &AccessAuditService{}
	cfg := svc.GetConfig()
	cfg.TrustedClients = []string{"STRASSE", "ÉQUIPE", "IZMIR", "masse", "loose@example.test"}
	if err := svc.SaveConfig(cfg, false); err != nil {
		t.Fatal(err)
	}
	want := []string{formatAuditAccountKey(street.Id), formatAuditAccountKey(team.Id), "IZMIR", "masse", "loose@example.test"}
	saved := svc.GetConfig()
	if !slices.Equal(saved.TrustedClients, want) {
		t.Fatalf("TrustedClients = %q, want %q", saved.TrustedClients, want)
	}
	idMap, err := loadAuditIdentityMap(db)
	if err != nil {
		t.Fatal(err)
	}
	for _, identity := range []string{"Straße", "STRASSE", "street-a"} {
		key, _, err := idMap.resolveQueryKey(identity)
		if err != nil || key != (auditIdentityKey{accountID: street.Id}) || !idMap.isTrustedKey(saved, key) {
			t.Fatalf("identity %q -> key %+v err %v trusted %v; want trusted account/%d", identity, key, err, idMap.isTrustedKey(saved, key), street.Id)
		}
	}
	if key, _ := idMap.resolveRawKey("team-a"); !idMap.isTrustedKey(saved, key) {
		t.Fatalf("team-a traffic (key %+v) not trusted via ÉQUIPE", key)
	}
	for _, id := range []int{izmirA.Id, izmirB.Id, measure.Id} {
		if idMap.isTrustedKey(saved, auditIdentityKey{accountID: id}) {
			t.Fatalf("ambiguous trust entry granted account/%d", id)
		}
	}
	for raw, trusted := range map[string]bool{"loose@example.test": true, "IZMIR": false, "masse": false} {
		if got := idMap.isTrustedKey(saved, auditIdentityKey{rawLower: auditIdentityFold(raw)}); got != trusted {
			t.Fatalf("raw %q trusted = %v, want %v", raw, got, trusted)
		}
	}
}

// Catches AckAlert reading the target outside its write and never checking the
// UPDATE: a row deleted after that read was "acknowledged" with a nil error.
func TestAccessAuditAckAlertRejectsTargetRemovedAfterFirstRead(t *testing.T) {
	for _, withMember := range []bool{false, true} {
		t.Run(fmt.Sprintf("groupMember=%v", withMember), func(t *testing.T) {
			initAuditTestDB(t)
			db := database.GetDB()
			alert := func(email string) model.AccessAuditAlert {
				return model.AccessAuditAlert{
					CreatedAt: 1, Date: "2026-11-19", Email: email,
					AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
					RuleName: "domain:restricted.example", Target: "sub.restricted.example:443", HitCount: 1,
				}
			}
			target := alert("solo@example.test")
			if err := db.Create(&target).Error; err != nil {
				t.Fatal(err)
			}
			member := alert("SOLO@example.test")
			if withMember {
				if err := db.Create(&member).Error; err != nil {
					t.Fatal(err)
				}
			}
			removed := false
			const hook = "test:remove_alert_after_first_read"
			if err := db.Callback().Query().After("gorm:query").Register(hook, func(tx *gorm.DB) {
				if removed || tx.Statement.Table != "access_audit_alerts" {
					return
				}
				removed = true
				if err := tx.Session(&gorm.Session{NewDB: true}).Exec("DELETE FROM access_audit_alerts WHERE id = ?", target.Id).Error; err != nil {
					t.Errorf("remove target: %v", err)
				}
			}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Callback().Query().Remove(hook) })

			err := (&AccessAuditService{}).AckAlert(target.Id)
			if !removed {
				t.Fatal("AckAlert never read access_audit_alerts; interleaving not exercised")
			}
			if !errors.Is(err, ErrAuditAlertNotFound) {
				t.Fatalf("AckAlert(removed target) err = %v, want ErrAuditAlertNotFound", err)
			}
			if withMember {
				var acked bool
				if err := db.Model(&model.AccessAuditAlert{}).Where("id = ?", member.Id).Pluck("acked", &acked).Error; err != nil {
					t.Fatal(err)
				}
				if acked {
					t.Fatal("group member acknowledged although AckAlert failed")
				}
			}
		})
	}
}

func TestAccessAuditBindingNewChildPreservesPreBindingUnackedAlert(t *testing.T) {
	const date = "2026-11-19"

	setupSensitiveScenario := func(t *testing.T) (*AccessAuditService, model.ClientAccount, uint, uint) {
		t.Helper()
		initAuditTestDB(t)
		db := database.GetDB()
		svc := &AccessAuditService{}
		cfg := svc.GetConfig()
		cfg.SensitiveDomains = []string{"restricted.example"}
		if err := svc.SaveConfig(cfg, false); err != nil {
			t.Fatal(err)
		}

		acc := seedAuditLogicalAccount(t, "alice", map[string]string{
			"alice__exit-a": "to-exit-a",
		})
		if err := db.Create(&model.ClientRecord{
			Email: "child-b", UUID: "child-b-uuid", SubID: "child-b-sub", Enable: true,
		}).Error; err != nil {
			t.Fatal(err)
		}

		// Account A hits sensitive target and admin acknowledges its canonical alert.
		ingestAuditLines(t, svc, "2026/11/19 10:00:01.000000 from tcp:198.51.100.1:50001 accepted tcp:sub.restricted.example:443 [in-1 >> to-exit-a] email: alice__exit-a\n")
		aAlerts, err := svc.GetAlerts(date, "alice", false, 20)
		if err != nil || len(aAlerts) != 1 || aAlerts[0].Acked {
			t.Fatalf("alice initial alerts = %+v (%v), want 1 unacked canonical alert", aAlerts, err)
		}
		canonID := aAlerts[0].Id
		if err := svc.AckAlert(canonID); err != nil {
			t.Fatalf("AckAlert(canonID=%d): %v", canonID, err)
		}

		// Unbound client B independently hits the same sensitive target and stays unacknowledged.
		ingestAuditLines(t, svc, "2026/11/19 10:01:00.000000 from tcp:203.0.113.2:50002 accepted tcp:sub.restricted.example:443 [in-1 >> direct] email: child-b\n")
		bAlerts, err := svc.GetAlerts(date, "child-b", true, 20)
		if err != nil || len(bAlerts) != 1 || bAlerts[0].Acked {
			t.Fatalf("child-b pre-binding alerts = %+v (%v), want 1 unacked raw alert", bAlerts, err)
		}
		rawID := bAlerts[0].Id
		return svc, acc, canonID, rawID
	}

	t.Run("sensitive target pre-binding unacked alert survives binding, reopenOnGrowth=false refresh, and ack", func(t *testing.T) {
		svc, acc, canonID, rawID := setupSensitiveScenario(t)
		db := database.GetDB()
		wantIdentity := formatAuditAccountKey(acc.Id)

		// Before binding: all alerts, onlyUnacked, and routine refresh keep A acked and B unacked.
		allBefore, err := svc.GetAlerts(date, "", false, 20)
		if err != nil || len(allBefore) != 2 {
			t.Fatalf("all alerts before binding = %+v (%v), want 2", allBefore, err)
		}
		unackedBefore, err := svc.GetAlerts(date, "", true, 20)
		if err != nil || len(unackedBefore) != 1 || unackedBefore[0].Id != rawID || unackedBefore[0].Acked {
			t.Fatalf("onlyUnacked before binding = %+v (%v), want only child-b ID %d", unackedBefore, err, rawID)
		}
		ingestAuditLines(t, svc, ""+
			"2026/11/19 10:02:00.000000 from tcp:198.51.100.1:50003 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: alice__exit-a\n"+
			"2026/11/19 10:02:01.000000 from tcp:203.0.113.2:50004 accepted tcp:github.com:443 [in-1 >> direct] email: child-b\n")
		aAfterPreRefresh, err := svc.GetAlerts(date, "alice", false, 20)
		if err != nil || len(aAfterPreRefresh) != 1 || !aAfterPreRefresh[0].Acked {
			t.Fatalf("alice after pre-binding refresh = %+v (%v), want 1 acked", aAfterPreRefresh, err)
		}
		bAfterPreRefresh, err := svc.GetAlerts(date, "child-b", true, 20)
		if err != nil || len(bAfterPreRefresh) != 1 || bAfterPreRefresh[0].Id != rawID || bAfterPreRefresh[0].Acked {
			t.Fatalf("child-b after pre-binding refresh = %+v (%v), want 1 unacked ID %d", bAfterPreRefresh, err, rawID)
		}

		// Bind B to A.
		if _, _, err := (&AccountService{}).BindClients(nil, nil, acc.Id, ClientAccountBindRequest{
			Emails: []string{"child-b"},
		}); err != nil {
			t.Fatalf("BindClients(child-b): %v", err)
		}

		// Immediately after binding (before refresh): read paths must expose the unacked state.
		allAfterBind, err := svc.GetAlerts(date, "alice", false, 20)
		if err != nil || len(allAfterBind) != 1 || allAfterBind[0].Id != canonID || allAfterBind[0].Identity != wantIdentity || allAfterBind[0].Acked {
			t.Fatalf("alice all alerts after binding = %+v (%v), want 1 unacked canonical alert ID %d", allAfterBind, err, canonID)
		}
		unackedAfterBind, err := svc.GetAlerts(date, "alice", true, 20)
		if err != nil || len(unackedAfterBind) != 1 || unackedAfterBind[0].Id != canonID || unackedAfterBind[0].Acked {
			t.Fatalf("alice onlyUnacked after binding = %+v (%v), want 1 unacked alert ID %d", unackedAfterBind, err, canonID)
		}
		globalUnackedAfterBind, err := svc.GetAlerts(date, "", true, 20)
		if err != nil || len(globalUnackedAfterBind) != 1 || globalUnackedAfterBind[0].Id != canonID || globalUnackedAfterBind[0].Acked {
			t.Fatalf("global onlyUnacked after binding = %+v (%v), want 1 unacked alert ID %d", globalUnackedAfterBind, err, canonID)
		}
		summaryAfterBind, err := svc.GetSummary(date, 1, AuditAllSources)
		if err != nil || summaryAfterBind.UnackedAlerts != 1 {
			t.Fatalf("summary after binding = %+v (%v), want UnackedAlerts=1", summaryAfterBind, err)
		}
		detailAfterBind, err := svc.GetClientDetail("alice", date, 1, true, AuditAllSources)
		if err != nil || len(detailAfterBind.Alerts) != 1 || detailAfterBind.Alerts[0].Acked {
			t.Fatalf("detail after binding = %+v (%v), want 1 unacked alert", detailAfterBind.Alerts, err)
		}

		// Routine refresh after binding (sensitive target uses reopenOnGrowth=false):
		// B's unacknowledged pre-binding event must survive consolidation and remain unacked.
		ingestAuditLines(t, svc, "2026/11/19 10:05:00.000000 from tcp:198.51.100.1:50005 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: alice__exit-a\n")
		var persisted []model.AccessAuditAlert
		if err := db.Order("id ASC").Find(&persisted).Error; err != nil {
			t.Fatal(err)
		}
		if len(persisted) != 1 || persisted[0].Id != canonID || persisted[0].Email != wantIdentity || persisted[0].HitCount != 2 || persisted[0].Acked {
			t.Fatalf("persisted rows after post-binding refresh = %+v, want 1 unacked canonical row ID %d with HitCount=2", persisted, canonID)
		}
		unackedAfterRefresh, err := svc.GetAlerts(date, "alice", true, 20)
		if err != nil || len(unackedAfterRefresh) != 1 || unackedAfterRefresh[0].Id != canonID || unackedAfterRefresh[0].HitCount != 2 || unackedAfterRefresh[0].Acked {
			t.Fatalf("onlyUnacked after post-binding refresh = %+v (%v), want 1 unacked ID %d HitCount=2", unackedAfterRefresh, err, canonID)
		}

		// Ack the displayed alert and refresh again: stays acknowledged with no reappearance under a new ID.
		if err := svc.AckAlert(unackedAfterRefresh[0].Id); err != nil {
			t.Fatalf("AckAlert after refresh: %v", err)
		}
		ingestAuditLines(t, svc, "2026/11/19 10:06:00.000000 from tcp:203.0.113.2:50006 accepted tcp:github.com:443 [in-1 >> direct] email: child-b\n")
		unackedFinal, err := svc.GetAlerts(date, "", true, 20)
		if err != nil || len(unackedFinal) != 0 {
			t.Fatalf("onlyUnacked after ack+refresh = %+v (%v), want 0", unackedFinal, err)
		}
		allFinal, err := svc.GetAlerts(date, "alice", false, 20)
		if err != nil || len(allFinal) != 1 || allFinal[0].Id != canonID || !allFinal[0].Acked || allFinal[0].HitCount != 2 {
			t.Fatalf("all alerts after ack+refresh = %+v (%v), want 1 acked ID %d HitCount=2", allFinal, err, canonID)
		}
	})

	t.Run("ack immediately after binding acknowledges both A and B rows and refresh does not reopen", func(t *testing.T) {
		svc, acc, canonID, rawID := setupSensitiveScenario(t)
		db := database.GetDB()
		if _, _, err := (&AccountService{}).BindClients(nil, nil, acc.Id, ClientAccountBindRequest{
			Emails: []string{"child-b"},
		}); err != nil {
			t.Fatalf("BindClients(child-b): %v", err)
		}

		pending, err := svc.GetAlerts(date, "alice", true, 20)
		if err != nil || len(pending) != 1 || pending[0].Id != canonID || pending[0].Acked {
			t.Fatalf("pending immediately after binding = %+v (%v), want 1 unacked ID %d", pending, err, canonID)
		}
		if err := svc.AckAlert(pending[0].Id); err != nil {
			t.Fatalf("AckAlert immediately after binding: %v", err)
		}

		// Both persisted rows (canonical A and pre-binding raw B) must be acknowledged.
		var rows []model.AccessAuditAlert
		if err := db.Where("id IN ?", []uint{canonID, rawID}).Order("id ASC").Find(&rows).Error; err != nil {
			t.Fatal(err)
		}
		if len(rows) != 2 || !rows[0].Acked || !rows[1].Acked {
			t.Fatalf("persisted rows after immediate AckAlert = %+v, want both %d and %d acked", rows, canonID, rawID)
		}
		if got, err := svc.GetAlerts(date, "", true, 20); err != nil || len(got) != 0 {
			t.Fatalf("onlyUnacked after immediate AckAlert = %+v (%v), want 0", got, err)
		}

		// Subsequent routine refresh must consolidate into the canonical ID and stay acknowledged.
		ingestAuditLines(t, svc, "2026/11/19 10:07:00.000000 from tcp:198.51.100.1:50007 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: alice__exit-a\n")
		var afterRefresh []model.AccessAuditAlert
		if err := db.Order("id ASC").Find(&afterRefresh).Error; err != nil {
			t.Fatal(err)
		}
		if len(afterRefresh) != 1 || afterRefresh[0].Id != canonID || !afterRefresh[0].Acked || afterRefresh[0].HitCount != 2 {
			t.Fatalf("persisted rows after refresh = %+v, want single acked row ID %d HitCount=2", afterRefresh, canonID)
		}
		if got, err := svc.GetAlerts(date, "", true, 20); err != nil || len(got) != 0 {
			t.Fatalf("onlyUnacked after refresh = %+v (%v), want 0", got, err)
		}
	})

	t.Run("already-acknowledged duplicate legacy rows do not reopen on read or refresh", func(t *testing.T) {
		initAuditTestDB(t)
		db := database.GetDB()
		svc := &AccessAuditService{}
		cfg := svc.GetConfig()
		cfg.SensitiveDomains = []string{"restricted.example"}
		if err := svc.SaveConfig(cfg, false); err != nil {
			t.Fatal(err)
		}
		seedAuditLogicalAccount(t, "alice", map[string]string{
			"alice__exit-a": "to-exit-a",
			"alice__exit-b": "to-exit-b",
		})
		ingestAuditLines(t, svc, ""+
			"2026/11/19 10:00:01.000000 from tcp:198.51.100.1:50001 accepted tcp:sub.restricted.example:443 [in-1 >> to-exit-a] email: alice__exit-a\n"+
			"2026/11/19 10:00:02.000000 from tcp:198.51.100.1:50002 accepted tcp:sub.restricted.example:443 [in-1 >> to-exit-b] email: alice__exit-b\n")
		alerts, err := svc.GetAlerts(date, "alice", false, 20)
		if err != nil || len(alerts) != 1 {
			t.Fatalf("initial alerts = %+v (%v), want 1", alerts, err)
		}
		canonID := alerts[0].Id
		if err := svc.AckAlert(canonID); err != nil {
			t.Fatal(err)
		}

		// Seed an already-acknowledged duplicate legacy raw row alongside the acked canonical row.
		if err := db.Create(&model.AccessAuditAlert{
			CreatedAt: alerts[0].CreatedAt, Date: date, Email: "alice__exit-b",
			AlertType: AuditAlertSensitiveDomain, Severity: AuditRiskHigh,
			RuleName: alerts[0].RuleName, Target: alerts[0].Target,
			HitCount: 1, Detail: "Legacy acked duplicate", Acked: true,
		}).Error; err != nil {
			t.Fatal(err)
		}

		if got, err := svc.GetAlerts(date, "alice", true, 20); err != nil || len(got) != 0 {
			t.Fatalf("onlyUnacked before refresh = %+v (%v), want 0", got, err)
		}
		ingestAuditLines(t, svc, "2026/11/19 10:05:00.000000 from tcp:198.51.100.1:50003 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: alice__exit-a\n")
		if got, err := svc.GetAlerts(date, "alice", true, 20); err != nil || len(got) != 0 {
			t.Fatalf("onlyUnacked after routine refresh = %+v (%v), want 0", got, err)
		}
		if err := svc.ReevaluateRules(); err != nil {
			t.Fatalf("ReevaluateRules: %v", err)
		}
		allAfter, err := svc.GetAlerts(date, "alice", false, 20)
		if err != nil || len(allAfter) != 1 || allAfter[0].Id != canonID || !allAfter[0].Acked || allAfter[0].HitCount != 2 {
			t.Fatalf("alerts after ReevaluateRules = %+v (%v), want 1 acked ID %d HitCount=2", allAfter, err, canonID)
		}
	})

	t.Run("account sharing pre-binding unacked alert survives binding and refresh without peak growth", func(t *testing.T) {
		initAuditTestDB(t)
		db := database.GetDB()
		svc := &AccessAuditService{}
		acc := seedAuditLogicalAccount(t, "alice", map[string]string{
			"alice__exit-a": "to-exit-a",
		})
		if err := db.Create(&model.ClientRecord{
			Email: "child-b", UUID: "child-b-share-uuid", SubID: "child-b-share-sub", Enable: true,
		}).Error; err != nil {
			t.Fatal(err)
		}

		// A triggers 3 concurrent subnets at 15:00-15:19 -> acked canonical sharing alert (HitCount=3).
		var bA strings.Builder
		for _, min := range []int{2, 12} {
			writeBurst(&bA, "2026/11/19", 15, min, 3, "198.51.100.1", "alice__exit-a")
			writeBurst(&bA, "2026/11/19", 15, min, 3, "203.0.113.2", "alice__exit-a")
			writeBurst(&bA, "2026/11/19", 15, min, 3, "192.0.2.3", "alice__exit-a")
		}
		ingestAuditLines(t, svc, bA.String())
		aShare, err := svc.GetAlerts(date, "alice", false, 20)
		if err != nil || len(aShare) != 1 || aShare[0].HitCount != 3 {
			t.Fatalf("alice initial sharing alerts = %+v (%v), want 1 alert with HitCount=3", aShare, err)
		}
		canonID := aShare[0].Id
		if err := svc.AckAlert(canonID); err != nil {
			t.Fatal(err)
		}

		// Unbound B independently triggers 3 concurrent subnets at 16:00-16:19 (same peak=3, non-overlapping hour).
		var bB strings.Builder
		for _, min := range []int{2, 12} {
			writeBurst(&bB, "2026/11/19", 16, min, 3, "198.51.100.11", "child-b")
			writeBurst(&bB, "2026/11/19", 16, min, 3, "203.0.113.12", "child-b")
			writeBurst(&bB, "2026/11/19", 16, min, 3, "192.0.2.13", "child-b")
		}
		ingestAuditLines(t, svc, bB.String())

		// Also verify legacy "same-hour subnets" pre-binding unacked target cannot be hidden on read.
		if _, _, err := (&AccountService{}).BindClients(nil, nil, acc.Id, ClientAccountBindRequest{
			Emails: []string{"child-b"},
		}); err != nil {
			t.Fatalf("BindClients(child-b): %v", err)
		}

		// Switch B's raw row target to legacy "same-hour subnets" briefly to verify read merge handles both targets.
		if err := db.Model(&model.AccessAuditAlert{}).
			Where("email = ? AND target = ?", "child-b", auditTargetConcurrentSubnets).
			Update("target", auditTargetLegacyConcurrentSubnets).Error; err != nil {
			t.Fatal(err)
		}
		unackedLegacyTarget, err := svc.GetAlerts(date, "alice", true, 20)
		if err != nil || len(unackedLegacyTarget) != 1 || unackedLegacyTarget[0].Id != canonID || unackedLegacyTarget[0].Target != auditTargetConcurrentSubnets || unackedLegacyTarget[0].Acked {
			t.Fatalf("onlyUnacked with legacy same-hour child = %+v (%v), want 1 unacked concurrent-subnets ID %d", unackedLegacyTarget, err, canonID)
		}

		// Refresh: peak stays 3 (not > maxPrevHits), yet B's unacked alert must survive consolidation.
		ingestAuditLines(t, svc, "2026/11/19 17:00:00.000000 from tcp:198.51.100.1:50008 accepted tcp:github.com:443 [in-1 >> to-exit-a] email: alice__exit-a\n")
		unackedAfterRefresh, err := svc.GetAlerts(date, "alice", true, 20)
		if err != nil || len(unackedAfterRefresh) != 1 || unackedAfterRefresh[0].Id != canonID || unackedAfterRefresh[0].HitCount != 3 || unackedAfterRefresh[0].Acked {
			t.Fatalf("sharing onlyUnacked after refresh = %+v (%v), want 1 unacked ID %d HitCount=3", unackedAfterRefresh, err, canonID)
		}
		if err := svc.AckAlert(canonID); err != nil {
			t.Fatal(err)
		}
		ingestAuditLines(t, svc, "2026/11/19 17:01:00.000000 from tcp:203.0.113.12:50009 accepted tcp:github.com:443 [in-1 >> direct] email: child-b\n")
		if got, err := svc.GetAlerts(date, "alice", true, 20); err != nil || len(got) != 0 {
			t.Fatalf("sharing onlyUnacked after ack+refresh = %+v (%v), want 0", got, err)
		}
	})
}
