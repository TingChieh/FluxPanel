package service

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
	"github.com/TingChieh/FluxPanel/internal/testpg"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

func initPostgresServiceDB(t *testing.T) {
	t.Helper()
	testpg.IsolateTest(t)
	if err := database.InitDB(""); err != nil {
		t.Fatalf("InitDB(postgres): %v", err)
	}
	t.Cleanup(func() { _ = database.CloseDB() })
}

func TestAccessAuditPostgresUpsertAndMergedReads(t *testing.T) {
	initPostgresServiceDB(t)
	db := database.GetDB()
	loc := time.UTC

	// Upsert twice to exercise ON CONFLICT DO UPDATE column qualification on Postgres.
	daily := map[dailyAggKey]*dailyAggVal{
		{date: "2026-12-20", email: " \u3000Älice ", domain: "example.com", port: 443}: {
			rootDomain: "example.com", outbound: "direct", category: AuditCatSensitive,
			riskLevel: 2, ruleHit: "rule-a", hits: 3, firstSeen: 1000, lastSeen: 2000,
		},
		{date: "2026-12-20", email: "victor", domain: "example.com", port: 443}: {
			rootDomain: "example.com", outbound: "direct", category: AuditCatSensitive,
			riskLevel: 1, ruleHit: "rule-v", hits: 2, firstSeen: 1000, lastSeen: 2000,
		},
	}
	if err := upsertDailyRows(db, daily); err != nil {
		t.Fatalf("upsertDailyRows 1: %v", err)
	}
	daily[dailyAggKey{date: "2026-12-20", email: " \u3000Älice ", domain: "example.com", port: 443}].hits = 4
	daily[dailyAggKey{date: "2026-12-20", email: " \u3000Älice ", domain: "example.com", port: 443}].lastSeen = 3000
	if err := upsertDailyRows(db, daily); err != nil {
		t.Fatalf("upsertDailyRows 2: %v", err)
	}
	var gotDaily model.AccessAuditDaily
	if err := db.Where("email = ?", " \u3000Älice ").First(&gotDaily).Error; err != nil || gotDaily.HitCount != 7 || gotDaily.LastSeen != 3000 {
		t.Fatalf("daily row = %+v, err = %v", gotDaily, err)
	}

	// Audit spellings must preserve leading/trailing 'v' and match Unicode case + U+3000 whitespace.
	spellings, err := auditEmailSpellings(db, auditDailiesTable, []string{auditIdentityFold("älice"), auditIdentityFold("Victor")})
	if err != nil {
		t.Fatalf("auditEmailSpellings: %v", err)
	}
	if len(spellings) != 2 {
		t.Fatalf("spellings = %q, want both Älice and victor", spellings)
	}

	// Upsert client IP and alerts (including reopenOnGrowth on acked row + merged read).
	ipMap := map[ipAggKey]*ipAggVal{
		{date: "2026-12-20", email: " \u3000Älice ", srcIP: "198.51.100.1"}: {
			subnet: "198.51.100.0/24", hits: 2, firstSeen: 1000, lastSeen: 2000, activeHours: 1,
		},
	}
	if err := upsertClientIPRows(db, ipMap, loc); err != nil {
		t.Fatalf("upsertClientIPRows: %v", err)
	}

	alert1 := newTargetAlert("2026-12-20", " \u3000Älice ", "example.com", 443, AuditCatSensitive, 2, "rule-a", 3, 2000, "198.51.100.1")
	if err := upsertAuditAlert(db, alert1, true); err != nil {
		t.Fatalf("upsertAuditAlert 1: %v", err)
	}
	if err := db.Model(&model.AccessAuditAlert{}).Where("id > 0").Update("acked", true).Error; err != nil {
		t.Fatalf("ack alert: %v", err)
	}
	alert1.HitCount = 6
	alert1.CreatedAt = 3000
	if err := upsertAuditAlert(db, alert1, true); err != nil {
		t.Fatalf("upsertAuditAlert 2 (reopen): %v", err)
	}
	alert2 := newTargetAlert("2026-12-20", "bob", "bad.test", 80, AuditCatSensitive, 1, "rule-b", 1, 1500, "198.51.100.2")
	if err := upsertAuditAlert(db, alert2, true); err != nil {
		t.Fatalf("upsertAuditAlert bob: %v", err)
	}

	idMap := &auditIdentityMap{}
	var merged []model.AccessAuditAlert
	err = database.ReadSnapshot(db, func(tx *gorm.DB) error {
		var loadErr error
		merged, loadErr = loadMergedAuditAlerts(tx, idMap, auditAlertScope{startDate: "2026-12-01", endDate: "2026-12-31"}, true, 1)
		return loadErr
	})
	if err != nil {
		t.Fatalf("loadMergedAuditAlerts: %v", err)
	}
	if len(merged) != 1 || merged[0].Acked || merged[0].HitCount != 6 {
		t.Fatalf("merged alerts = %+v, want 1 unacked alert with HitCount=6", merged)
	}
}

func TestTrafficLedgerAndNodeBaselinePostgres(t *testing.T) {
	initPostgresServiceDB(t)
	db := database.GetDB()
	svc := &InboundService{}

	// Two upserts exercise ClampedAddExpr with table-qualified column on Postgres.
	if err := svc.upsertNodeBaseline(db, 1, "alice", nodeTrafficCounter{Up: 100, Down: 200}, 100, 200, false); err != nil {
		t.Fatalf("upsertNodeBaseline 1: %v", err)
	}
	if err := svc.upsertNodeBaseline(db, 1, "alice", nodeTrafficCounter{Up: 150, Down: 250}, 50, 50, false); err != nil {
		t.Fatalf("upsertNodeBaseline 2: %v", err)
	}
	var row model.NodeClientTraffic
	if err := db.Where("node_id = ? AND email = ?", 1, "alice").First(&row).Error; err != nil {
		t.Fatalf("load node baseline: %v", err)
	}
	if row.AccUp != 150 || row.AccDown != 250 {
		t.Fatalf("node baseline acc = (%d, %d), want (150, 250)", row.AccUp, row.AccDown)
	}

	// Near-MaxInt64 additions must clamp cleanly instead of raising PG BIGINT overflow (22003).
	const halfHuge = int64(5_000_000_000_000_000_000)
	if err := svc.upsertNodeBaseline(db, 2, "huge", nodeTrafficCounter{Up: halfHuge, Down: halfHuge}, halfHuge, halfHuge, false); err != nil {
		t.Fatalf("upsertNodeBaseline huge 1: %v", err)
	}
	if err := svc.upsertNodeBaseline(db, 2, "huge", nodeTrafficCounter{Up: halfHuge, Down: halfHuge}, halfHuge, halfHuge, false); err != nil {
		t.Fatalf("upsertNodeBaseline huge 2 (clamped): %v", err)
	}
	var hugeRow model.NodeClientTraffic
	if err := db.Where("node_id = ? AND email = ?", 2, "huge").First(&hugeRow).Error; err != nil {
		t.Fatalf("load huge baseline: %v", err)
	}
	if hugeRow.AccUp != database.TrafficMax || hugeRow.AccDown != database.TrafficMax {
		t.Fatalf("huge baseline acc = (%d, %d), want (%d, %d)", hugeRow.AccUp, hugeRow.AccDown, database.TrafficMax, database.TrafficMax)
	}

	ibHuge := &model.Inbound{
		UserId: 1, Tag: "0.0.0.0:443-vless", Protocol: model.VLESS, Port: 443, Enable: true,
		Up: halfHuge, Down: halfHuge, Total: halfHuge + 1,
		Settings: `{"clients":[]}`, StreamSettings: `{}`,
	}
	if err := db.Create(ibHuge).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	if err := db.Create(&model.ClientRecord{Email: "huge", Enable: true, TotalGB: halfHuge + 1}).Error; err != nil {
		t.Fatalf("seed huge client: %v", err)
	}
	if err := db.Create(&xray.ClientTraffic{InboundId: ibHuge.Id, Enable: true, Email: "huge", Up: halfHuge, Down: halfHuge, Total: halfHuge + 1}).Error; err != nil {
		t.Fatalf("seed huge client_traffic: %v", err)
	}
	if err := svc.mergeNodeClientTraffic(db, xray.ClientTraffic{Email: "huge", Enable: false, Total: halfHuge + 1}, nodeTrafficCounter{Up: halfHuge, Down: halfHuge}, false, halfHuge, halfHuge, time.Now().UnixMilli()); err != nil {
		t.Fatalf("mergeNodeClientTraffic huge: %v", err)
	}
	if _, err := quotaDisabledInbound(db, ibHuge.Id, time.Now().UnixMilli()); err != nil {
		t.Fatalf("quotaDisabledInbound huge: %v", err)
	}
	cond, args := depletedCond(db)
	var depletedCount int64
	if err := db.Model(&xray.ClientTraffic{}).Where(cond, args...).Count(&depletedCount).Error; err != nil || depletedCount != 1 {
		t.Fatalf("depletedCond huge count=%d err=%v", depletedCount, err)
	}
	q := newClientQuery(db, time.Now().UnixMilli(), int64(time.Hour/time.Millisecond), 1024)
	var summaryDepleted int64
	if err := q.from().Where(q.depletedExpr()).Count(&summaryDepleted).Error; err != nil || summaryDepleted != 1 {
		t.Fatalf("clientQuery depleted huge count=%d err=%v", summaryDepleted, err)
	}

	// TrafficHourly + RenameTrafficHistoryTx on PostgreSQL.
	if err := db.Create(&model.TrafficHourly{HourBucket: 3600, NodeId: 0, Email: "alice", LandingTag: "direct", Up: 10, Down: 20}).Error; err != nil {
		t.Fatalf("seed hourly: %v", err)
	}
	if err := RenameTrafficHistoryTx(db, "alice", "alice2"); err != nil {
		t.Fatalf("RenameTrafficHistoryTx: %v", err)
	}
	var renamed model.TrafficHourly
	if err := db.Where("email = ?", "alice2").First(&renamed).Error; err != nil || renamed.Up != 10 {
		t.Fatalf("renamed hourly = %+v, err = %v", renamed, err)
	}

	// MigrationRequirements runs cleanly on Postgres (position() tag cleanup, no VACUUM main).
	if err := svc.MigrationRequirements(); err != nil {
		t.Fatalf("MigrationRequirements(postgres): %v", err)
	}
	var ib model.Inbound
	if err := db.First(&ib, ibHuge.Id).Error; err != nil || ib.Tag != "443-vless" {
		t.Fatalf("cleaned tag = %q, err = %v, want 443-vless", ib.Tag, err)
	}

	// Concurrent duplicate AccountService.Create must map to a friendly conflict error.
	acctSvc := &AccountService{}
	start := make(chan struct{})
	errs := make([]error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	for i := range 2 {
		go func(idx int) {
			defer wg.Done()
			<-start
			_, errs[idx] = acctSvc.Create(ClientAccountMutation{Name: "dup-pg-acct"})
		}(i)
	}
	close(start)
	wg.Wait()
	succeeded, conflicts := 0, 0
	for _, err := range errs {
		if err == nil {
			succeeded++
		} else if strings.Contains(err.Error(), "already exists") {
			conflicts++
		} else {
			t.Fatalf("unexpected duplicate account error (raw 23505 leaked?): %v", err)
		}
	}
	if succeeded != 1 || conflicts != 1 {
		t.Fatalf("concurrent duplicate account create: succeeded=%d conflicts=%d errs=%v", succeeded, conflicts, errs)
	}
}

func TestRenewalPairingDispatchRetirePostgres(t *testing.T) {
	initPostgresServiceDB(t)
	now := int64(1_800_000_000_000)

	tokenID := int64(1)

	if err := PairTarget(1, "B", "M", 4, "once", now); err != nil {
		t.Fatalf("PairTarget: %v", err)
	}
	if err := PairAuthority("M", "B", 4, "bearer", &tokenID, nil, "once", now); err != nil {
		t.Fatalf("PairAuthority: %v", err)
	}
	if err := database.GetDB().Exec("UPDATE master_peer SET enrolled=true WHERE target_id='B'").Error; err != nil {
		t.Fatalf("mark master_peer enrolled: %v", err)
	}
	clock, err := replica.NewClock("b7")
	if err != nil {
		t.Fatal(err)
	}
	store, err := replica.New(database.GetDB(), clock)
	if err != nil {
		t.Fatal(err)
	}
	enr, err := store.Enroll(lc.LifecycleEnroll{
		V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r1", Nonce: "once", Capability: lc.Capability,
	}, now, now+5)
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}

	disp := NewRenewalDispatcher()
	buildApply := func(gen string) lc.LifecycleApply {
		a := lc.LifecycleApply{
			Inbound: lc.LifecycleInbound{
				Total: "0", ExpiryTime: "0", Port: 443, Protocol: "vless", Enable: true, Tag: "t",
				ShareAddrStrategy: "node", Settings: `{"clients":[{"email":"alice","enable":true,"id":"0b6d5c2e-7c1a-4f4e-9d3b-000000000000","totalGB":1000}]}`,
				StreamSettings: "{}", Sniffing: "{}", TrafficReset: "never",
			},
			Lifecycle: lc.LifecycleConfig{
				LifecyclePeer: enr.LifecyclePeer,
				InboundID:     "i9", Generation: gen, Operation: "replace", Enabled: true, EnableEpoch: "1",
				Members: []lc.LifecycleMember{{
					ClientID: "c7", Email: "alice", Membership: "1", ContractID: "p1", Kind: "standalone", Owner: "master",
					Revision: gen, MemberRevision: gen, Period: "1", Window: "0", EndMS: "0", DelayedMS: "0", ActivationVersion: "0",
					Policy: lc.LifecyclePolicy{Mode: "none", Value: 0, Zone: "UTC", Cap: "0", Spent: "0", QuotaBytes: "1000"},
					Allow:  true, Stops: []lc.LifecycleStop{},
				}},
				Removed:       []lc.LifecycleRemoval{},
				InitialLeases: []lc.LifecycleGrant{},
			},
		}
		var digestErr error
		if a.Digest, digestErr = a.ConfigDigest(); digestErr != nil {
			t.Fatal(digestErr)
		}
		return a
	}

	a1 := buildApply("1")
	if err := disp.PublishDesired(a1); err != nil {
		t.Fatalf("PublishDesired(1): %v", err)
	}
	// Concurrent PublishDesired(2) vs PublishDesired(3) must settle on generation 3.
	a2 := buildApply("2")
	a3 := buildApply("3")
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_ = disp.PublishDesired(a2)
	}()
	go func() {
		defer wg.Done()
		<-start
		_ = disp.PublishDesired(a3)
	}()
	close(start)
	wg.Wait()
	var desiredGen int64
	if err := database.GetDB().Raw("SELECT generation FROM desired_inbound WHERE target_id='B' AND inbound_id='i9'").Scan(&desiredGen).Error; err != nil || desiredGen != 3 {
		t.Fatalf("concurrent PublishDesired settled on gen=%d (err=%v), want 3", desiredGen, err)
	}

	due, err := dueDeliveries("B", now+1000)
	if err != nil || len(due) != 1 || due[0].InboundID != "i9" {
		t.Fatalf("dueDeliveries = %+v, err = %v", due, err)
	}
	if _, err := store.Apply(a3, now+100); err != nil {
		t.Fatalf("store.Apply: %v", err)
	}
	inbounds, emails, err := managedLifecycleSet(database.GetDB())
	if err != nil || !emails["alice"] || len(inbounds) != 0 {
		t.Fatalf("managedLifecycleSet = (%v, %v, %v)", inbounds, emails, err)
	}

	// String "true" in credentialRemoved must NOT mark a removed link as withdrawn.
	if err := database.GetDB().Exec(`UPDATE replica_link SET removed=true, status='{"email":"alice","credentialRemoved":"true","drainState":"complete"}' WHERE client_id='c7'`).Error; err != nil {
		t.Fatalf("seed string bool withdrawn status: %v", err)
	}
	_, emails, err = managedLifecycleSet(database.GetDB())
	if err != nil || !emails["alice"] {
		t.Fatalf("string 'true' falsely released managed email: emails=%v err=%v", emails, err)
	}
	if err := database.GetDB().Exec(`UPDATE replica_link SET status='{"email":"alice","credentialRemoved":true,"drainState":"complete"}' WHERE client_id='c7'`).Error; err != nil {
		t.Fatalf("seed boolean withdrawn status: %v", err)
	}
	_, emails, err = managedLifecycleSet(database.GetDB())
	if err != nil || emails["alice"] {
		t.Fatalf("boolean true failed to release managed email: emails=%v err=%v", emails, err)
	}

	if err := releaseDeletedInbounds(database.GetDB()); err != nil {
		t.Fatalf("releaseDeletedInbounds: %v", err)
	}
	if err := resetReplicaGrants(database.GetDB(), "M", "B"); err != nil {
		t.Fatalf("resetReplicaGrants: %v", err)
	}
}
