package service

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// fakeCore records what enforcement asked the runtime to do and reports the
// credentials the running core actually holds.
type fakeCore struct {
	clients  map[string]bool
	added    []string
	removed  []string
	inbounds []string
	deleted  []string
	failAdd  bool
}

func newFakeCore() *fakeCore { return &fakeCore{clients: map[string]bool{}} }

func (f *fakeCore) AddInbound(_ context.Context, ib *model.Inbound) error {
	f.inbounds = append(f.inbounds, ib.Tag)
	return f.load(ib.Settings)
}

func (f *fakeCore) DelInbound(_ context.Context, ib *model.Inbound) error {
	f.deleted = append(f.deleted, ib.Tag)
	f.clients = map[string]bool{}
	return nil
}

func (f *fakeCore) AddUser(_ context.Context, _ *model.Inbound, user map[string]any) error {
	email, _ := user["email"].(string)
	if f.failAdd {
		return errors.New("core refused the credential")
	}
	f.clients[email] = true
	f.added = append(f.added, email)
	return nil
}

func (f *fakeCore) RemoveUser(_ context.Context, _ *model.Inbound, email string) error {
	delete(f.clients, email)
	f.removed = append(f.removed, email)
	return nil
}

func (f *fakeCore) RunningInbounds() []xray.InboundConfig {
	clients := []map[string]any{}
	for email := range f.clients {
		clients = append(clients, map[string]any{"email": email})
	}
	settings, _ := json.Marshal(map[string]any{"clients": clients})
	return []xray.InboundConfig{{Tag: "t", Settings: settings}}
}

func (f *fakeCore) load(settings string) error {
	var parsed struct {
		Clients []struct {
			Email string `json:"email"`
		} `json:"clients"`
	}
	if err := json.Unmarshal([]byte(settings), &parsed); err != nil {
		return err
	}
	f.clients = map[string]bool{}
	for _, c := range parsed.Clients {
		f.clients[c.Email] = true
	}
	return nil
}

type recordingCore struct{ stops, starts int }

func (r *recordingCore) StopCore(context.Context) error  { r.stops++; return nil }
func (r *recordingCore) StartCore(context.Context) error { r.starts++; return nil }

func enforceFixture(t *testing.T) (*replica.Store, *ReplicaEnforcer, *fakeCore, *recordingCore) {
	t.Helper()
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	db := database.GetDB()
	if err := db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',1,NULL,'prepaired',?,?,4,'active','client-lifecycle-v1','','{}',NULL)`,
		wirecodec.Sha256Hex([]byte("once")), 1_800_000_600_000).Error; err != nil {
		t.Fatal(err)
	}
	clock, err := replica.NewClock("b7")
	if err != nil {
		t.Fatal(err)
	}
	store, err := replica.New(db, clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r1", Nonce: "once", Capability: lc.Capability},
		1_800_000_000_000, 1_800_000_000_005); err != nil {
		t.Fatal(err)
	}
	core := newFakeCore()
	restart := &recordingCore{}
	enforcer, err := NewReplicaEnforcer(store, core, restart, true)
	if err != nil {
		t.Fatal(err)
	}
	return store, enforcer, core, restart
}

func enforceApply(t *testing.T, generation, revision string, allow bool, grants []lc.LifecycleGrant, measurement string) lc.LifecycleApply {
	t.Helper()
	m := lc.LifecycleMember{
		ClientID: "c7", Email: "cycle", Membership: "1", ContractID: "p1", Kind: "standalone", Owner: "master",
		Revision: "1", MemberRevision: revision, Period: "1", Window: "0", EndMS: "0", DelayedMS: "0", ActivationVersion: "0",
		Policy: lc.LifecyclePolicy{Mode: "none", Value: 0, Zone: "UTC", Cap: "0", Spent: "0", QuotaBytes: "1000"},
		Allow:  allow, Stops: []lc.LifecycleStop{},
	}
	if !allow {
		m.Stops = append(m.Stops, lc.LifecycleStop{Reason: lc.Manual, Scope: "member", Since: revision})
	}
	settings, err := json.Marshal(map[string]any{"clients": []map[string]any{
		{"email": "cycle", "enable": allow, "id": "0b6d5c2e-7c1a-4f4e-9d3b-000000000000", "totalGB": 1000},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if grants == nil {
		grants = []lc.LifecycleGrant{}
	}
	a := lc.LifecycleApply{
		Inbound: lc.LifecycleInbound{
			Total: "0", ExpiryTime: "0", Port: 443, Protocol: "vless", Enable: true, Tag: "t",
			ShareAddrStrategy: "node", Settings: string(settings), StreamSettings: "{}", Sniffing: "{}", TrafficReset: "never",
		},
		Lifecycle: lc.LifecycleConfig{
			LifecyclePeer: lc.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", BootID: "b7"},
			InboundID:     "i9", Generation: generation, Operation: "replace", Enabled: true, EnableEpoch: "1",
			Members: []lc.LifecycleMember{m}, Removed: []lc.LifecycleRemoval{}, InitialLeases: grants,
		},
	}
	if a.Digest, err = a.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	if err = lc.Decode(raw, &a); err != nil {
		t.Fatalf("fixture rejected by the wire contract: %v", err)
	}
	return a
}

func enforceGrant(measurement, revision, seq string, issued, until int64) lc.LifecycleGrant {
	return lc.LifecycleGrant{
		ClientID: "c7", Membership: "1", MemberRevision: revision, EnableEpoch: "1", Window: "0",
		LeaseSeq: seq, MeasurementID: measurement, OffsetMinMS: "-20", OffsetMaxMS: "20",
		IssuedMS: itoa(issued), UntilMS: itoa(until),
	}
}

func itoa(n int64) string { return decimalInt(n) }

func TestEnforcementKeepsGrantedCredentialAndRemovesRevokedOne(t *testing.T) {
	store, enforcer, core, restart := enforceFixture(t)
	const now = int64(1_800_000_001_000)
	measurement := currentMeasurement(t, store)
	granted := enforceApply(t, "1", "1", true, []lc.LifecycleGrant{enforceGrant(measurement, "1", "1", now, now+30000)}, measurement)
	if _, err := store.Apply(granted, now); err != nil {
		t.Fatal(err)
	}
	if err := enforcer.Enforce(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	if !core.clients["cycle"] {
		t.Fatalf("granted credential missing from the core: %+v", core.clients)
	}
	if len(core.removed) != 0 {
		t.Fatalf("a valid active grant removed a credential: %v", core.removed)
	}
	applied, err := store.Applied("M", "B", "i9")
	if err != nil || applied.Runtime != "serving" {
		t.Fatalf("granted link not reported serving: %+v %v", applied, err)
	}
	// A sibling-only generation change must not touch the live credential.
	sibling := enforceApply(t, "2", "1", true, nil, measurement)
	sibling.Inbound.Remark = "sibling edit"
	sibling.Digest, _ = sibling.ConfigDigest()
	raw, _ := json.Marshal(sibling)
	if err := lc.Decode(raw, &sibling); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Apply(sibling, now+1000); err != nil {
		t.Fatal(err)
	}
	if err = enforcer.Enforce(context.Background(), now+1000); err != nil {
		t.Fatal(err)
	}
	if len(core.removed) != 0 || len(core.added) != 1 {
		t.Fatalf("sibling edit disturbed the credential: added=%v removed=%v", core.added, core.removed)
	}
	// A manual stop must leave no usable credential and must restart the core.
	stopped := enforceApply(t, "3", "2", false, nil, measurement)
	if _, err = store.Apply(stopped, now+2000); err != nil {
		t.Fatal(err)
	}
	if err = enforcer.Enforce(context.Background(), now+2000); err != nil {
		t.Fatal(err)
	}
	if core.clients["cycle"] {
		t.Fatalf("revoked credential is still usable: %+v", core.clients)
	}
	if restart.stops != 1 || restart.starts != 1 {
		t.Fatalf("withdrawal from serving did not restart the shared core: %+v", restart)
	}
	applied, err = store.Applied("M", "B", "i9")
	if err != nil || applied.Runtime != "denied" {
		t.Fatalf("revoked link not reported denied: %+v %v", applied, err)
	}
	var stored string
	if err = database.GetDB().Raw("SELECT settings FROM inbounds WHERE tag='t'").Scan(&stored).Error; err != nil {
		t.Fatal(err)
	}
	if containsEmail(stored, "cycle") {
		t.Fatalf("persisted inbound would re-grant a revoked credential on restart: %s", stored)
	}
}

func TestEnforcementReportsUnconfirmedRemoval(t *testing.T) {
	store, enforcer, core, restart := enforceFixture(t)
	const now = int64(1_800_000_001_000)
	measurement := currentMeasurement(t, store)
	if _, err := store.Apply(enforceApply(t, "1", "1", true, []lc.LifecycleGrant{enforceGrant(measurement, "1", "1", now, now+30000)}, measurement), now); err != nil {
		t.Fatal(err)
	}
	if err := enforcer.Enforce(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	// The core silently keeps the credential: enforcement must not claim a
	// confirmed denial.
	core.removed = nil
	stubborn := &stubbornCore{fake: core}
	enforcer.rt = stubborn
	if _, err := store.Apply(enforceApply(t, "2", "2", false, nil, measurement), now+1000); err != nil {
		t.Fatal(err)
	}
	if err := enforcer.Enforce(context.Background(), now+1000); err != nil {
		t.Fatal(err)
	}
	applied, err := store.Applied("M", "B", "i9")
	if err != nil || applied.Runtime != "pending" {
		t.Fatalf("unconfirmed denial reported %+v %v", applied, err)
	}
	var previous int64
	if err := database.GetDB().Raw("SELECT applied_generation FROM replica_inbound").Scan(&previous).Error; err != nil || previous != 1 || restart.starts != 1 || restart.stops != 1 {
		t.Fatalf("unconfirmed removal advanced to %d or skipped recovery %+v %v", previous, restart, err)
	}
	statuses, err := store.Statuses("M", "B", "i9")
	if err != nil || len(statuses) != 1 || statuses[0].CredentialRemoved || statuses[0].DrainState != "unknown" {
		t.Fatalf("unconfirmed denial status %+v %v", statuses, err)
	}
}

type stubbornCore struct{ fake *fakeCore }

func (s *stubbornCore) AddInbound(ctx context.Context, ib *model.Inbound) error {
	return s.fake.AddInbound(ctx, ib)
}

func (s *stubbornCore) DelInbound(ctx context.Context, ib *model.Inbound) error {
	return s.fake.DelInbound(ctx, ib)
}

func (s *stubbornCore) AddUser(ctx context.Context, ib *model.Inbound, u map[string]any) error {
	return s.fake.AddUser(ctx, ib, u)
}
func (s *stubbornCore) RemoveUser(context.Context, *model.Inbound, string) error { return nil }
func (s *stubbornCore) RunningInbounds() []xray.InboundConfig                    { return s.fake.RunningInbounds() }

func TestEnforcementNeverHijacksAnUnrelatedInbound(t *testing.T) {
	store, enforcer, _, _ := enforceFixture(t)
	db := database.GetDB()
	if err := db.Create(&model.Inbound{Remark: "legacy", Tag: "t", Protocol: model.VLESS, Port: 8443, Settings: `{"clients":[]}`}).Error; err != nil {
		t.Fatal(err)
	}
	const now = int64(1_800_000_001_000)
	measurement := currentMeasurement(t, store)
	if _, err := store.Apply(enforceApply(t, "1", "1", true, nil, measurement), now); err != nil {
		t.Fatal(err)
	}
	if err := enforcer.Enforce(context.Background(), now); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("adoption hijacked an unrelated inbound: %v", err)
	}
	var remark string
	if err := db.Raw("SELECT remark FROM inbounds WHERE tag='t'").Scan(&remark).Error; err != nil {
		t.Fatal(err)
	}
	if remark != "legacy" {
		t.Fatalf("unrelated inbound was rewritten: %s", remark)
	}
	if work, err := store.Pending(); err != nil || len(work) != 1 {
		t.Fatalf("refused adoption lost its durable work: %+v %v", work, err)
	}
}

func currentMeasurement(t *testing.T, store *replica.Store) string {
	t.Helper()
	snapshot, err := store.Snapshot(lc.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", BootID: "b7"}, 1_800_000_000_100, 1_800_000_000_105, "")
	if err != nil {
		t.Fatal(err)
	}
	return snapshot.MeasurementID
}

func containsEmail(settings, email string) bool {
	var parsed struct {
		Clients []struct {
			Email string `json:"email"`
		} `json:"clients"`
	}
	if json.Unmarshal([]byte(settings), &parsed) != nil {
		return false
	}
	for _, c := range parsed.Clients {
		if c.Email == email {
			return true
		}
	}
	return false
}

func TestEnforcementSameGenerationTransitions(t *testing.T) {
	for _, mode := range []string{"late", "expiry", "stop", "rotate", "port"} {
		t.Run(mode, func(t *testing.T) {
			s, e, core, restart := enforceFixture(t)
			const now = int64(1800000001000)
			id := currentMeasurement(t, s)
			grants := []lc.LifecycleGrant{enforceGrant(id, "1", "1", now, now+30000)}
			a := enforceApply(t, "1", "1", true, grants, id)
			if mode == "late" {
				a.Lifecycle.InitialLeases = []lc.LifecycleGrant{}
			}
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			_, err := s.Apply(a, now)
			check(err)
			check(e.Enforce(t.Context(), now))
			at := now + 1000
			switch mode {
			case "late":
				if core.clients["cycle"] {
					t.Fatal("served before lease")
				}
				_, err = s.Lease(lc.LifecycleLease{LifecyclePeer: a.Lifecycle.LifecyclePeer, InboundID: "i9", Grants: grants}, at)
			case "expiry":
				at = now + 30000
				_, err = s.Expire(at)
			case "stop":
				err = s.SetLocalDeny("M", "B", "c7", true, "manual")
			default:
				a.Lifecycle.Generation = "2"
				if mode == "rotate" {
					a.Inbound.Settings = strings.Replace(a.Inbound.Settings, "000000000000", "000000000001", 1)
				} else {
					a.Inbound.Port++
				}
				a.Digest, err = a.ConfigDigest()
				check(err)
				_, err = s.Apply(a, at)
			}
			check(err)
			check(e.Enforce(t.Context(), at))
			got, err := s.Applied("M", "B", "i9")
			check(err)
			switch mode {
			case "late":
				if got.Runtime != "serving" || len(core.added) != 1 {
					t.Fatalf("late lease %+v %v", got, core.added)
				}
			case "rotate":
				if len(core.added) != 2 || len(core.removed) != 1 {
					t.Fatalf("rotation %+v", core)
				}
			case "port":
				if len(core.deleted) != 1 || len(core.inbounds) != 1 {
					t.Fatalf("port change %+v", core)
				}
			default:
				var settings string
				check(database.GetDB().Raw("SELECT settings FROM inbounds WHERE tag='t'").Scan(&settings).Error)
				st, err := s.Statuses("M", "B", "i9")
				check(err)
				if got.Runtime != "denied" || len(core.removed) != 1 || containsEmail(settings, "cycle") || restart.starts != 1 || restart.stops != 1 || st[0].DrainState != "complete" {
					t.Fatalf("withdrawal %+v %+v %+v %+v", got, core, restart, st)
				}
			}
		})
	}
}

func TestEnforcementBootResetFiltersBeforeEnrollment(t *testing.T) {
	s, e, _, _ := enforceFixture(t)
	const now = int64(1800000001000)
	id := currentMeasurement(t, s)
	a := enforceApply(t, "1", "1", true, []lc.LifecycleGrant{enforceGrant(id, "1", "1", now, now+30000)}, id)
	if _, err := s.Apply(a, now); err != nil {
		t.Fatal(err)
	}
	if err := e.Enforce(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	clock, err := replica.NewClock("new-boot")
	if err != nil {
		t.Fatal(err)
	}
	db := database.GetDB()
	restarted, err := replica.New(db, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err = restarted.BootReset(); err != nil {
		t.Fatal(err)
	}
	var settings string
	if err = db.Raw("SELECT settings FROM inbounds WHERE tag='t'").Scan(&settings).Error; err != nil || containsEmail(settings, "cycle") || settings == "" {
		t.Fatalf("stale startup image %s %v", settings, err)
	}
	pending, err := restarted.Pending()
	if err != nil || len(pending) != 1 {
		t.Fatalf("boot work %+v %v", pending, err)
	}
}

func TestEnforcementCoalescedDrainPersistsCompletion(t *testing.T) {
	s, e, _, core := enforceFixture(t)
	e.teardown.SetImmediate(false)
	const now = int64(1800000001000)
	id := currentMeasurement(t, s)
	a := enforceApply(t, "1", "1", true, []lc.LifecycleGrant{enforceGrant(id, "1", "1", now, now+30000)}, id)
	if _, err := s.Apply(a, now); err != nil {
		t.Fatal(err)
	}
	if err := e.Enforce(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	if err := s.SetLocalDeny("M", "B", "c7", true, "manual"); err != nil {
		t.Fatal(err)
	}
	if err := e.Enforce(t.Context(), now+1000); err != nil {
		t.Fatal(err)
	}
	due, err := s.EarliestDrain()
	if err != nil || due != now+31000 || core.stops != 0 {
		t.Fatalf("deadline %d %+v %v", due, core, err)
	}
	if err = e.runTeardown(t.Context(), due); err != nil {
		t.Fatal(err)
	}
	st, err := s.Statuses("M", "B", "i9")
	if err != nil || len(st) != 1 || st[0].DrainState != "complete" || core.starts != 1 {
		t.Fatalf("completion %+v %+v %v", st, core, err)
	}
}

func TestEnforcementRemovesPreviousEmailOnRename(t *testing.T) {
	s, e, core, _ := enforceFixture(t)
	const now = int64(1800000001000)
	id := currentMeasurement(t, s)
	a := enforceApply(t, "1", "1", true, []lc.LifecycleGrant{enforceGrant(id, "1", "1", now, now+30000)}, id)
	if _, err := s.Apply(a, now); err != nil {
		t.Fatal(err)
	}
	if err := e.Enforce(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	a = enforceApply(t, "2", "2", true, []lc.LifecycleGrant{enforceGrant(id, "2", "2", now+100, now+30100)}, id)
	a.Lifecycle.Members[0].Email = "next"
	a.Inbound.Settings = strings.Replace(a.Inbound.Settings, "cycle", "next", 1)
	a.Digest, _ = a.ConfigDigest()
	if _, err := s.Apply(a, now+100); err != nil {
		t.Fatal(err)
	}
	if err := e.Enforce(t.Context(), now+100); err != nil {
		t.Fatal(err)
	}
	if core.clients["cycle"] || !core.clients["next"] {
		t.Fatalf("rename retained previous credential: %v", core.clients)
	}
}
