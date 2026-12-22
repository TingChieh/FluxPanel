package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"testing"

	"github.com/xtls/xray-core/app/proxyman/command"
	"google.golang.org/grpc"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
	"github.com/TingChieh/FluxPanel/internal/util/json_util"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

const coreNow = int64(1_800_000_001_000)

// accountCore holds credentials per inbound, refuses duplicate and missing users like
// the core does, and passes every added user through the panel's real account builder.
type accountCore struct {
	inbounds map[string]xray.InboundConfig
	users    map[string]map[string]map[string]any
	accounts []string
	removed  []string
	restarts int
}

type accountRecorder struct {
	command.HandlerServiceClient
	core *accountCore
}

func (r accountRecorder) AlterInbound(_ context.Context, in *command.AlterInboundRequest, _ ...grpc.CallOption) (*command.AlterInboundResponse, error) {
	op, err := in.Operation.GetInstance()
	if err != nil {
		return nil, err
	}
	add, ok := op.(*command.AddUserOperation)
	if !ok {
		return &command.AlterInboundResponse{}, nil
	}
	account, err := add.User.Account.GetInstance()
	if err != nil {
		return nil, err
	}
	r.core.accounts = append(r.core.accounts, fmt.Sprintf("%T %v", account, account))
	return &command.AlterInboundResponse{}, nil
}

func (c *accountCore) load(cfg xray.InboundConfig) error {
	var settings struct {
		Clients []map[string]any `json:"clients"`
		Peers   []map[string]any `json:"peers"`
	}
	if err := json.Unmarshal(cfg.Settings, &settings); err != nil {
		return err
	}
	users := map[string]map[string]any{}
	for _, u := range append(settings.Clients, settings.Peers...) {
		email, _ := xray.SplitInboundIdentity(u["email"].(string))
		users[email] = u
	}
	c.inbounds[cfg.Tag], c.users[cfg.Tag] = cfg, users
	return nil
}

func (c *accountCore) AddInbound(_ context.Context, ib *model.Inbound) error {
	if _, exists := c.inbounds[ib.Tag]; exists {
		return errors.New("existing tag found: " + ib.Tag)
	}
	return c.load(*ib.GenXrayInboundConfig())
}

func (c *accountCore) DelInbound(_ context.Context, ib *model.Inbound) error {
	delete(c.inbounds, ib.Tag)
	delete(c.users, ib.Tag)
	return nil
}

func (c *accountCore) AddUser(_ context.Context, ib *model.Inbound, user map[string]any) error {
	email, _ := user["email"].(string)
	if _, exists := c.users[ib.Tag][email]; exists {
		return errors.New("user already exists: " + email)
	}
	var client command.HandlerServiceClient = accountRecorder{core: c}
	if err := (&xray.XrayAPI{HandlerServiceClient: &client}).AddUser(string(ib.Protocol), ib.Tag, user); err != nil {
		return err
	}
	c.users[ib.Tag][email] = maps.Clone(user)
	return nil
}

func (c *accountCore) RemoveUser(_ context.Context, ib *model.Inbound, email string) error {
	if _, exists := c.users[ib.Tag][email]; !exists {
		return errors.New("user not found: " + email)
	}
	delete(c.users[ib.Tag], email)
	c.removed = append(c.removed, email)
	return nil
}

func (c *accountCore) RunningInbounds() []xray.InboundConfig {
	var out []xray.InboundConfig
	for tag, cfg := range c.inbounds {
		clients := []map[string]any{}
		for email := range c.users[tag] {
			clients = append(clients, map[string]any{"email": email})
		}
		raw, _ := json.Marshal(map[string]any{"clients": clients})
		cfg.Settings = raw
		out = append(out, cfg)
	}
	return out
}

func (c *accountCore) StopCore(context.Context) error {
	c.inbounds, c.users = map[string]xray.InboundConfig{}, map[string]map[string]map[string]any{}
	return nil
}

// StartCore boots from the config a real restart would generate.
func (c *accountCore) StartCore(context.Context) error {
	c.restarts++
	cfg, err := (&XrayService{}).GetXrayConfig()
	if err != nil {
		return err
	}
	for _, in := range cfg.InboundConfigs {
		if in.Protocol == "tunnel" || in.Protocol == "dokodemo-door" {
			continue
		}
		if err := c.load(in); err != nil {
			return err
		}
	}
	return nil
}

type adoptedMember struct {
	id, email, revision string
	client              map[string]any
	seq                 string
	denied              bool
}

type adoptedPayload struct {
	inbound, tag, generation, protocol, settings string
	members                                      []adoptedMember
	deleted                                      bool
}

type adoptedPanel struct {
	t           *testing.T
	store       *replica.Store
	enforcer    *ReplicaEnforcer
	core        *accountCore
	measurement string
	epoch, boot string
}

func newAdoptedPanel(t *testing.T, immediate bool) *adoptedPanel {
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
	core := &accountCore{inbounds: map[string]xray.InboundConfig{}, users: map[string]map[string]map[string]any{}}
	enforcer, err := NewReplicaEnforcer(store, core, core, immediate)
	if err != nil {
		t.Fatal(err)
	}
	return &adoptedPanel{t: t, store: store, enforcer: enforcer, core: core, measurement: currentMeasurement(t, store), epoch: "4", boot: "b7"}
}

func (p *adoptedPanel) fence() {
	p.t.Helper()
	p.exec("UPDATE replica_fence SET pairing_state='fenced'")
}

// pair opens the next epoch on a fenced peer; enroll then answers its nonce.
func (p *adoptedPanel) pair() {
	p.t.Helper()
	token := int64(1)
	p.epoch = itoa(parseInt(p.epoch) + 1)
	if err := PairAuthority("M", "B", parseInt(p.epoch), "bearer", &token, nil, "next", coreNow-600); err != nil {
		p.t.Fatal(err)
	}
}

func (p *adoptedPanel) enroll() {
	p.t.Helper()
	reply, err := p.store.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: p.epoch, TargetID: "B", RequestID: "r" + p.epoch, Nonce: "next", Capability: lc.Capability}, coreNow-500, coreNow-495)
	if err != nil {
		p.t.Fatal(err)
	}
	p.measurement = reply.MeasurementID
	p.exec("UPDATE replica_fence SET mode='active'")
}

func (p *adoptedPanel) repair() {
	p.t.Helper()
	p.pair()
	p.enroll()
}

// reboot starts a new process boot on the same database and core.
func (p *adoptedPanel) reboot(boot string) {
	p.t.Helper()
	clock, err := replica.NewClock(boot)
	if err != nil {
		p.t.Fatal(err)
	}
	if p.store, err = replica.New(database.GetDB(), clock); err != nil {
		p.t.Fatal(err)
	}
	if err = p.store.BootReset(); err != nil {
		p.t.Fatal(err)
	}
	if p.enforcer, err = NewReplicaEnforcer(p.store, p.core, p.core, true); err != nil {
		p.t.Fatal(err)
	}
	p.boot = boot
	p.restartCore()
}

func (p *adoptedPanel) restartCore() {
	p.t.Helper()
	if err := p.core.StopCore(p.t.Context()); err != nil {
		p.t.Fatal(err)
	}
	if err := p.core.StartCore(p.t.Context()); err != nil {
		p.t.Fatal(err)
	}
}

func (p *adoptedPanel) apply(in adoptedPayload) {
	p.t.Helper()
	settings := map[string]any{}
	if in.settings != "" {
		if err := json.Unmarshal([]byte(in.settings), &settings); err != nil {
			p.t.Fatal(err)
		}
	}
	if in.protocol == "" {
		in.protocol = "vless"
	}
	clients, members, grants := []map[string]any{}, []lc.LifecycleMember{}, []lc.LifecycleGrant{}
	for _, m := range in.members {
		client := maps.Clone(m.client)
		if client == nil {
			client = map[string]any{"id": "0b6d5c2e-7c1a-4f4e-9d3b-000000000000"}
		}
		client["email"], client["enable"], client["totalGB"] = m.email, !m.denied, 1000
		clients = append(clients, client)
		member := lc.LifecycleMember{
			ClientID: m.id, Email: m.email, Membership: "1", ContractID: "p-" + m.id, Kind: "standalone", Owner: "master",
			Revision: "1", MemberRevision: m.revision, Period: "1", Window: "0", EndMS: "0", DelayedMS: "0", ActivationVersion: "0",
			Policy: lc.LifecyclePolicy{Mode: "none", Zone: "UTC", Cap: "0", Spent: "0", QuotaBytes: "1000"},
			Allow:  !m.denied, Stops: []lc.LifecycleStop{},
		}
		if m.denied {
			member.Stops = append(member.Stops, lc.LifecycleStop{Reason: lc.Manual, Scope: "member", Since: m.revision})
		}
		members = append(members, member)
		if m.seq != "" {
			g := enforceGrant(p.measurement, m.revision, m.seq, coreNow, coreNow+30000)
			g.ClientID = m.id
			grants = append(grants, g)
		}
	}
	settings["clients"] = clients
	raw, err := json.Marshal(settings)
	if err != nil {
		p.t.Fatal(err)
	}
	operation := "replace"
	if in.deleted {
		operation = "delete"
	}
	a := lc.LifecycleApply{
		Inbound: lc.LifecycleInbound{
			Total: "0", ExpiryTime: "0", Port: 443, Protocol: in.protocol, Enable: !in.deleted, Tag: in.tag,
			ShareAddrStrategy: "node", Settings: string(raw), StreamSettings: "{}", Sniffing: "{}", TrafficReset: "never",
		},
		Lifecycle: lc.LifecycleConfig{
			LifecyclePeer: lc.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: p.epoch, TargetID: "B", BootID: p.boot},
			InboundID:     in.inbound, Generation: in.generation, Operation: operation, Enabled: !in.deleted, EnableEpoch: "1",
			Members: members, Removed: []lc.LifecycleRemoval{}, InitialLeases: grants,
		},
	}
	if in.deleted {
		a.Lifecycle.EnableEpoch = "2"
	}
	if a.Digest, err = a.ConfigDigest(); err != nil {
		p.t.Fatal(err)
	}
	wire, err := json.Marshal(a)
	if err != nil {
		p.t.Fatal(err)
	}
	if err = lc.Decode(wire, &a); err != nil {
		p.t.Fatalf("payload rejected by the wire contract: %v", err)
	}
	if _, err = p.store.Apply(a, coreNow); err != nil {
		p.t.Fatal(err)
	}
}

func (p *adoptedPanel) enforce(at int64) {
	p.t.Helper()
	if err := p.enforcer.Enforce(p.t.Context(), at); err != nil {
		p.t.Fatal(err)
	}
}

func (p *adoptedPanel) runtime(inbound string) string {
	p.t.Helper()
	applied, err := p.store.Applied("M", "B", inbound)
	if err != nil {
		p.t.Fatal(err)
	}
	return applied.Runtime
}

func (p *adoptedPanel) link(inbound, client string) lc.LifecycleStatus {
	p.t.Helper()
	statuses, err := p.store.Statuses("M", "B", inbound)
	if err != nil {
		p.t.Fatal(err)
	}
	for _, st := range statuses {
		if st.ClientID == client {
			return st
		}
	}
	p.t.Fatalf("no link %s/%s", inbound, client)
	return lc.LifecycleStatus{}
}

func (p *adoptedPanel) exec(sql string, args ...any) {
	p.t.Helper()
	if err := database.GetDB().Exec(sql, args...).Error; err != nil {
		p.t.Fatal(err)
	}
}

func (p *adoptedPanel) row(tag string) model.Inbound {
	p.t.Helper()
	var ib model.Inbound
	if err := database.GetDB().Where("tag = ?", tag).First(&ib).Error; err != nil {
		p.t.Fatal(err)
	}
	return ib
}

// migratedRows writes what an earlier release's migrate derived from adopted settings.
func (p *adoptedPanel) migratedRows(tag string) {
	p.t.Helper()
	ib := p.row(tag)
	clients, err := (&InboundService{}).GetClients(&ib)
	if err != nil || len(clients) == 0 {
		p.t.Fatalf("no clients to migrate: %v", err)
	}
	for i := range clients {
		if err = (&InboundService{}).AddClientStat(database.GetDB(), ib.Id, &clients[i]); err != nil {
			p.t.Fatal(err)
		}
	}
	if err = (&ClientService{}).SyncInbound(nil, ib.Id, clients); err != nil {
		p.t.Fatal(err)
	}
}

func restartImage(t *testing.T, tag string) (json_util.RawMessage, bool) {
	t.Helper()
	cfg, err := (&XrayService{}).GetXrayConfig()
	if err != nil {
		t.Fatal(err)
	}
	for _, in := range cfg.InboundConfigs {
		if in.Tag == tag {
			return in.Settings, true
		}
	}
	return nil, false
}
