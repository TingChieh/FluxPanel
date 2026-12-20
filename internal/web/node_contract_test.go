package web

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/crypto"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/web/global"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/web/service"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// nodeUnderContract serves the production router as a node and records every
// request the node refused for auth or scope.
type nodeUnderContract struct {
	srv     *httptest.Server
	mu      sync.Mutex
	refused []string
}

func startContractNode(t *testing.T) *nodeUnderContract {
	t.Helper()
	dbDir := t.TempDir()
	t.Setenv("XUI_DB_FOLDER", dbDir)
	dbtest.InitDB(t, filepath.Join(dbDir, "x-ui.db"))
	prevMgr := runtime.GetManager()
	runtime.SetManager(runtime.NewManager(runtime.LocalDeps{APIPort: func() int { return 0 }, SetNeedRestart: func() {}}))
	t.Cleanup(func() { runtime.SetManager(prevMgr) })

	previous := global.GetWebServer()
	s := NewServer(nil)
	s.cron = cron.New(cron.WithLocation(time.Local), cron.WithSeconds())
	global.SetWebServer(s)
	t.Cleanup(func() {
		s.cancel()
		global.SetWebServer(previous)
	})
	engine, err := s.initRouter()
	if err != nil {
		t.Fatalf("initRouter: %v", err)
	}
	n := &nodeUnderContract{}
	n.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		engine.ServeHTTP(rec, r)
		if rec.status == http.StatusUnauthorized || rec.status == http.StatusForbidden {
			n.mu.Lock()
			n.refused = append(n.refused, r.Method+" "+r.URL.Path+" -> "+strconv.Itoa(rec.status))
			n.mu.Unlock()
		}
	}))
	t.Cleanup(n.srv.Close)
	return n
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (n *nodeUnderContract) takeRefused() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := n.refused
	n.refused = nil
	return out
}

func (n *nodeUnderContract) masterWithToken(t *testing.T, scope string) *runtime.Remote {
	t.Helper()
	token := "contract-" + scope
	if err := database.GetDB().Create(&model.ApiToken{
		Name: "master-" + scope, Token: crypto.HashTokenSHA256(token), Enabled: true, Scope: scope,
	}).Error; err != nil {
		t.Fatalf("seed %s token: %v", scope, err)
	}
	u, _ := url.Parse(n.srv.URL)
	port, _ := strconv.Atoi(u.Port())
	return runtime.NewRemote(&model.Node{
		Id: 1, Name: "contract-node", Scheme: "http", Address: u.Hostname(), Port: port,
		BasePath: "/", ApiToken: token, Enable: true, AllowPrivateAddress: true,
	}, nil)
}

func nodeRow(t *testing.T, tag string) (*model.Inbound, bool) {
	t.Helper()
	var ib model.Inbound
	err := database.GetDB().Where("tag = ?", tag).First(&ib).Error
	return &ib, err == nil
}

func nodeTraffic(t *testing.T, email string) int64 {
	t.Helper()
	var ct xray.ClientTraffic
	if err := database.GetDB().Where("email = ?", email).First(&ct).Error; err != nil {
		t.Fatalf("client_traffics %s: %v", email, err)
	}
	return ct.Up + ct.Down
}

func seedNodeTraffic(t *testing.T, emails ...string) {
	t.Helper()
	for _, e := range emails {
		if err := database.GetDB().Model(&xray.ClientTraffic{}).Where("email = ?", e).
			Updates(map[string]any{"up": 100, "down": 200}).Error; err != nil {
			t.Fatalf("seed traffic %s: %v", e, err)
		}
	}
	if err := database.GetDB().Model(&model.Inbound{}).Where("tag = ?", contractTag).
		Updates(map[string]any{"up": 100, "down": 200}).Error; err != nil {
		t.Fatalf("seed inbound traffic: %v", err)
	}
}

const contractTag = "in-51001-tcp"

func masterInbound(remark string, enable bool, clients ...string) *model.Inbound {
	entries := make([]string, 0, len(clients))
	for i, email := range clients {
		entries = append(entries, `{"email":"`+email+`","enable":true,"subId":"s-`+email+
			`","id":"0b6d5c2e-7c1a-4f4e-9d3b-00000000000`+strconv.Itoa(i)+`"}`)
	}
	return &model.Inbound{
		Tag: contractTag, Remark: remark, Enable: enable, Port: 51001, Protocol: model.VLESS,
		Settings:       `{"clients":[` + strings.Join(entries, ",") + `],"decryption":"none"}`,
		StreamSettings: `{"network":"tcp","security":"none","tcpSettings":{"header":{"type":"none"}}}`,
		Sniffing:       `{}`,
	}
}

func nodeEmails(t *testing.T) []string {
	t.Helper()
	ib, ok := nodeRow(t, contractTag)
	if !ok {
		t.Fatal("node has no contract inbound")
	}
	clients, err := (&service.InboundService{}).GetClients(ib)
	if err != nil {
		t.Fatalf("parse node clients: %v", err)
	}
	emails := make([]string, 0, len(clients))
	for _, c := range clients {
		emails = append(emails, c.Email)
	}
	return emails
}

// TestMasterNodeContract sends every node call the master makes through the production
// router, once per enrollment scope; UpdatePanel is excluded from node-sync on purpose.
func TestMasterNodeContract(t *testing.T) {
	lifecycleCells := map[string]bool{}
	for _, scope := range []string{model.ApiScopeNodeSync, model.ApiScopeNodeAdmin} {
		t.Run("lifecycle-"+scope, func(t *testing.T) { exerciseLifecycleContract(t, scope, lifecycleCells) })
	}
	for _, scope := range []string{model.ApiScopeAdmin, model.ApiScopeNodeSync} {
		t.Run(scope, func(t *testing.T) {
			node := startContractNode(t)
			master := node.masterWithToken(t, scope)
			ctx := context.Background()
			restarts := make(chan struct{}, 1)
			global.SetRestartHook(func() { restarts <- struct{}{} })
			t.Cleanup(func() { global.SetRestartHook(func() {}) })

			cells := []struct {
				name   string
				covers []string
				run    func() error
				check  func(t *testing.T)
			}{
				{"CheckPreserveClientTraffic reads the node's reset capability", []string{"CheckPreserveClientTraffic"}, func() error {
					return master.CheckPreserveClientTraffic(ctx)
				}, nil},
				{"AddInbound creates the inbound with its clients", []string{"AddInbound"}, func() error {
					return master.AddInbound(ctx, masterInbound("added", true, "c0", "c1"))
				}, func(t *testing.T) {
					if got := nodeEmails(t); strings.Join(got, ",") != "c0,c1" {
						t.Fatalf("node clients = %v, want c0,c1", got)
					}
				}},
				{"UpdateInbound applies remark, clients and enable", []string{"UpdateInbound", "AddUser", "RemoveUser", "ReconcileInbound"}, func() error {
					ib := masterInbound("updated", false, "c0", "c1", "c2")
					if err := master.AddUser(ctx, ib, nil); err != nil {
						return err
					}
					if err := master.RemoveUser(ctx, ib, ""); err != nil {
						return err
					}
					if _, err := master.ReconcileInbound(ctx, ib, true); err != nil {
						return err
					}
					return master.UpdateInbound(ctx, ib, ib)
				}, func(t *testing.T) {
					ib, _ := nodeRow(t, contractTag)
					if ib.Remark != "updated" || ib.Enable {
						t.Fatalf("node remark=%q enable=%v, want updated/false", ib.Remark, ib.Enable)
					}
					if got := nodeEmails(t); strings.Join(got, ",") != "c0,c1,c2" {
						t.Fatalf("node clients = %v, want c0,c1,c2", got)
					}
				}},
				{"SetInboundSubSortIndex reaches the node", []string{"SetInboundSubSortIndex"}, func() error {
					return master.SetInboundSubSortIndex(ctx, masterInbound("updated", false), 7)
				}, func(t *testing.T) {
					if ib, _ := nodeRow(t, contractTag); ib.SubSortIndex != 7 {
						t.Fatalf("node subSortIndex = %d, want 7", ib.SubSortIndex)
					}
				}},
				{"AddClient attaches one client", []string{"AddClient"}, func() error {
					return master.AddClient(ctx, masterInbound("updated", false), model.Client{
						Email: "c3", ID: "0b6d5c2e-7c1a-4f4e-9d3b-000000000003", SubID: "s-c3", Enable: true,
					})
				}, func(t *testing.T) {
					if got := nodeEmails(t); !strings.Contains(strings.Join(got, ","), "c3") {
						t.Fatalf("node clients = %v, want c3 among them", got)
					}
				}},
				{"UpdateUser changes the client's limits", []string{"UpdateUser"}, func() error {
					return master.UpdateUser(ctx, masterInbound("updated", false), "c3", model.Client{
						Email: "c3", ID: "0b6d5c2e-7c1a-4f4e-9d3b-000000000003", SubID: "s-c3", Enable: true, TotalGB: 5 << 30,
					})
				}, func(t *testing.T) {
					var ct xray.ClientTraffic
					database.GetDB().Where("email = ?", "c3").First(&ct)
					if ct.Total != 5<<30 {
						t.Fatalf("node c3 total = %d, want %d", ct.Total, int64(5<<30))
					}
				}},
				{"ResetClientTraffic zeroes one client", []string{"ResetClientTraffic"}, func() error {
					seedNodeTraffic(t, "c0")
					return master.ResetClientTraffic(ctx, nil, "c0")
				}, func(t *testing.T) {
					if u := nodeTraffic(t, "c0"); u != 0 {
						t.Fatalf("node c0 usage = %d, want 0", u)
					}
				}},
				{"ResetClientTraffics zeroes several clients", []string{"ResetClientTraffics"}, func() error {
					seedNodeTraffic(t, "c1", "c2")
					return master.ResetClientTraffics(ctx, []string{"c1", "c2"})
				}, func(t *testing.T) {
					if u := nodeTraffic(t, "c1") + nodeTraffic(t, "c2"); u != 0 {
						t.Fatalf("node c1+c2 usage = %d, want 0", u)
					}
				}},
				{"ResetInboundTraffic zeroes the inbound", []string{"ResetInboundTraffic"}, func() error {
					seedNodeTraffic(t)
					return master.ResetInboundTraffic(ctx, masterInbound("updated", false))
				}, func(t *testing.T) {
					if ib, _ := nodeRow(t, contractTag); ib.Up+ib.Down != 0 {
						t.Fatalf("node inbound usage = %d, want 0", ib.Up+ib.Down)
					}
				}},
				{"ResetAllTraffics zeroes every inbound's counters", []string{"ResetAllTraffics"}, func() error {
					seedNodeTraffic(t)
					return master.ResetAllTraffics(ctx)
				}, func(t *testing.T) {
					if ib, _ := nodeRow(t, contractTag); ib.Up+ib.Down != 0 {
						t.Fatalf("node inbound usage = %d, want 0", ib.Up+ib.Down)
					}
				}},
				{"FetchTrafficSnapshot reads every part of the snapshot", []string{"FetchTrafficSnapshot", "ListInbounds"}, func() error {
					_, err := master.FetchTrafficSnapshot(ctx)
					return err
				}, nil},
				{"PushGlobalClientTraffics is accepted", []string{"PushGlobalClientTraffics"}, func() error {
					return master.PushGlobalClientTraffics(ctx, "master-guid", []*xray.ClientTraffic{{Email: "c0", Up: 1, Down: 2}})
				}, nil},
				{"client IP sync is accepted both ways", []string{"FetchAllClientIps", "PushAllClientIps", "FetchClientIpsByGuid"}, func() error {
					ips, err := master.FetchAllClientIps(ctx)
					if err != nil {
						return err
					}
					if err := master.PushAllClientIps(ctx, ips); err != nil {
						return err
					}
					_, err = master.FetchClientIpsByGuid(ctx)
					return err
				}, nil},
				{"audit export is readable with the node's time zone", []string{"FetchAuditExport"}, func() error {
					exp, err := master.FetchAuditExport(ctx, "2026-11-18", "2026-11-19")
					if err != nil {
						return err
					}
					if exp.TimeLocation == "" || exp.From != "2026-11-18" || exp.To != "2026-11-19" {
						return fmt.Errorf("audit export header = %+v, want the node's zone and the requested window", exp)
					}
					return nil
				}, nil},
				{"landing export is readable through the node-sync scope", []string{"FetchLandingExport"}, func() error {
					since := time.Now().UTC().Truncate(time.Hour).Unix()
					exp, err := master.FetchLandingExport(ctx, since)
					if err != nil {
						return err
					}
					if exp.SinceHour != since || exp.Rows == nil {
						return fmt.Errorf("landing export = %+v, want the requested hour and a rows list", exp)
					}
					return nil
				}, nil},
				{"a digest relay reaches the node's Telegram sender", []string{"RelayAuditTelegram"}, func() error {
					// No bot here: only the node's own "not configured" refusal may come back.
					if err := master.RelayAuditTelegram(ctx, "digest"); err != nil && !strings.Contains(err.Error(), "telegram delivery is not configured") {
						return err
					}
					return nil
				}, nil},
				{"host groups, descendants and web cert files are readable", []string{"FetchHostGroups", "GetDescendants", "GetWebCertFiles", "ListInboundOptions", "ListRemoteTags"}, func() error {
					if _, err := master.FetchHostGroups(ctx); err != nil {
						return err
					}
					if _, err := master.GetDescendants(ctx); err != nil {
						return err
					}
					if _, err := master.GetWebCertFiles(ctx); err != nil {
						return err
					}
					if _, err := master.ListInboundOptions(ctx); err != nil {
						return err
					}
					_, err := master.ListRemoteTags(ctx)
					return err
				}, nil},
				{"RestartXray is accepted by the node", []string{"RestartXray"}, func() error {
					// No core binary here: only the node's own restart failure may come back.
					if err := master.RestartXray(ctx); err != nil && !strings.Contains(err.Error(), "rebooting the Xray") {
						return err
					}
					return nil
				}, nil},
				{"RestartPanel respects enrollment authority and schedules a restart", []string{"RestartPanel"}, func() error {
					err := master.RestartPanel(ctx)
					if scope == model.ApiScopeNodeSync {
						if err == nil {
							return fmt.Errorf("node-sync unexpectedly restarted the panel")
						}
						if !strings.Contains(err.Error(), "HTTP 403") {
							return fmt.Errorf("node-sync restart should return HTTP 403: %w", err)
						}
						refused := node.takeRefused()
						if len(refused) != 1 || refused[0] != "POST /panel/api/setting/restartPanel -> 403" {
							return fmt.Errorf("refused requests = %v", refused)
						}
						return nil
					}
					if err != nil {
						return err
					}
					select {
					case <-restarts:
						return fmt.Errorf("panel restarted before the response")
					default:
					}
					select {
					case <-restarts:
						return nil
					case <-time.After(6 * time.Second):
						return fmt.Errorf("panel restart was not scheduled")
					}
				}, nil},
				{"RetagInboundClient atomically retags one client on the node inbound", []string{"RetagInboundClient"}, func() error {
					(&service.XrayService{}).IsNeedRestartAndSetFalse()
					return master.RetagInboundClient(ctx, masterInbound("updated", false), "c3", "c3__exit-a", "to-exit-a")
				}, func(t *testing.T) {
					got := nodeEmails(t)
					joined := strings.Join(got, ",")
					if strings.Contains(joined, ",c3,") || strings.HasSuffix(joined, ",c3") || !strings.Contains(joined, "c3__exit-a") {
						t.Fatalf("node clients = %v, want c3 replaced by c3__exit-a", got)
					}
					if (&service.XrayService{}).IsNeedRestartAndSetFalse() {
						t.Fatal("RetagInboundClient must not mark node Xray for restart")
					}
				}},
				{"DeleteUser detaches the client from the inbound", []string{"DeleteUser"}, func() error {
					return master.DeleteUser(ctx, masterInbound("updated", false), "c3__exit-a")
				}, func(t *testing.T) {
					if got := nodeEmails(t); strings.Contains(strings.Join(got, ","), "c3__exit-a") {
						t.Fatalf("node clients = %v, want c3__exit-a gone", got)
					}
				}},
				{"DeleteClient removes the client everywhere", []string{"DeleteClient"}, func() error {
					return master.DeleteClient(ctx, "c2")
				}, func(t *testing.T) {
					if got := nodeEmails(t); strings.Contains(strings.Join(got, ","), "c2") {
						t.Fatalf("node clients = %v, want c2 gone", got)
					}
				}},
				{"DelInbound removes the inbound", []string{"DelInbound"}, func() error {
					return master.DelInbound(ctx, masterInbound("updated", false))
				}, func(t *testing.T) {
					if _, ok := nodeRow(t, contractTag); ok {
						t.Fatal("node still has the inbound")
					}
				}},
				{"DelInbound is idempotent after confirmed absence", []string{"DelInbound"}, func() error {
					return master.DelInbound(ctx, masterInbound("already missing", false))
				}, nil},
				{"UpdateInbound reseeds an inbound confirmed missing", []string{"UpdateInbound"}, func() error {
					inbound := masterInbound("reseeded", false)
					return master.UpdateInbound(ctx, inbound, inbound)
				}, func(t *testing.T) {
					inbound, ok := nodeRow(t, contractTag)
					if !ok || inbound.Remark != "reseeded" {
						t.Fatalf("reseeded inbound = %+v", inbound)
					}
				}},
			}
			covered := map[string]bool{}
			for method := range lifecycleCells {
				covered[method] = true
			}
			for _, c := range cells {
				for _, m := range c.covers {
					covered[m] = true
				}
			}
			assertEveryRemoteCallCovered(t, covered)
			for _, c := range cells {
				t.Run(c.name, func(t *testing.T) {
					node.takeRefused()
					if err := c.run(); err != nil {
						t.Fatalf("master call failed: %v", err)
					}
					if refused := node.takeRefused(); len(refused) != 0 {
						t.Fatalf("node refused master requests: %v", refused)
					}
					if c.check != nil {
						c.check(t)
					}
				})
			}
		})
	}
}

// Remote methods that never reach the node, or that this table must not run.
var remoteMethodsOutsideContract = map[string]string{
	"Name":                  "local label",
	"RecordAdoptedInbound":  "local fingerprint bookkeeping",
	"AdoptInboundAlias":     "local alias bookkeeping",
	"AdoptedInboundAliases": "local alias bookkeeping",
	"AdvancePushedInbound":  "local fingerprint bookkeeping",
	"ForgetPushedInbound":   "local fingerprint bookkeeping",
	"ForgetInbound":         "local bookkeeping for an inbound the node no longer has",
	"UpdatePanel":           "replaces the node binary; node-sync is denied it on purpose (#6201)",
}

// A Remote method with no cell is how activeInbounds and bulkResetTraffic
// drifted out of the node-sync allowlist unnoticed.
func assertEveryRemoteCallCovered(t *testing.T, covered map[string]bool) {
	t.Helper()
	rt := reflect.TypeOf(&runtime.Remote{})
	for i := 0; i < rt.NumMethod(); i++ {
		name := rt.Method(i).Name
		if _, skip := remoteMethodsOutsideContract[name]; skip {
			continue
		}
		if !covered[name] {
			t.Errorf("runtime.Remote.%s has no cell in TestMasterNodeContract", name)
		}
	}
}

func exerciseLifecycleContract(t *testing.T, scope string, covered map[string]bool) {
	t.Helper()
	server := httptest.NewTLSServer(newTestEngine(t))
	defer server.Close()
	u, _ := url.Parse(server.URL)
	port, _ := strconv.Atoi(u.Port())
	db := database.GetDB()
	token := model.ApiToken{Name: "paired", Token: crypto.HashTokenSHA256("paired"), Enabled: true, Scope: scope}
	if err := db.Create(&token).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',?,NULL,'prepaired',?,?,4,'legacy','client-lifecycle-v1','','{}',NULL)`, token.Id, wirecodec.Sha256Hex([]byte("nonce")), time.Now().Add(time.Minute).UnixMilli()).Error; err != nil {
		t.Fatal(err)
	}
	remote := runtime.NewRemote(&model.Node{Id: 9, Address: u.Hostname(), Port: port, Scheme: "https", TlsVerifyMode: "pin", PinnedCertSha256: wirecodec.Sha256Hex(server.Certificate().Raw), AllowPrivateAddress: true, ApiToken: "paired", Enable: true}, nil)
	ctx := context.Background()
	// A legacy-mode unit refuses every V1 method without consuming its nonce
	// or touching legacy inbound storage.
	check := func(method string, err error) {
		t.Helper()
		if !errors.Is(err, lifecycle.ErrRefused) {
			t.Fatalf("%s expected a refused V1 call, got %v", method, err)
		}
		covered[method] = true
	}
	_, err := remote.LifecycleEnroll(ctx, lifecycle.LifecycleEnroll{V: 1, AuthorityID: "M", TargetID: "B", Epoch: "4", Nonce: "nonce", RequestID: "r", Capability: lifecycle.Capability})
	check("LifecycleEnroll", err)
	// Simulate the paired state without allowing the endpoint to consume a nonce.
	tx := db.Exec("UPDATE replica_fence SET pairing_state='enrolled',boot_id='b' WHERE pairing_state='prepaired' AND nonce_hash=?", wirecodec.Sha256Hex([]byte("nonce")))
	if tx.Error != nil || tx.RowsAffected != 1 {
		t.Fatalf("passive reader consumed nonce: %v", tx.Error)
	}
	p := lifecycle.LifecyclePeer{V: 1, AuthorityID: "M", TargetID: "B", Epoch: "4", BootID: "b"}
	_, err = remote.LifecycleSnapshot(ctx, p, "")
	check("LifecycleSnapshot", err)
	b := masterInbound("passive", false)
	a := lifecycle.LifecycleApply{
		Inbound:   lifecycle.LifecycleInbound{Total: "0", ExpiryTime: "0", Port: b.Port, Protocol: string(b.Protocol), Tag: b.Tag, Settings: b.Settings, StreamSettings: b.StreamSettings, Sniffing: b.Sniffing, ShareAddrStrategy: "node", TrafficReset: "never"},
		Lifecycle: lifecycle.LifecycleConfig{LifecyclePeer: p, InboundID: "i", Generation: "1", Operation: "replace", EnableEpoch: "1", Members: []lifecycle.LifecycleMember{}, Removed: []lifecycle.LifecycleRemoval{}, InitialLeases: []lifecycle.LifecycleGrant{}},
	}
	a.Digest, err = a.ConfigDigest()
	if err != nil {
		t.Fatal(err)
	}
	_, err = remote.LifecycleApply(ctx, a)
	check("LifecycleApply", err)
	_, err = remote.LifecycleChunk(ctx, lifecycle.LifecycleChunk{LifecyclePeer: p, InboundID: "i", Generation: "1", Digest: a.Digest, TransferID: "x", TransferHash: wirecodec.Sha256Hex([]byte("abc")), Count: 1, TotalLength: 3, Data: "YWJj"})
	check("LifecycleChunk", err)
	_, err = remote.LifecycleLease(ctx, lifecycle.LifecycleLease{LifecyclePeer: p, InboundID: "i", Grants: []lifecycle.LifecycleGrant{{ClientID: "c", Membership: "1", MemberRevision: "1", EnableEpoch: "1", Window: "0", LeaseSeq: "1", MeasurementID: "m", OffsetMinMS: "-2", OffsetMaxMS: "2", IssuedMS: "1", UntilMS: "30001"}}})
	check("LifecycleLease", err)
	_, err = remote.LifecycleReceipts(ctx, lifecycle.LifecycleReceipts{LifecyclePeer: p, Receipts: []lifecycle.LifecycleReceipt{{ClientID: "c", SourceID: "B", StreamID: "s", Window: "0", Seq: "1"}}})
	check("LifecycleReceipts", err)
	if _, found := nodeRow(t, b.Tag); found {
		t.Fatal("passive apply entered legacy inbound storage")
	}
}
