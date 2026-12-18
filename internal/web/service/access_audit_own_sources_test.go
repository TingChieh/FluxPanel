package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
)

type fakeAuditHostResolver map[string][]string

func (f fakeAuditHostResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	ips, ok := f[host]
	if !ok {
		return nil, errors.New("no such host")
	}
	out := make([]net.IPAddr, 0, len(ips))
	for _, ip := range ips {
		out = append(out, net.IPAddr{IP: net.ParseIP(ip)})
	}
	return out, nil
}

func useAuditHostResolver(t *testing.T, r auditHostLookup) {
	t.Helper()
	prevResolver, prevCache := auditHostResolver, auditHostCache
	auditHostResolver, auditHostCache = r, newAuditHostCache()
	t.Cleanup(func() { auditHostResolver, auditHostCache = prevResolver, prevCache })
}

func saveAuditConfig(t *testing.T, svc *AccessAuditService, edit func(*AuditConfig)) {
	t.Helper()
	cfg := svc.GetConfig()
	edit(&cfg)
	if err := svc.SaveConfig(cfg, true); err != nil {
		t.Fatalf("SaveConfig: %v", err)
	}
}

func auditSummaryFor(t *testing.T, svc *AccessAuditService, date, email string) AuditClientSummary {
	t.Helper()
	summary, err := svc.GetSummary(date, 1, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range summary.Clients {
		if c.Email == email {
			return c
		}
	}
	t.Fatalf("summary for %s has no client %q: %+v", date, email, summary.Clients)
	return AuditClientSummary{}
}

func burstsOn(date string, email string, ips ...string) string {
	var b strings.Builder
	for _, minute := range []int{1, 11} {
		for _, ip := range ips {
			writeBurst(&b, date, 15, minute, 3, ip, email)
		}
	}
	return b.String()
}

// Traffic from this panel's or a node's own address is a relay or an admin
// test, never a place the client uses: it must not make a sharing case.
func TestAccessAuditSharingIgnoresOwnServerSources(t *testing.T) {
	cases := []struct {
		name    string
		fleetIP string
		setup   func(t *testing.T)
	}{
		{
			name:    "node address",
			fleetIP: "203.0.113.50",
			setup: func(t *testing.T) {
				addAuditTestNode(t, "hk", "203.0.113.50")
			},
		},
		{
			name:    "node host name",
			fleetIP: "203.0.113.60",
			setup: func(t *testing.T) {
				useAuditHostResolver(t, fakeAuditHostResolver{"node.example.test": {"203.0.113.60"}})
				addAuditTestNode(t, "jp", "node.example.test")
			},
		},
		{
			name:    "panel public address",
			fleetIP: "192.0.2.200",
			setup: func(t *testing.T) {
				t.Cleanup(func() { panelPublicIPs.Store(nil) })
				stubPublicIPServices(t, func(r *http.Request) (*http.Response, error) {
					if strings.HasPrefix(r.URL.Host, "ipv4.") {
						return publicIPResponse(http.StatusOK, "192.0.2.200")
					}
					return publicIPResponse(http.StatusServiceUnavailable, "")
				})
				if done := (&ServerService{}).resolvePublicIPsInBackground(); done != nil {
					<-done
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			initAuditTestDB(t)
			svc := &AccessAuditService{}
			saveAuditConfig(t, svc, func(c *AuditConfig) { c.MaxConcurrentSubnets = 2 })
			tc.setup(t)

			ingestAuditLines(t, svc, burstsOn("2026/11/19", "alice", "198.51.100.1", tc.fleetIP))

			if got := sharingAlertsFor(t, svc, "2026-11-19", "alice"); len(got) != 0 {
				t.Fatalf("sharing alerts = %v, want none: %s is our own server", got, tc.fleetIP)
			}
			sum := auditSummaryFor(t, svc, "2026-11-19", "alice")
			if sum.UniqueIPs != 1 || sum.UniqueSubnets != 1 || sum.MaxConcurrentSubnets != 1 {
				t.Fatalf("summary IPs/networks/peak = %d/%d/%d, want 1/1/1", sum.UniqueIPs, sum.UniqueSubnets, sum.MaxConcurrentSubnets)
			}
			detail, err := svc.GetClientDetail("alice", "2026-11-19", 1, false, AuditAllSources)
			if err != nil {
				t.Fatal(err)
			}
			if detail.UniqueSubnets != 1 || detail.MaxConcurrentSubnets != 1 {
				t.Fatalf("detail networks/peak = %d/%d, want 1/1", detail.UniqueSubnets, detail.MaxConcurrentSubnets)
			}
			want := []string{"198.51.100.1=", tc.fleetIP + "=fleet"}
			slices.Sort(want)
			if got := ownSourcesOf(detail.SourceIPs); !slices.Equal(got, want) {
				t.Fatalf("detail source IPs = %v, want the server address listed and marked fleet", got)
			}
		})
	}
}

// The admin testing someone's subscription from home lands on that account from
// the admin's own address; that address only stands for the days it was used.
func TestAccessAuditSharingIgnoresAdminTestAddressesOnlyOnTheSameDay(t *testing.T) {
	initAuditTestDB(t)
	svc := &AccessAuditService{}
	saveAuditConfig(t, svc, func(c *AuditConfig) {
		c.MaxConcurrentSubnets = 2
		c.AdminTestClients = []string{"admin"}
	})

	ingestAuditLines(t, svc, burstsOn("2026/11/19", "bob", "198.51.100.1", "203.0.113.9")+
		burstsOn("2026/11/19", "carol", "2001:db8:1::5", "2001:db8:a:b::2"))
	if got := sharingAlertsFor(t, svc, "2026-11-19", "bob"); len(got) != 1 {
		t.Fatalf("precondition: bob's two concurrent networks must alert before the admin shows up, got %v", got)
	}

	ingestAuditLines(t, svc, burstsOn("2026/11/19", "admin", "203.0.113.9", "192.0.2.7", "2001:db8:a:b::1"))
	if got := sharingAlertsFor(t, svc, "2026-11-19", "admin"); len(got) != 0 {
		t.Fatalf("admin alerts = %v, want none: admin test accounts skip their own sharing check", got)
	}
	for _, email := range []string{"bob", "carol"} {
		if got := sharingAlertsFor(t, svc, "2026-11-19", email); len(got) != 0 {
			t.Fatalf("%s alerts = %v, want none once the admin test client used that address the same day", email, got)
		}
	}
	if sum := auditSummaryFor(t, svc, "2026-11-19", "bob"); sum.UniqueIPs != 1 || sum.MaxConcurrentSubnets != 1 {
		t.Fatalf("bob IPs/peak = %d/%d, want 1/1", sum.UniqueIPs, sum.MaxConcurrentSubnets)
	}
	if sum := auditSummaryFor(t, svc, "2026-11-19", "admin"); sum.UniqueIPs != 3 {
		t.Fatalf("admin IPs = %d, want its own 3 addresses still counted", sum.UniqueIPs)
	}
	detail, err := svc.GetClientDetail("bob", "2026-11-19", 1, false, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	if got := ownSourcesOf(detail.SourceIPs); !slices.Equal(got, []string{"198.51.100.1=", "203.0.113.9=adminTest"}) {
		t.Fatalf("bob source IPs = %v, want the admin's address marked adminTest", got)
	}

	ingestAuditLines(t, svc, burstsOn("2026/11/20", "admin", "2001:db8:a:b::1")+
		burstsOn("2026/11/20", "bob", "198.51.100.1", "203.0.113.9")+
		burstsOn("2026/11/20", "carol", "2001:db8:1::5", "2001:db8:a:c::2"))
	if got := sharingAlertsFor(t, svc, "2026-11-20", "bob"); len(got) != 1 {
		t.Fatalf("bob 11-20 alerts = %v, want one: the admin did not use 203.0.113.9 that day", got)
	}
	if got := sharingAlertsFor(t, svc, "2026-11-20", "carol"); len(got) != 1 {
		t.Fatalf("carol 11-20 alerts = %v, want one: 2001:db8:a:c::/64 is not the admin's /64", got)
	}

	twoDays, err := svc.GetSummary("2026-11-20", 2, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range twoDays.Clients {
		if c.Email == "bob" && (c.UniqueIPs != 2 || c.MaxConcurrentSubnets != 2) {
			t.Fatalf("bob over two days IPs/peak = %d/%d, want 2/2: 203.0.113.9 counts on 11-20", c.UniqueIPs, c.MaxConcurrentSubnets)
		}
	}
	detail, err = svc.GetClientDetail("bob", "2026-11-20", 2, false, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	if got := ownSourcesOf(detail.SourceIPs); !slices.Equal(got, []string{"198.51.100.1=", "203.0.113.9="}) {
		t.Fatalf("bob two-day source IPs = %v, want 203.0.113.9 unmarked since it counted on 11-20", got)
	}
}

func addAuditTestNode(t *testing.T, name, address string) {
	t.Helper()
	node := model.Node{Name: name, Address: address, Port: 2053, ApiToken: "token", Enable: true}
	if err := database.GetDB().Create(&node).Error; err != nil {
		t.Fatalf("create node %s: %v", name, err)
	}
}

func ownSourcesOf(ips []AuditClientIPView) []string {
	out := make([]string, 0, len(ips))
	for _, ip := range ips {
		out = append(out, ip.SrcIP+"="+ip.OwnSource)
	}
	slices.Sort(out)
	return out
}

func seedAuditSharingAlert(t *testing.T) *AccessAuditService {
	t.Helper()
	initAuditTestDB(t)
	svc := &AccessAuditService{}
	saveAuditConfig(t, svc, func(c *AuditConfig) { c.MaxConcurrentSubnets = 2; c.AdminTestClients = []string{"admin"} })
	ingestAuditLines(t, svc, burstsOn("2026/11/19", "bob", "198.51.100.1", "203.0.113.9"))
	if n := len(sharingAlertsFor(t, svc, "2026-11-19", "bob")); n != 1 {
		t.Fatalf("precondition n=%d", n)
	}
	return svc
}

func TestAccessAuditRestoresSharingAfterNodeRetractsAdminIP(t *testing.T) {
	const d = "2026-11-19"
	svc := seedAuditSharingAlert(t)
	exp := nodeExportFor(t, nil, []entity.AuditExportIP{{Date: d, Email: "admin", SrcIP: "203.0.113.9", HitCount: 6}})
	if err := svc.ImportNodeExport(7, d, d, exp); err != nil {
		t.Fatal(err)
	}
	if n := len(sharingAlertsFor(t, svc, d, "bob")); n != 0 {
		t.Fatalf("the admin address should clear bob's alert, n=%d", n)
	}
	exp.IPs[0].SrcIP = "192.0.2.20"
	if err := svc.ImportNodeExport(7, d, d, exp); err != nil {
		t.Fatal(err)
	}
	s := auditSummaryFor(t, svc, d, "bob")
	before := len(sharingAlertsFor(t, svc, d, "bob"))
	if err := svc.ReevaluateRules(); err != nil {
		t.Fatal(err)
	}
	after := len(sharingAlertsFor(t, svc, d, "bob"))
	if !s.SharingAlert || s.MaxConcurrentSubnets != 2 || before != 1 || after != 1 {
		t.Errorf("after replacement peak=%d sharing=%v alerts=%d, after full re-evaluation alerts=%d", s.MaxConcurrentSubnets, s.SharingAlert, before, after)
	}
}

func TestAccessAuditClearsSharingAfterLatePanelIP(t *testing.T) {
	const d = "2026-11-19"
	prev := panelPublicIPs.Swap(nil)
	t.Cleanup(func() { panelPublicIPs.Store(prev) })
	svc := seedAuditSharingAlert(t)
	stubPublicIPServices(t, func(r *http.Request) (*http.Response, error) {
		if strings.HasPrefix(r.URL.Host, "ipv4.") {
			return publicIPResponse(http.StatusOK, "203.0.113.9")
		}
		return publicIPResponse(http.StatusServiceUnavailable, "")
	})
	<-(&ServerService{}).resolvePublicIPsInBackground()
	s := auditSummaryFor(t, svc, d, "bob")
	before := len(sharingAlertsFor(t, svc, d, "bob"))
	if err := svc.ReevaluateRules(); err != nil {
		t.Fatal(err)
	}
	after := len(sharingAlertsFor(t, svc, d, "bob"))
	if s.SharingAlert || s.MaxConcurrentSubnets != 1 || before != 0 || after != 0 {
		t.Errorf("after late public IP peak=%d sharing=%v alerts=%d, after full re-evaluation alerts=%d", s.MaxConcurrentSubnets, s.SharingAlert, before, after)
	}
}

func TestAccessAuditTrustingOneClientDoesNotHideAnotherAlert(t *testing.T) {
	const d = "2026-11-19"
	initAuditTestDB(t)
	svc := &AccessAuditService{}
	saveAuditConfig(t, svc, func(c *AuditConfig) { c.MaxConcurrentSubnets = 2 })
	ingestAuditLines(t, svc, burstsOn("2026/11/19", "alice", "192.0.2.1", "203.0.113.9")+burstsOn("2026/11/19", "bob", "198.51.100.1", "203.0.113.9"))
	a, err := svc.GetAlerts(d, "alice", false, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 1 || len(sharingAlertsFor(t, svc, d, "bob")) != 1 {
		t.Fatalf("precondition missing alerts")
	}
	if err := svc.TrustAlert(a[0].Id, AuditTrustClient); err != nil {
		t.Fatal(err)
	}
	if n := len(sharingAlertsFor(t, svc, d, "bob")); n != 1 {
		t.Errorf("trusting alice also changed bob's alerts from 1 to %d", n)
	}
}

type timeoutAuditResolver struct{}

func (timeoutAuditResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestAccessAuditLimitsTotalDNSTime(t *testing.T) {
	initAuditTestDB(t)
	svc := &AccessAuditService{}
	useAuditHostResolver(t, timeoutAuditResolver{})
	for i := range 16 {
		addAuditTestNode(t, fmt.Sprintf("node-%d", i), fmt.Sprintf("node-%d.example.test", i))
	}
	start := time.Now()
	if _, err := svc.GetSummary("2026-11-19", 1, AuditAllSources); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed >= 5*time.Second {
		t.Errorf("cold summary elapsed %s exceeds the batch budget", elapsed)
	}
}

// A client built before the admin test list existed posts its config without
// that key; saving from it must not wipe the list.
func TestAccessAuditConfigSaveKeepsAdminTestClientsAnOlderClientOmits(t *testing.T) {
	initAuditTestDB(t)
	svc := &AccessAuditService{}
	saveAuditConfig(t, svc, func(c *AuditConfig) { c.AdminTestClients = []string{"admin"} })

	for _, step := range []struct {
		name, body, wireList string
		want                 []string
	}{
		{"key omitted", `{"enabled":true,"maxDailySubnets":4,"trustedClients":["roamer"]}`, "", []string{"admin"}},
		{"explicit empty list", `{"enabled":true,"maxDailySubnets":4,"adminTestClients":[]}`, "[]", []string{}},
	} {
		var req AuditConfigUpdateRequest
		if err := json.Unmarshal([]byte(`{"config":`+step.body+`}`), &req); err != nil {
			t.Fatal(err)
		}
		wire, err := json.Marshal(req.Config)
		if err != nil {
			t.Fatal(err)
		}
		var posted map[string]json.RawMessage
		if err := json.Unmarshal(wire, &posted); err != nil {
			t.Fatal(err)
		}
		if got := string(posted["adminTestClients"]); got != step.wireList {
			t.Fatalf("%s: serialized adminTestClients = %q, want %q", step.name, got, step.wireList)
		}
		if err := svc.SaveConfig(req.Config.ToConfig(), false); err != nil {
			t.Fatalf("%s: SaveConfig: %v", step.name, err)
		}
		if got := svc.GetConfig().AdminTestClients; !slices.Equal(got, step.want) {
			t.Errorf("%s: adminTestClients = %q, want %q", step.name, got, step.want)
		}
	}
}
