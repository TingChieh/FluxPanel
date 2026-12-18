package service

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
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
func TestAccessAuditSharingIgnoresAddressesATrustedClientUsedThatDay(t *testing.T) {
	initAuditTestDB(t)
	svc := &AccessAuditService{}
	saveAuditConfig(t, svc, func(c *AuditConfig) {
		c.MaxConcurrentSubnets = 2
		c.TrustedClients = []string{"admin"}
	})

	ingestAuditLines(t, svc, burstsOn("2026/11/19", "bob", "198.51.100.1", "203.0.113.9")+
		burstsOn("2026/11/19", "carol", "2001:db8:1::5", "2001:db8:a:b::2"))
	if got := sharingAlertsFor(t, svc, "2026-11-19", "bob"); len(got) != 1 {
		t.Fatalf("precondition: bob's two concurrent networks must alert before the admin shows up, got %v", got)
	}

	ingestAuditLines(t, svc, burstsOn("2026/11/19", "admin", "203.0.113.9", "2001:db8:a:b::1"))
	for _, email := range []string{"bob", "carol"} {
		if got := sharingAlertsFor(t, svc, "2026-11-19", email); len(got) != 0 {
			t.Fatalf("%s alerts = %v, want none once the trusted admin used that address the same day", email, got)
		}
	}
	if sum := auditSummaryFor(t, svc, "2026-11-19", "bob"); sum.UniqueIPs != 1 || sum.MaxConcurrentSubnets != 1 {
		t.Fatalf("bob IPs/peak = %d/%d, want 1/1", sum.UniqueIPs, sum.MaxConcurrentSubnets)
	}
	if sum := auditSummaryFor(t, svc, "2026-11-19", "admin"); sum.UniqueIPs != 2 {
		t.Fatalf("admin IPs = %d, want its own 2 addresses still counted", sum.UniqueIPs)
	}
	detail, err := svc.GetClientDetail("bob", "2026-11-19", 1, false, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	if got := ownSourcesOf(detail.SourceIPs); !slices.Equal(got, []string{"198.51.100.1=", "203.0.113.9=trustedClient"}) {
		t.Fatalf("bob source IPs = %v, want the admin's address marked trustedClient", got)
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
