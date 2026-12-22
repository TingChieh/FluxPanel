package service

import (
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	xraygeodata "github.com/xtls/xray-core/common/geodata"
	"google.golang.org/protobuf/proto"
)

func useAuditGeodata(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("XRAY_LOCATION_ASSET", dir)
	prefix := netip.MustParsePrefix("223.5.5.0/24")
	for name, msg := range map[string]proto.Message{
		"geosite.dat": &xraygeodata.GeoSiteList{Entry: []*xraygeodata.GeoSite{{Code: "CN", Domain: []*xraygeodata.Domain{
			{Type: xraygeodata.Domain_Domain, Value: "cn"},
			{Type: xraygeodata.Domain_Domain, Value: "snssdk.com"},
		}}}},
		"geoip.dat": &xraygeodata.GeoIPList{Entry: []*xraygeodata.GeoIP{{Code: "CN", Cidr: []*xraygeodata.CIDR{
			{Ip: prefix.Addr().AsSlice(), Prefix: uint32(prefix.Bits())},
		}}}},
	} {
		data, err := proto.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func auditVisits(date, email string, times int, hosts ...string) string {
	var b strings.Builder
	for _, host := range hosts {
		for i := range times {
			fmt.Fprintf(&b, "%s 15:%02d:%02d.000000 from tcp:198.51.100.1:50001 accepted tcp:%s:443 [in-1 >> proxy] email: %s\n",
				strings.ReplaceAll(date, "-", "/"), i/60, i%60, host, email)
		}
	}
	return b.String()
}

func numberedHosts(n int, format string) []string {
	hosts := make([]string, n)
	for i := range hosts {
		hosts[i] = fmt.Sprintf(format, i)
	}
	return hosts
}

func TestAuditGlobalModeNeedsManyChinaSitesInOneDay(t *testing.T) {
	const day, nextDay = "2026-11-19", "2026-11-20"
	manySites := numberedHosts(20, "www.site%d.cn")
	cases := []struct {
		name string
		log  string
		want []string
	}{
		{"every app is proxied", auditVisits(day, "alice", 1, manySites...) + auditVisits(day, "alice", 80, "github.com"), []string{day}},
		{"one site short", auditVisits(day, "alice", 5, manySites[:19]...), []string{}},
		{"one chatty app", auditVisits(day, "alice", 5, numberedHosts(40, "log%d.snssdk.com")...), []string{}},
		{"raw addresses are not sites", auditVisits(day, "alice", 5, numberedHosts(40, "223.5.5.%d")...), []string{}},
		{"stray sites in heavy foreign use", auditVisits(day, "alice", 1, manySites...) + auditVisits(day, "alice", 81, "github.com"), []string{}},
		{"days do not add up", auditVisits(day, "alice", 1, manySites[:10]...) + auditVisits(nextDay, "alice", 1, manySites[10:]...), []string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			initAuditTestDB(t)
			useAuditGeodata(t)
			svc := &AccessAuditService{}
			ingestAuditLines(t, svc, tc.log)

			summary, err := svc.GetSummary(nextDay, 2, AuditAllSources)
			if err != nil {
				t.Fatal(err)
			}
			if len(summary.Clients) != 1 || !slices.Equal(summary.Clients[0].GlobalModeDates, tc.want) {
				t.Fatalf("summary clients = %+v, want globalModeDates %v", summary.Clients, tc.want)
			}
			detail, err := svc.GetClientDetail("alice", nextDay, 2, true, AuditAllSources)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(detail.GlobalModeDates, tc.want) {
				t.Fatalf("detail globalModeDates = %v, want %v", detail.GlobalModeDates, tc.want)
			}
		})
	}
}

func TestAuditDetailMarksChinaTargets(t *testing.T) {
	initAuditTestDB(t)
	useAuditGeodata(t)
	svc := &AccessAuditService{}
	ingestAuditLines(t, svc, auditVisits("2026-11-19", "alice", 3, "mcs.feishu.cn", "223.5.5.5")+
		auditVisits("2026-11-19", "alice", 2, "github.com", "push.vendor.cn"))

	detail, err := svc.GetClientDetail("alice", "2026-11-19", 1, true, AuditAllSources)
	if err != nil {
		t.Fatal(err)
	}
	// push.vendor.cn is folded as noise, yet its hits still reached the entry.
	if detail.CNHits != 8 {
		t.Fatalf("cnHits = %d, want 8", detail.CNHits)
	}
	got := make(map[string]string)
	for _, g := range detail.Domains {
		for _, s := range g.Subdomains {
			got[s.Domain] = fmt.Sprintf("%d %t", g.CNHits, s.CNTarget)
		}
	}
	want := map[string]string{"mcs.feishu.cn": "3 true", "223.5.5.5": "3 true", "github.com": "0 false"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("group cnHits / cnTarget = %v, want %v", got, want)
	}
}

func TestAuditReadsSurviveMissingGeodata(t *testing.T) {
	initAuditTestDB(t)
	t.Setenv("XRAY_LOCATION_ASSET", t.TempDir())
	svc := &AccessAuditService{}
	ingestAuditLines(t, svc, auditVisits("2026-11-19", "alice", 3, "mcs.feishu.cn"))

	got := auditSummaryFor(t, svc, "2026-11-19", "alice")
	if got.TotalHits != 3 || got.GlobalModeDates == nil || len(got.GlobalModeDates) != 0 {
		t.Fatalf("summary = %+v, want 3 hits and an empty date list", got)
	}
}
