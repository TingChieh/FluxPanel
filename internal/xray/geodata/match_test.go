package geodata

import (
	"errors"
	"maps"
	"slices"
	"testing"

	xraygeodata "github.com/xtls/xray-core/common/geodata"
)

func matched(t *testing.T, store *Store, name, code string, targets ...string) []string {
	t.Helper()
	hits, err := store.Match(name, code, targets)
	if err != nil {
		t.Fatalf("Match(%s, %s): %v", name, code, err)
	}
	return slices.Sorted(maps.Keys(hits))
}

func TestMatchDomainsFollowsEachRuleKind(t *testing.T) {
	dir := t.TempDir()
	writeSiteDB(t, dir, "geosite.dat",
		site("other", domain(xraygeodata.Domain_Domain, "example.org")),
		site("CN",
			domain(xraygeodata.Domain_Domain, "cn"),
			domain(xraygeodata.Domain_Domain, "Taobao.com"),
			domain(xraygeodata.Domain_Full, "www.full.net"),
			domain(xraygeodata.Domain_Substr, "keyw"),
			domain(xraygeodata.Domain_Regex, `^cdn\d+\.re\.io$`),
			domain(xraygeodata.Domain_Regex, `(`),
		),
		// The core merges records that repeat a code, so the match has to as well.
		site("cn", domain(xraygeodata.Domain_Domain, "late.com")),
	)

	got := matched(t, NewStore(dir), "geosite.dat", "cn",
		"mcs-bd.feishu.cn", "taobao.com", "ut.TAOBAO.com", "nottaobao.com",
		"www.full.net", "a.www.full.net", "my-keyword.dev", "cdn12.re.io", "cdnx.re.io",
		"sub.late.com", "example.org", "223.5.5.5", "")
	want := []string{
		"cdn12.re.io", "mcs-bd.feishu.cn", "my-keyword.dev", "sub.late.com", "taobao.com", "ut.TAOBAO.com", "www.full.net",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("matched = %q, want %q", got, want)
	}
}

func TestMatchIPsHonoursPrefixLength(t *testing.T) {
	dir := t.TempDir()
	writeIPDB(t, dir, "geoip.dat",
		geoip("us", "8.8.8.0/24"),
		geoip("cn", "223.5.5.0/24", "140.205.0.0/16", "2400:3200::/32"),
	)

	got := matched(t, NewStore(dir), "geoip.dat", "cn",
		"223.5.5.5", "223.5.6.5", "140.205.70.130", "::ffff:140.205.1.1", "2400:3200::1", "2400:3201::1", "8.8.8.8", "feishu.cn")
	want := []string{"140.205.70.130", "223.5.5.5", "2400:3200::1", "::ffff:140.205.1.1"}
	if !slices.Equal(got, want) {
		t.Fatalf("matched = %q, want %q", got, want)
	}
}

func TestMatchReportsUnknownCategory(t *testing.T) {
	dir := t.TempDir()
	writeSiteDB(t, dir, "geosite.dat", site("google", domain(xraygeodata.Domain_Domain, "google.com")))
	if _, err := NewStore(dir).Match("geosite.dat", "cn", []string{"feishu.cn"}); !errors.Is(err, ErrUnknownCategory) {
		t.Fatalf("err = %v, want ErrUnknownCategory", err)
	}
}
