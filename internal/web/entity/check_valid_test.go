package entity

import (
	"strings"
	"testing"
)

func TestCheckValidWildcardListenPortConflict(t *testing.T) {
	s := &AllSetting{WebPort: 2053, SubPort: 2053, WebListen: "0.0.0.0", SubListen: ""}
	if err := s.CheckValid(); err == nil {
		t.Error("CheckValid must reject the same port bound on 0.0.0.0 and \"\" (both wildcard)")
	}

	ok := &AllSetting{WebPort: 2053, SubPort: 2053, WebListen: "127.0.0.1", SubListen: "192.168.1.1"}
	if err := ok.CheckValid(); err != nil {
		t.Errorf("distinct specific listens on the same port should be allowed: %v", err)
	}
}

// The allowlist and the trusted-proxy list share one validator, so this also
// pins that each list still reports its own message (#5378).
func TestCheckValidIPOrCIDRLists(t *testing.T) {
	base := func() *AllSetting {
		return &AllSetting{WebPort: 2053, SubPort: 2096}
	}

	for _, v := range []string{"", "203.0.113.10", "198.51.100.0/24", " 203.0.113.10 , 2001:db8::/32 ", "203.0.113.10,,"} {
		s := base()
		s.IpLimitAllowlist = v
		if err := s.CheckValid(); err != nil {
			t.Errorf("ipLimitAllowlist=%q: unexpected error %v", v, err)
		}
	}

	for _, v := range []string{"nonsense", "203.0.113.10/33", "203.0.113.10, oops"} {
		s := base()
		s.IpLimitAllowlist = v
		err := s.CheckValid()
		if err == nil {
			t.Errorf("ipLimitAllowlist=%q: want error, got nil", v)
			continue
		}
		if !strings.Contains(err.Error(), "IP limit allowlist entry is not valid:") {
			t.Errorf("ipLimitAllowlist=%q: error %q does not name the setting", v, err)
		}
	}

	s := base()
	s.TrustedProxyCIDRs = "127.0.0.1/32, bogus"
	err := s.CheckValid()
	if err == nil || !strings.Contains(err.Error(), "trusted proxy CIDR is not valid: bogus") {
		t.Errorf("trustedProxyCIDRs error = %v, want it to name the trusted-proxy list and the bad entry", err)
	}
}

// The middleware only strips the port, so a saved scheme, port or path could
// never match the Host header and locked the panel behind 403.
func TestCheckValidNormalizesPanelAndSubDomains(t *testing.T) {
	tests := []struct {
		name, in, want, wantErr string
	}{
		{"empty", "", "", ""},
		{"capitals, spaces and root dot", " Panel.Example.COM. ", "panel.example.com", ""},
		{"IPv6 address", "2001:DB8::1", "2001:db8::1", ""},
		{"scheme", "https://panel.example.com", "", "must be a bare host name without scheme, port or path: https://panel.example.com"},
		{"port", "panel.example.com:8443", "", "must be a bare host name without scheme, port or path: panel.example.com:8443"},
		{"path", "panel.example.com/x", "", "must be a bare host name without scheme, port or path: panel.example.com/x"},
		{"inner space", "panel example.com", "", "must be a bare host name without scheme, port or path: panel example.com"},
		{"bracketed IPv6", "[2001:db8::1]", "", "must be a bare host name without scheme, port or path: [2001:db8::1]"},
	}
	for _, tc := range tests {
		for _, field := range []string{"web domain", "subscription domain"} {
			t.Run(field+"/"+tc.name, func(t *testing.T) {
				s := &AllSetting{WebPort: 2053, SubPort: 2096}
				target := &s.WebDomain
				if field == "subscription domain" {
					target = &s.SubDomain
				}
				*target = tc.in
				err := s.CheckValid()
				if tc.wantErr != "" {
					if err == nil || err.Error() != field+" "+tc.wantErr {
						t.Fatalf("CheckValid(%q) error = %v, want %q", tc.in, err, field+" "+tc.wantErr)
					}
					return
				}
				if err != nil {
					t.Fatalf("CheckValid(%q): unexpected error %v", tc.in, err)
				}
				if *target != tc.want {
					t.Errorf("CheckValid(%q) saved %q, want %q", tc.in, *target, tc.want)
				}
			})
		}
	}
}
