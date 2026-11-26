package xray

import (
	"encoding/json"
	"testing"
)

// landingTestConfig mirrors a relay panel: global blackhole rules, one inbound per
// exit, a user pinned to an exit, and a relay inbound split by destination port.
const landingTestConfig = `{
	"outbounds": [
		{"tag": "to-exit-a", "protocol": "vless"},
		{"tag": "to-exit-b", "protocol": "vless"},
		{"tag": "direct", "protocol": "freedom"},
		{"tag": "blocked", "protocol": "blackhole"}
	],
	"routing": {"balancers": [{"tag": "exits", "selector": ["to-exit"]}], "rules": [
		{"type": "field", "inboundTag": ["api"], "outboundTag": "api"},
		{"type": "field", "ip": ["geoip:private"], "outboundTag": "blocked"},
		{"type": "field", "protocol": ["bittorrent"], "outboundTag": "blocked"},
		{"type": "field", "inboundTag": ["in-shared"], "user": ["regexp:^pinned(?:/.*)?$"], "outboundTag": "to-exit-b"},
		{"type": "field", "inboundTag": ["in-a", "in-shared"], "outboundTag": "to-exit-a"},
		{"type": "field", "inboundTag": ["in-b"], "outboundTag": "to-exit-b"},
		{"type": "field", "inboundTag": ["in-c"], "user": ["regexp:["], "outboundTag": "to-exit-a"},
		{"type": "field", "inboundTag": ["in-d"], "user": ["regexp:"], "outboundTag": "to-exit-a"},
		{"type": "field", "inboundTag": ["in-e"], "user": "", "outboundTag": "to-exit-a"},
		{"type": "field", "inboundTag": ["in-c", "in-d", "in-e"], "outboundTag": "to-exit-b"},
		{"type": "field", "inboundTag": ["in-relay"], "port": "10000-10002", "outboundTag": "direct"},
		{"type": "field", "inboundTag": ["in-relay"], "outboundTag": "blocked"},
		{"type": "field", "inboundTag": ["in-balanced"], "balancerTag": "exits"}
	]}
}`

func TestLandingResolver(t *testing.T) {
	cfg := &Config{}
	if err := json.Unmarshal([]byte(landingTestConfig), cfg); err != nil {
		t.Fatal(err)
	}
	r := NewLandingResolver(cfg)
	cases := []struct {
		name, inbound, email, want string
	}{
		{"inbound rule past global blackhole rules", "in-a", "alice", "to-exit-a"},
		{"second inbound rule", "in-b", "alice", "to-exit-b"},
		{"user rule wins over the later inbound rule", "in-shared", "pinned", "to-exit-b"},
		{"other users fall through to the inbound rule", "in-shared", "alice", "to-exit-a"},
		{"user rule does not leak to other inbounds", "in-a", "pinned", "to-exit-a"},
		// Xray drops a user entry it cannot compile and reads a bare "regexp:" as a literal name.
		{"user rule whose regexps all fail to compile matches nobody", "in-c", "alice", "to-exit-b"},
		{"bare regexp prefix is a literal user name", "in-d", "alice", "to-exit-b"},
		{"empty user string is a list of one unusable entry", "in-e", "alice", "to-exit-b"},
		{"destination-split relay is not attributable", "in-relay", "alice", ""},
		{"balancer counts as its own landing", "in-balanced", "alice", "exits"},
		{"no matching rule uses the first outbound", "in-unrouted", "alice", "to-exit-a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := r.Landing(tc.inbound, tc.email); got != tc.want {
				t.Fatalf("Landing(%q, %q) = %q, want %q", tc.inbound, tc.email, got, tc.want)
			}
		})
	}
}

// A destination rule that sends traffic somewhere real (not a blackhole) splits an
// inbound across exits, so nothing behind it may be attributed to a single landing.
func TestLandingResolverStopsAtGlobalSplitRule(t *testing.T) {
	cfg := &Config{}
	if err := json.Unmarshal([]byte(`{
		"outbounds": [{"tag": "to-exit-a", "protocol": "vless"}, {"tag": "direct", "protocol": "freedom"}],
		"routing": {"rules": [
			{"type": "field", "domain": ["geosite:cn"], "outboundTag": "direct"},
			{"type": "field", "inboundTag": ["in-a"], "outboundTag": "to-exit-a"}
		]}
	}`), cfg); err != nil {
		t.Fatal(err)
	}
	if got := NewLandingResolver(cfg).Landing("in-a", "alice"); got != "" {
		t.Fatalf("Landing behind a split rule = %q, want \"\"", got)
	}
}
