package xray

import "testing"

// A client on several inbounds must reach the core under a distinct name per
// inbound, or Xray sums its user counters and the panel cannot tell landings apart.
func TestInboundIdentityRoundTrip(t *testing.T) {
	cases := []struct {
		name, email, tag, want string
	}{
		{"plain", "alice", "inbound-20001", "alice/inbound-20001"},
		{"email with at sign", "bob@example.com", "in-443-tcp", "bob@example.com/in-443-tcp"},
		{"legacy email holding a slash", "team/carol", "inbound-1", "team/carol/inbound-1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := InboundIdentity(tc.email, tc.tag)
			if got != tc.want {
				t.Fatalf("InboundIdentity(%q, %q) = %q, want %q", tc.email, tc.tag, got, tc.want)
			}
			email, tag := SplitInboundIdentity(got)
			if email != tc.email || tag != tc.tag {
				t.Fatalf("SplitInboundIdentity(%q) = (%q, %q), want (%q, %q)", got, email, tag, tc.email, tc.tag)
			}
		})
	}
}

// Names the panel cannot suffix must reach the core unchanged, and decoding must
// not split them: a tag with a slash would be cut at the wrong place.
func TestInboundIdentityLeavesUnsuffixableNamesBare(t *testing.T) {
	cases := []struct {
		name, email, tag string
	}{
		{"no tag", "alice", ""},
		{"no email", "", "inbound-1"},
		{"tag holding a slash", "alice", "edge/inbound-1"},
		{"locked shadowsocks placeholder", LockedShadowsocks2022Email, "inbound-1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := InboundIdentity(tc.email, tc.tag); got != tc.email {
				t.Fatalf("InboundIdentity(%q, %q) = %q, want the bare email", tc.email, tc.tag, got)
			}
		})
	}
}

// Every name the core reports back must decode to the panel email it stands for.
func TestSplitInboundIdentityBareNames(t *testing.T) {
	cases := []struct {
		name, in, wantEmail, wantTag string
	}{
		{"pre-upgrade bare email", "alice", "alice", ""},
		{"locked shadowsocks placeholder", LockedShadowsocks2022Email, LockedShadowsocks2022Email, ""},
		{"already suffixed name is idempotent", "alice/inbound-1", "alice", "inbound-1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			email, tag := SplitInboundIdentity(tc.in)
			if email != tc.wantEmail || tag != tc.wantTag {
				t.Fatalf("SplitInboundIdentity(%q) = (%q, %q), want (%q, %q)", tc.in, email, tag, tc.wantEmail, tc.wantTag)
			}
		})
	}
	if got := InboundIdentity("alice/inbound-1", "inbound-1"); got != "alice/inbound-1" {
		t.Fatalf("re-suffixing an already suffixed name = %q, want it unchanged", got)
	}
}
