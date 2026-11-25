package xray

import (
	"testing"
	"time"
)

// A client on several inbounds must reach the core under a distinct name per inbound,
// and every name must map back to exactly the panel email that produced it.
func TestInboundIdentityRoundTrip(t *testing.T) {
	cases := []struct {
		name, email, tag, want string
	}{
		{"plain", "alice", "inbound-20001", "alice/inbound-20001"},
		{"email with at sign", "bob@example.com", "in-443-tcp", "bob@example.com/in-443-tcp"},
		{"legacy email holding a slash", "team/carol", "inbound-1", "team/carol/inbound-1"},
		{"legacy email ending in its own tag", "team/inbound-1", "inbound-1", "team/inbound-1/inbound-1"},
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

// A name this panel never handed the core (an old core, a pre-upgrade log line) is a bare
// email, even when it looks suffixed; guessing a split there would rename a real user.
func TestSplitInboundIdentityKeepsUnknownNamesWhole(t *testing.T) {
	for _, name := range []string{"carol", "legacy/inbound-77", "x/y/inbound-78", LockedShadowsocks2022Email} {
		if email, tag := SplitInboundIdentity(name); email != name || tag != "" {
			t.Fatalf("SplitInboundIdentity(%q) = (%q, %q), want (%q, \"\")", name, email, tag, name)
		}
	}
}

// An access-log line can predate the switch to per-inbound names, and then a legacy email can
// equal a name the panel issues today ("team/inbound-1"); the line's time decides which it is.
func TestSplitLoggedInboundIdentityUsesTheLineTime(t *testing.T) {
	prev := inboundNamesSince.Load()
	t.Cleanup(func() { inboundNamesSince.Store(prev) })
	// Mid-second on purpose: access-log times carry microseconds.
	switchedAt := time.Date(2026, 11, 25, 12, 0, 0, 800_000_000, time.UTC)
	issued := InboundIdentity("team", "inbound-1")
	legacyIssued := InboundIdentity("team/inbound-1", "inbound-1")

	inboundNamesSince.Store(0)
	if email, _ := SplitLoggedInboundIdentity(issued, switchedAt.Add(time.Hour)); email != issued {
		t.Fatalf("with no switch recorded, %q decoded to %q; want it kept whole", issued, email)
	}

	SetInboundNamesSince(switchedAt)
	cases := []struct {
		name, line string
		at         time.Time
		wantEmail  string
		wantTag    string
	}{
		{"pre-upgrade bare legacy email a second before", issued, switchedAt.Add(-time.Second), issued, ""},
		{"pre-upgrade line 500ms before, same second", issued, switchedAt.Add(-500 * time.Millisecond), issued, ""},
		{"issued name 500ms after, same second", issued, switchedAt.Add(500 * time.Millisecond), "team", "inbound-1"},
		{"issued name a second after", issued, switchedAt.Add(time.Second), "team", "inbound-1"},
		{"legacy slash email issued after the switch", legacyIssued, switchedAt.Add(time.Second), "team/inbound-1", "inbound-1"},
		{"line with no parsable time", issued, time.Time{}, issued, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			email, tag := SplitLoggedInboundIdentity(tc.line, tc.at)
			if email != tc.wantEmail || tag != tc.wantTag {
				t.Fatalf("SplitLoggedInboundIdentity(%q, %v) = (%q, %q), want (%q, %q)", tc.line, tc.at, email, tag, tc.wantEmail, tc.wantTag)
			}
		})
	}
}
