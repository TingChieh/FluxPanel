package xray

import (
	"regexp"
	"strings"
	"testing"

	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/features/routing"
)

type userContext struct {
	routing.Context
	user string
}

func (c userContext) GetUser() string { return c.user }

// A rewritten regexp entry must match a per-inbound name exactly when the original matches
// the panel email; a hit only on the "/<tag>" suffix would reroute or block that user.
func TestUserRulePatternKeepsTheRegexpMatchSetOfTheEmail(t *testing.T) {
	patterns := []string{
		`443`, `inbound`, `-`, `/`, `.`, `^$`, `^a`, `^alice$`, `alice$`, `e$|443`, `a$b`,
		`(a$)*x`, `^(carol|dave)$`, `(?i)^ALICE$`, `\b443\b`, `ice\b`, `ice\B`, `(?m)ice$`,
		`(ice|$)$`, `(ab)+$`, `[a-z]{3,}$`, `[^/]+$`, `.*-443`, `-443$`, `^alice(/.*)?$`, `$`, `(?i)^vip-.*$`, `(?s).$`,
		`e$b`, `e$\B`, `ic(?:e$)*\b`, `ic(?:e$)?\b`, `c(?:e$)+`,
	}
	emails := []string{"alice", "bob443", "carol", "ab", "x-443", "ALICE", "ice", "VIP-x", "team/inbound-1", "ice\nbob"}
	tags := []string{"inbound-443", "in-1", "x"}
	for _, pattern := range patterns {
		original := regexp.MustCompile(pattern)
		matcher := router.NewUserMatcher([]string{UserRulePattern(userRulePrefix + pattern)})
		for _, email := range emails {
			want := original.MatchString(email)
			for _, tag := range tags {
				name := InboundIdentity(email, tag)
				if got := matcher.Apply(userContext{user: name}); got != want {
					t.Errorf("regexp:%s on %q (email %q) matched = %v, want %v", pattern, name, email, got, want)
				}
			}
			if regexp.MustCompile(`/`).MatchString(email) {
				continue
			}
			if got := matcher.Apply(userContext{user: email}); got != want {
				t.Errorf("regexp:%s on bare %q matched = %v, want %v", pattern, email, got, want)
			}
		}
	}
}

// The core silently drops a user entry it cannot compile, so a rewrite past Go's regexp limits
// must hand the core the entry as written rather than a pattern that matches nobody.
func TestUserRulePatternKeepsAnEntryWhoseRewriteCannotCompile(t *testing.T) {
	for _, pattern := range []string{
		`(?:e$|a){2,1000}`,
		strings.Repeat("(", 998) + "a" + strings.Repeat(")", 998),
	} {
		entry := userRulePrefix + pattern
		if _, err := regexp.Compile(pattern); err != nil {
			t.Fatalf("test pattern must compile as written: %v", err)
		}
		if got := UserRulePattern(entry); got != entry {
			t.Errorf("UserRulePattern(%.40q) = %.60q, want the entry as written", entry, got)
		}
	}
}
