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
		`e$b`, `e$\B`, `ic(?:e$)*\b`, `ic(?:e$)?\b`, `c(?:e$)+`, `^\w{1,1000}$`, `^\w{1,4}$`, `c(?:e$){1,2}`,
		`e$(?:\B){1,2}`, `e$(?:x){0,2}`,
	}
	emails := []string{
		"alice", "bob443", "carol", "ab", "x-443", "ALICE", "ice", "VIP-x", "team/inbound-1", "ice\nbob",
		strings.Repeat("a", 1000), strings.Repeat("a", 1001),
	}
	tags := []string{"inbound-443", "in-1", "x"}
	for _, pattern := range patterns {
		original := regexp.MustCompile(pattern)
		rewritten, err := UserRulePattern(userRulePrefix + pattern)
		if err != nil {
			t.Fatalf("regexp:%.40s: %v", pattern, err)
		}
		matcher := router.NewUserMatcher([]string{rewritten})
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

// An entry whose exact rewrite exceeds Go's regexp limits must be refused by name: as written
// the core would test it against "email/tag", and dropped it would silently match nobody.
func TestUserRulePatternRefusesAnEntryItCannotRewriteExactly(t *testing.T) {
	for _, pattern := range []string{
		`(?:e$|a){2,1000}`,
		strings.Repeat("(", 998) + "a" + strings.Repeat(")", 998),
	} {
		entry := userRulePrefix + pattern
		if _, err := regexp.Compile(pattern); err != nil {
			t.Fatalf("test pattern must compile as written: %v", err)
		}
		got, err := UserRulePattern(entry)
		if err == nil || !strings.Contains(err.Error(), entry) {
			t.Errorf("UserRulePattern(%.40q) = %.60q, %v; want an error naming the entry", entry, got, err)
		}
	}
}
