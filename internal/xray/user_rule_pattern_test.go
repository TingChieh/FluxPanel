package xray

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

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
		started := time.Now()
		_, err := UserRulePattern(entry)
		first := time.Since(started)
		if err == nil || !strings.Contains(err.Error(), entry[:min(len(entry), 32)]) {
			t.Fatalf("UserRulePattern(%.40q) error = %v, want one naming the entry", entry, err)
		}
		// The watchdog retries this error every few seconds into the log.
		if msg := err.Error(); len(msg) > 200 || strings.Contains(msg, tagSuffix.String()) {
			t.Errorf("error is %d bytes or embeds the rewrite: %.300s", len(msg), msg)
		}
		started = time.Now()
		_, again := UserRulePattern(entry)
		if repeat := time.Since(started); again == nil || again.Error() != err.Error() || repeat > first/10 {
			t.Errorf("second call took %v after %v, error %v; want the cached refusal", repeat, first, again)
		}
	}
}

// Every edited template can bring new entries; the rewrite cache must not grow without bound.
func TestUserRuleRewriteCacheStaysBounded(t *testing.T) {
	for i := range maxCachedUserRuleRewrites + 10 {
		if _, err := UserRulePattern(fmt.Sprintf("bounded-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	cached := 0
	userRuleRewrites.Range(func(any, any) bool { cached++; return true })
	if cached > maxCachedUserRuleRewrites {
		t.Fatalf("rewrite cache holds %d entries, want at most %d", cached, maxCachedUserRuleRewrites)
	}
}
