package xray

import (
	"regexp"
	"regexp/syntax"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const inboundIdentitySep = "/"

type panelIdentity struct{ email, inboundTag string }

// coreNames maps every per-inbound name this process handed the core back to its owner.
// A name built by string rules alone is ambiguous for legacy emails that hold a "/".
var coreNames sync.Map

// InboundIdentity is the name a panel client carries in the core on one inbound; callers pass
// panel emails, never core names. Xray keys user counters by name, which splits them per inbound.
func InboundIdentity(email, inboundTag string) string {
	if email == "" || inboundTag == "" || strings.HasPrefix(email, inboundIdentitySep) ||
		strings.Contains(inboundTag, inboundIdentitySep) {
		return email
	}
	name := email + inboundIdentitySep + inboundTag
	coreNames.Store(name, panelIdentity{email, inboundTag})
	return name
}

// SplitInboundIdentity maps a core user name back to the panel email and inbound tag. A name
// this process never issued (old core, pre-upgrade log line, "/locked") is a bare email.
func SplitInboundIdentity(name string) (email, inboundTag string) {
	if id, ok := coreNames.Load(name); ok {
		owner := id.(panelIdentity)
		return owner.email, owner.inboundTag
	}
	return name, ""
}

// inboundNamesSince is when this panel's core first ran with per-inbound names (unix nanoseconds,
// persisted by the panel); a log line written before it holds bare emails only.
var inboundNamesSince atomic.Int64

// SetInboundNamesSince records the moment the core first ran with per-inbound names; the zero
// time clears it (its UnixNano would overflow into a bogus switch).
func SetInboundNamesSince(at time.Time) {
	if at.IsZero() {
		inboundNamesSince.Store(0)
		return
	}
	inboundNamesSince.Store(at.UnixNano())
}

// InboundNamesSince returns the recorded switch, or the zero time when none is recorded.
func InboundNamesSince() time.Time {
	if since := inboundNamesSince.Load(); since != 0 {
		return time.Unix(0, since)
	}
	return time.Time{}
}

// SplitLoggedInboundIdentity decodes a name from an access-log line written at loggedAt. A line
// from before the switch keeps its bare email even when it equals a name issued since.
func SplitLoggedInboundIdentity(name string, loggedAt time.Time) (email, inboundTag string) {
	since := InboundNamesSince()
	if since.IsZero() || loggedAt.IsZero() || loggedAt.Before(since) {
		return name, ""
	}
	return SplitInboundIdentity(name)
}

const userRulePrefix = "regexp:"

// A tag never holds "/", so the suffix is one segment and a rule for "team" stays off "team/x/tag".
const inboundSuffixPattern = `(?:/[^/]*)?`

// UserRulePattern rewrites one routing-rule user entry so it matches the panel email
// both bare and as a per-inbound name; an entry the core cannot compile stays as is.
func UserRulePattern(entry string) string {
	pattern, isRegexp := strings.CutPrefix(entry, userRulePrefix)
	if entry == "" || (isRegexp && pattern == "") {
		return entry
	}
	if !isRegexp {
		return userRulePrefix + "^" + regexp.QuoteMeta(entry) + inboundSuffixPattern + "$"
	}
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return entry
	}
	return userRulePrefix + allowInboundSuffix(re).String()
}

// allowInboundSuffix lets every end-of-text anchor in re also accept a trailing
// "/<inbound tag>", since a per-inbound name is the email plus that suffix.
func allowInboundSuffix(re *syntax.Regexp) *syntax.Regexp {
	if re.Op == syntax.OpEndText || re.Op == syntax.OpEndLine {
		return &syntax.Regexp{Op: syntax.OpConcat, Sub: []*syntax.Regexp{mustParseRegexp(inboundSuffixPattern), re}}
	}
	for i, sub := range re.Sub {
		re.Sub[i] = allowInboundSuffix(sub)
	}
	return re
}

func mustParseRegexp(pattern string) *syntax.Regexp {
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		panic(err)
	}
	return re
}
