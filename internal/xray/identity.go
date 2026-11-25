package xray

import (
	"regexp"
	"regexp/syntax"
	"strings"
)

const inboundIdentitySep = "/"

// InboundIdentity is the name a panel client carries in the core on one inbound.
// Xray keys user counters by name, so a per-inbound name is what splits traffic by landing.
func InboundIdentity(email, inboundTag string) string {
	if email == "" || inboundTag == "" || strings.HasPrefix(email, inboundIdentitySep) ||
		strings.Contains(inboundTag, inboundIdentitySep) {
		return email
	}
	if strings.HasSuffix(email, inboundIdentitySep+inboundTag) {
		return email
	}
	return email + inboundIdentitySep + inboundTag
}

// SplitInboundIdentity maps a core user name back to the panel email and inbound tag.
// It cuts at the last "/" so a legacy email holding one survives; "/locked" stays whole.
func SplitInboundIdentity(name string) (email, inboundTag string) {
	i := strings.LastIndex(name, inboundIdentitySep)
	if i <= 0 {
		return name, ""
	}
	return name[:i], name[i+1:]
}

const userRulePrefix = "regexp:"

const inboundSuffixPattern = `(?:/.*)?`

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
