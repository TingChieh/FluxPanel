package xray

import (
	"errors"
	"fmt"
	"regexp"
	"regexp/syntax"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
)

const inboundIdentitySep = "/"

// PanelIdentity is the panel email and inbound tag behind one per-inbound core name.
type PanelIdentity struct{ Email, InboundTag string }

// coreNames maps every per-inbound name this panel handed the core back to its owner.
// A name built by string rules alone is ambiguous for legacy emails that hold a "/".
var coreNames sync.Map

// coreNamesUnsaved is set by a name issued since the panel last saved the names.
var coreNamesUnsaved atomic.Bool

// InboundIdentity is the name a panel client carries in the core on one inbound; callers pass
// panel emails, never core names. Xray keys user counters by name, which splits them per inbound.
func InboundIdentity(email, inboundTag string) string {
	if email == "" || inboundTag == "" || strings.HasPrefix(email, inboundIdentitySep) ||
		strings.Contains(inboundTag, inboundIdentitySep) {
		return email
	}
	name := email + inboundIdentitySep + inboundTag
	if _, known := coreNames.LoadOrStore(name, PanelIdentity{email, inboundTag}); !known {
		coreNamesUnsaved.Store(true)
	}
	return name
}

// InboundNamesUnsaved reports whether a name was issued since the last successful save.
func InboundNamesUnsaved() bool { return coreNamesUnsaved.Load() }

// SaveInboundNames hands save every name issued so far; a failed save leaves them unsaved.
func SaveInboundNames(save func([]PanelIdentity) error) error {
	coreNamesUnsaved.Store(false)
	var issued []PanelIdentity
	coreNames.Range(func(_, id any) bool {
		issued = append(issued, id.(PanelIdentity))
		return true
	})
	if err := save(issued); err != nil {
		coreNamesUnsaved.Store(true)
		return err
	}
	return nil
}

// SplitInboundIdentity maps a core user name back to the panel email and inbound tag. A name
// this panel never issued (old core, pre-upgrade log line, "/locked") is a bare email.
func SplitInboundIdentity(name string) (email, inboundTag string) {
	if id, ok := coreNames.Load(name); ok {
		owner := id.(PanelIdentity)
		return owner.Email, owner.InboundTag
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

var (
	anyRunes       = mustParseRegexp(`(?s:.*)`)
	slashFreeRunes = mustParseRegexp(`[^/]*`)
	tagSuffix      = mustParseRegexp(`/[^/]*\z`)
	beginText      = &syntax.Regexp{Op: syntax.OpBeginText}
	endText        = &syntax.Regexp{Op: syntax.OpEndText}
	emptyMatch     = &syntax.Regexp{Op: syntax.OpEmptyMatch}
	noMatch        = &syntax.Regexp{Op: syntax.OpNoMatch}
)

type userRuleRewrite struct {
	pattern string
	err     error
}

// userRuleRewrites caches rewrites by entry: a pathological one costs seconds and the watchdog
// regenerates the config every few seconds. Capped so edited templates cannot grow it forever.
var (
	userRuleRewrites     sync.Map
	userRuleRewriteCount atomic.Int64
)

const maxCachedUserRuleRewrites = 4096

// UserRulePattern rewrites one routing-rule user entry so it matches the panel email both bare
// and as a per-inbound name. An entry the core cannot compile stays as is (it matches nobody).
func UserRulePattern(entry string) (string, error) {
	if cached, ok := userRuleRewrites.Load(entry); ok {
		rewrite := cached.(userRuleRewrite)
		return rewrite.pattern, rewrite.err
	}
	pattern, err := rewriteUserRule(entry)
	if userRuleRewriteCount.Add(1) > maxCachedUserRuleRewrites {
		userRuleRewrites.Clear()
		userRuleRewriteCount.Store(1)
	}
	userRuleRewrites.Store(entry, userRuleRewrite{pattern, err})
	return pattern, err
}

func rewriteUserRule(entry string) (string, error) {
	pattern, isRegexp := strings.CutPrefix(entry, userRulePrefix)
	if entry == "" || (isRegexp && pattern == "") {
		return entry, nil
	}
	if !isRegexp {
		return userRulePrefix + "^" + regexp.QuoteMeta(entry) + inboundSuffixPattern + "$", nil
	}
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return entry, nil
	}
	// The core searches the whole name; only a match inside the email part may count.
	inboundName := matchBeforeSuffix(concat(anyRunes, re, anyRunes), tagSuffix, tagSuffix)
	bareName := concat(slashFreeRunes, withoutSlash(re), slashFreeRunes, endText)
	rewritten := concat(beginText, alternate(inboundName, bareName)).String()
	if _, err := regexp.Compile(rewritten); err != nil {
		// The parse error quotes the whole rewrite (tens of KB); its code alone says why.
		reason := err.Error()
		if syntaxErr := (*syntax.Error)(nil); errors.As(err, &syntaxErr) {
			reason = string(syntaxErr.Code)
		}
		return "", fmt.Errorf("routing rule user %s cannot be matched against per-inbound client names: %s",
			shortEntry(entry), reason)
	}
	return userRulePrefix + rewritten, nil
}

// shortEntry quotes entry for an error message, cut to its first 48 runes when longer than 64.
func shortEntry(entry string) string {
	if runes := []rune(entry); len(runes) > 64 {
		return fmt.Sprintf("%q… (%d bytes)", string(runes[:48]), len(entry))
	}
	return strconv.Quote(entry)
}

// matchBeforeSuffix returns re followed by next, with re's end-of-text anchors holding where the
// email ends; atEnd is what must follow there: the rest of re matching empty, then the tag suffix.
func matchBeforeSuffix(re, next, atEnd *syntax.Regexp) *syntax.Regexp {
	if !anchorsAtEnd(re) {
		return concat(re, next)
	}
	switch re.Op {
	case syntax.OpEndText:
		return atEnd
	case syntax.OpEndLine:
		return alternate(atEnd, concat(re, next))
	case syntax.OpCapture:
		return matchBeforeSuffix(re.Sub[0], next, atEnd)
	case syntax.OpConcat:
		for i := len(re.Sub) - 1; i >= 0; i-- {
			next, atEnd = matchBeforeSuffix(re.Sub[i], next, atEnd), concat(emptyAtEnd(re.Sub[i]), atEnd)
		}
		return next
	case syntax.OpAlternate:
		subs := make([]*syntax.Regexp, len(re.Sub))
		for i, sub := range re.Sub {
			subs[i] = matchBeforeSuffix(sub, next, atEnd)
		}
		return alternate(subs...)
	case syntax.OpQuest:
		return alternate(matchBeforeSuffix(re.Sub[0], next, atEnd), next)
	case syntax.OpPlus:
		return matchBeforeSuffix(concat(re.Sub[0], star(re.Sub[0])), next, atEnd)
	case syntax.OpRepeat:
		// Only a repeat that can reach the email's end is expanded; others stay compact.
		return matchBeforeSuffix(re.Simplify(), next, atEnd)
	case syntax.OpStar:
		// Only the last repetition can reach the email's end; an earlier one's \z never holds.
		return concat(re, alternate(next, matchBeforeSuffix(re.Sub[0], next, atEnd)))
	}
	return concat(re, next)
}

// emptyAtEnd is what re asserts when it matches empty at the end of a non-empty email. A word
// boundary there reads the same before "/" as at the end of text, since "/" is not a word rune.
func emptyAtEnd(re *syntax.Regexp) *syntax.Regexp {
	switch re.Op {
	case syntax.OpEmptyMatch, syntax.OpEndText, syntax.OpEndLine, syntax.OpStar, syntax.OpQuest:
		return emptyMatch
	case syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		return re
	case syntax.OpCapture, syntax.OpPlus:
		return emptyAtEnd(re.Sub[0])
	case syntax.OpRepeat:
		if re.Min == 0 {
			return emptyMatch
		}
		return emptyAtEnd(re.Sub[0])
	case syntax.OpConcat, syntax.OpAlternate:
		subs := make([]*syntax.Regexp, len(re.Sub))
		for i, sub := range re.Sub {
			subs[i] = emptyAtEnd(sub)
		}
		if re.Op == syntax.OpConcat {
			return concat(subs...)
		}
		return alternate(subs...)
	}
	return noMatch
}

func anchorsAtEnd(re *syntax.Regexp) bool {
	if re.Op == syntax.OpEndText || re.Op == syntax.OpEndLine {
		return true
	}
	for _, sub := range re.Sub {
		if anchorsAtEnd(sub) {
			return true
		}
	}
	return false
}

// withoutSlash keeps every rune re consumes off "/", so on a slash-free name it matches as before.
func withoutSlash(re *syntax.Regexp) *syntax.Regexp {
	return mapRegexp(re, func(node *syntax.Regexp) *syntax.Regexp {
		switch node.Op {
		case syntax.OpLiteral:
			if slices.Contains(node.Rune, '/') {
				return noMatch
			}
		case syntax.OpAnyChar, syntax.OpAnyCharNotNL, syntax.OpCharClass:
			ranges := []rune{0, unicode.MaxRune}
			switch node.Op {
			case syntax.OpAnyCharNotNL:
				ranges = []rune{0, '\n' - 1, '\n' + 1, unicode.MaxRune}
			case syntax.OpCharClass:
				ranges = node.Rune
			}
			kept := dropRune(ranges, '/')
			if len(kept) == 0 {
				return noMatch
			}
			return &syntax.Regexp{Op: syntax.OpCharClass, Flags: node.Flags, Rune: kept}
		}
		return nil
	})
}

func dropRune(ranges []rune, r rune) []rune {
	var kept []rune
	for i := 0; i+1 < len(ranges); i += 2 {
		lo, hi := ranges[i], ranges[i+1]
		if r < lo || r > hi {
			kept = append(kept, lo, hi)
			continue
		}
		if lo < r {
			kept = append(kept, lo, r-1)
		}
		if r < hi {
			kept = append(kept, r+1, hi)
		}
	}
	return kept
}

// mapRegexp copies re, replacing every node for which replace returns non-nil.
func mapRegexp(re *syntax.Regexp, replace func(*syntax.Regexp) *syntax.Regexp) *syntax.Regexp {
	if replaced := replace(re); replaced != nil {
		return replaced
	}
	cp := *re
	cp.Sub = make([]*syntax.Regexp, len(re.Sub))
	for i, sub := range re.Sub {
		cp.Sub[i] = mapRegexp(sub, replace)
	}
	return &cp
}

func concat(subs ...*syntax.Regexp) *syntax.Regexp {
	return &syntax.Regexp{Op: syntax.OpConcat, Sub: subs}
}

func alternate(subs ...*syntax.Regexp) *syntax.Regexp {
	return &syntax.Regexp{Op: syntax.OpAlternate, Sub: subs}
}

func star(sub *syntax.Regexp) *syntax.Regexp {
	return &syntax.Regexp{Op: syntax.OpStar, Sub: []*syntax.Regexp{sub}}
}

func mustParseRegexp(pattern string) *syntax.Regexp {
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		panic(err)
	}
	return re
}
