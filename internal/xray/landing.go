package xray

import (
	"cmp"
	"encoding/json"
	"slices"

	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/infra/conf"
)

// LandingResolver attributes a client's traffic on one inbound to the outbound or
// balancer tag the routing sends it to, or "" when the routing cannot say.
type LandingResolver struct {
	rules    []landingRule
	fallback string
}

type landingRule struct {
	inboundTags []string
	// users is nil when the rule has no user list; a list Xray cannot use still matches nobody.
	users  *router.UserMatcher
	target string
	// destDependent rules route by destination, so they divert only part of the traffic.
	destDependent bool
	blackhole     bool
}

// landingRuleSelectors are the rule keys that depend on who sent the traffic, not where it goes.
var landingRuleSelectors = []string{"type", "inboundTag", "user", "outboundTag", "balancerTag", "ruleTag"}

// NewLandingResolver reads cfg's routing; Xray evaluates rules in order and sends
// unmatched traffic to the first outbound, and the resolver follows the same order.
func NewLandingResolver(cfg *Config) *LandingResolver {
	r := &LandingResolver{}
	if cfg == nil {
		return r
	}
	var outbounds []struct {
		Tag      string `json:"tag"`
		Protocol string `json:"protocol"`
	}
	_ = json.Unmarshal(cfg.OutboundConfigs, &outbounds)
	blackholes := make(map[string]bool, len(outbounds))
	for i, ob := range outbounds {
		if i == 0 {
			r.fallback = ob.Tag
		}
		blackholes[ob.Tag] = ob.Protocol == "blackhole"
	}

	var routing struct {
		Rules []map[string]json.RawMessage `json:"rules"`
	}
	_ = json.Unmarshal(cfg.RouterConfig, &routing)
	for _, raw := range routing.Rules {
		rule := landingRule{
			inboundTags: stringList(raw["inboundTag"]),
			target:      cmp.Or(rawString(raw["outboundTag"]), rawString(raw["balancerTag"])),
		}
		if users := stringList(raw["user"]); len(users) > 0 {
			rule.users = router.NewUserMatcher(users)
		}
		for key := range raw {
			if !slices.Contains(landingRuleSelectors, key) {
				rule.destDependent = true
			}
		}
		rule.blackhole = blackholes[rule.target]
		r.rules = append(r.rules, rule)
	}
	return r
}

// Landing returns the exit for email's traffic on inboundTag. Destination rules to a blackhole are
// skipped, so bytes Xray counted on connections they blocked land on that exit too (see e2e test).
func (r *LandingResolver) Landing(inboundTag, email string) string {
	coreName := InboundIdentity(email, inboundTag)
	for _, rule := range r.rules {
		if !rule.matches(inboundTag, coreName) {
			continue
		}
		if rule.destDependent {
			if rule.blackhole {
				continue
			}
			return ""
		}
		return rule.target
	}
	return r.fallback
}

func (rule landingRule) matches(inboundTag, coreName string) bool {
	if len(rule.inboundTags) > 0 && !slices.Contains(rule.inboundTags, inboundTag) {
		return false
	}
	return rule.users == nil || rule.users.Apply(userRoutingContext{user: coreName})
}

// userRoutingContext feeds the core's own user matcher, which reads nothing but the user.
type userRoutingContext struct {
	routing.Context
	user string
}

func (c userRoutingContext) GetUser() string { return c.user }

// stringList decodes a rule field with the core's own list type: a string splits on ",".
func stringList(raw json.RawMessage) []string {
	var list conf.StringList
	if len(raw) == 0 || json.Unmarshal(raw, &list) != nil {
		return nil
	}
	return list
}

func rawString(raw json.RawMessage) string {
	var s string
	_ = json.Unmarshal(raw, &s)
	return s
}
