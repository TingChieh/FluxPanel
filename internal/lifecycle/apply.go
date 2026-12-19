package lifecycle

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

func (p LifecyclePolicy) valid(armed bool) bool {
	maxValue, ok := map[string]int{"interval": 36500, "month": 31, "week": 7, "none": 0}[p.Mode]
	if !ok || p.Value > maxValue || p.Value < 0 || (p.Value == 0) != (p.Mode == "none") || p.Mode == "none" && armed {
		return false
	}
	if p.Cap != "0" && number(p.Spent) > number(p.Cap) {
		return false
	}
	_, err := time.LoadLocation(p.Zone)
	return p.Zone != "Local" && err == nil
}

func validDeadline(end, delay, version, period string, activation *string) bool {
	if delay != "0" && (end != "0" || number(delay) <= 2000 || activation == nil) {
		return false
	}
	return activation == nil || *activation == period && version != "0"
}

func (m LifecycleMember) valid() bool {
	if m.Owner != "master" || !m.Policy.valid(m.Armed) || !validDeadline(m.EndMS, m.DelayedMS, m.ActivationVersion, m.Period, m.ActivationPeriod) {
		return false
	}
	if m.Kind != "account" && m.Kind != "standalone" || (m.Child != nil) != (m.Kind == "account") {
		return false
	}
	if c := m.Child; c != nil && !validDeadline(c.EndMS, c.DelayedMS, c.ActivationVersion, m.Period, c.ActivationPeriod) {
		return false
	}
	seen := map[[2]string]bool{}
	parentStop, account := false, false
	for _, s := range m.Stops {
		key := [2]string{s.Scope, string(s.Reason)}
		if seen[key] {
			return false
		}
		seen[key] = true
		switch s.Scope {
		case "member":
			if number(s.Since) > number(m.MemberRevision) {
				return false
			}
		case "parent", "contract":
			if s.Scope == "parent" && m.Child == nil || number(s.Since) > number(m.Revision) {
				return false
			}
			if m.Child != nil && s.Reason != Account {
				parentStop = true
			}
		default:
			return false
		}
		if s.Reason != Quota && (s.Window != "" || s.Period != "") {
			return false
		}
		switch s.Reason {
		case Manual, MigrationLegacy, Expiry:
		case Account:
			if m.Child == nil {
				return false
			}
			account = true
		case CapExhausted:
			if m.Policy.Cap == "0" || m.Policy.Spent != m.Policy.Cap {
				return false
			}
		case TruncatedCatchUp:
			if m.Policy.Cap == "0" || m.Policy.Spent == m.Policy.Cap {
				return false
			}
		case Quota:
			if s.Scope == "parent" || m.Child != nil && s.Scope == "contract" {
				if s.Period != m.Period || s.Window != "" {
					return false
				}
			} else if s.Window != m.Window || s.Period != "" {
				return false
			}
		default:
			return false
		}
	}
	return (!parentStop || account) && m.Allow == (len(m.Stops) == 0)
}

func (c LifecycleConfig) validate() bool {
	if !c.LifecyclePeer.validate() || len(c.Removed) > 1024 {
		return false
	}
	switch c.Operation {
	case "delete":
		if c.Enabled || len(c.Members) != 0 {
			return false
		}
	case "replace":
	default:
		return false
	}
	ids := map[string]LifecycleMember{}
	names := map[string]bool{}
	for _, m := range c.Members {
		name := strings.ToLower(m.Email)
		if names[name] || ids[m.ClientID].ClientID != "" || !m.valid() {
			return false
		}
		ids[m.ClientID] = m
		names[name] = true
	}
	for _, r := range c.Removed {
		if ids[r.ClientID].ClientID != "" || number(r.RemovedAtGeneration) > number(c.Generation) {
			return false
		}
		ids[r.ClientID] = LifecycleMember{ClientID: r.ClientID}
	}
	for _, g := range c.InitialLeases {
		m := ids[g.ClientID]
		if !c.Enabled || !m.Allow || !g.valid() || g.Membership != m.Membership || g.MemberRevision != m.MemberRevision || g.Window != m.Window || g.EnableEpoch != c.EnableEpoch {
			return false
		}
		if !g.within(m.EndMS, m.DelayedMS) || m.Child != nil && !g.within(m.Child.EndMS, m.Child.DelayedMS) {
			return false
		}
		delete(ids, g.ClientID)
	}
	return true
}

func (g LifecycleGrant) within(end, delay string) bool {
	return (end == "0" || number(g.UntilMS) <= number(end)) && (delay == "0" || number(g.UntilMS)-number(g.IssuedMS) <= number(delay))
}

func (a LifecycleApply) validate() bool {
	c, b := a.Lifecycle, a.Inbound
	if !slices.Contains([]string{"vless", "vmess", "trojan", "shadowsocks", "hysteria", "wireguard", "masque"}, b.Protocol) {
		return false
	}
	if !c.validate() || b.Enable != c.Enabled || b.Port < 0 || b.Port > 65535 || b.SubSortIndex < 0 || b.TrafficResetDay < 0 || b.TrafficResetDay > 31 {
		return false
	}
	if !slices.Contains([]string{"node", "listen", "custom"}, b.ShareAddrStrategy) || !slices.Contains([]string{"never", "hourly", "daily", "weekly", "monthly"}, b.TrafficReset) {
		return false
	}
	var settings struct {
		Clients []struct {
			Email      string `json:"email"`
			Enable     *bool  `json:"enable"`
			ExpiryTime *int64 `json:"expiryTime"`
			TotalGB    *int64 `json:"totalGB"`
		} `json:"clients"`
	}
	if HasReservedJSON([]byte(b.Settings)) || json.Unmarshal([]byte(b.Settings), &settings) != nil || settings.Clients == nil || len(settings.Clients) != len(c.Members) {
		return false
	}
	members := map[string]LifecycleMember{}
	for _, m := range c.Members {
		members[m.Email] = m
	}
	for _, client := range settings.Clients {
		m, ok := members[client.Email]
		if !ok || client.Enable == nil || *client.Enable != m.Allow {
			return false
		}
		end, delay, limit := m.EndMS, m.DelayedMS, m.Policy.QuotaBytes
		if m.Child != nil {
			end, delay, limit = m.Child.EndMS, m.Child.DelayedMS, m.Child.QuotaBytes
		}
		if client.ExpiryTime != nil && *client.ExpiryTime != number(end)-number(delay) || client.TotalGB != nil && *client.TotalGB != number(limit) {
			return false
		}
		delete(members, client.Email)
	}
	digest, err := a.ConfigDigest()
	return err == nil && digest == a.Digest
}

// Hash stable configuration only. Preserve Xray array order and sort
// independent policy sets without mutating the caller's slices.
func (a LifecycleApply) ConfigDigest() (string, error) {
	for _, s := range []*string{&a.Inbound.Settings, &a.Inbound.StreamSettings, &a.Inbound.Sniffing} {
		canonical, err := canonicalObject(*s)
		if err != nil {
			return "", err
		}
		*s = canonical
	}
	members := slices.Clone(a.Lifecycle.Members)
	slices.SortFunc(members, func(a, b LifecycleMember) int { return cmp.Compare(a.ClientID, b.ClientID) })
	for i := range members {
		stops := slices.Clone(members[i].Stops)
		slices.SortFunc(stops, func(a, b LifecycleStop) int {
			return cmp.Or(cmp.Compare(a.Scope, b.Scope), cmp.Compare(a.Reason, b.Reason))
		})
		members[i].Stops = stops
	}
	a.Lifecycle.Members = members
	raw, err := json.Marshal(a)
	if err != nil {
		return "", err
	}
	var obj map[string]any
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err = dec.Decode(&obj); err != nil {
		return "", err
	}
	delete(obj, "digest")
	config := obj["lifecycle"].(map[string]any)
	delete(config, "bootId")
	delete(config, "initialLeases")
	raw, err = json.Marshal(obj)
	return wirecodec.Sha256Hex(raw), err
}

func (c LifecycleChunk) validate() bool {
	if !c.LifecyclePeer.validate() || c.Count < 1 || c.Count > 16 || c.Index < 0 || c.Index >= c.Count || c.TotalLength < 1 || c.TotalLength > MaxTransfer || c.Count != (c.TotalLength+MaxPage-1)/MaxPage {
		return false
	}
	size := min(MaxPage, c.TotalLength-c.Index*MaxPage)
	if len(c.Data) != base64.StdEncoding.EncodedLen(size) {
		return false
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(c.Data)
	return err == nil && len(raw) == size && (c.Count != 1 || wirecodec.Sha256Hex(raw) == c.TransferHash)
}

func (m LifecycleMissing) validate() bool {
	seen := map[int]bool{}
	for _, i := range m.Missing {
		if i < 0 || i >= 16 || seen[i] {
			return false
		}
		seen[i] = true
	}
	return m.LifecyclePeer.validate() && len(seen) > 0
}
