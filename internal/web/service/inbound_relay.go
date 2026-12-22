package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xtls/xray-core/infra/conf"
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/config"
	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/util/common"
	"github.com/TingChieh/FluxPanel/internal/util/json_util"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

const (
	reachListen        = "listen"
	reachFallbackType  = "fallback type"
	reachFallbackDest  = "fallback dest"
	reachCustomSockopt = "customSockopt"
	reachRealityTarget = "REALITY target"
)

// localReaches lists what an inbound's listen and fallbacks reach on this host, and the dests
// a child could prove. Only an IP listen is never a unix socket; no dest may name a control port.
func localReaches(ib *model.Inbound) (reaches []pushReach, provable []string, err error) {
	if ib.Listen != "" {
		if _, err := netip.ParseAddr(ib.Listen); err != nil {
			reaches = append(reaches, pushReach{field: reachListen, value: ib.Listen})
		}
	}
	// Each entry is a root setsockopt on the listener, before bind.
	if raw := customSockopt(ib.StreamSettings); raw != "" {
		reaches = append(reaches, pushReach{field: reachCustomSockopt, value: raw})
	}
	var reserved func(uint16) bool
	for _, leaf := range jsonLeaves(ib.Settings) {
		switch {
		case leaf.endsWith("fallbacks", "[]", "type"):
			if leaf.value != "" && leaf.value != "tcp" {
				reaches = append(reaches, pushReach{field: reachFallbackType, value: leaf.value})
			}
		case leaf.endsWith("fallbacks", "[]", "dest"):
			if reserved == nil {
				if reserved, err = reservedLocalPorts(); err != nil {
					return nil, nil, err
				}
			}
			if fallbackReachesHost(leaf.value, reserved) {
				reaches = append(reaches, pushReach{field: reachFallbackDest, value: leaf.value})
			}
			if dest, err := netip.ParseAddrPort(leaf.value); err == nil && dest.String() == leaf.value && !reserved(dest.Port()) {
				provable = append(provable, leaf.value)
			}
		}
	}
	return reaches, provable, nil
}

// lookupRelayHost resolves a relay target's public name; tests swap it for a fixed answer.
var lookupRelayHost = net.DefaultResolver.LookupNetIP

const relayLookupTimeout = 3 * time.Second

// checkPushedRelayNames refuses a pushed fallback whose public name resolves to this host or
// its network now. A name that fails to resolve, or rebinds later, still passes: the core redials.
func checkPushedRelayNames(settings string) error {
	checked := map[string]bool{}
	for _, leaf := range jsonLeaves(settings) {
		if !leaf.endsWith("fallbacks", "[]", "dest") {
			continue
		}
		host, _, err := net.SplitHostPort(leaf.value)
		if err != nil || checked[host] || namesInternalHost(host) {
			continue
		}
		checked[host] = true
		if _, err := netip.ParseAddr(host); err == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), relayLookupTimeout)
		addrs, _ := lookupRelayHost(ctx, "ip", host)
		cancel()
		for _, addr := range addrs {
			if isBlockedIP(net.IP(addr.Unmap().AsSlice())) {
				return pushedReachError(pushReach{field: reachFallbackDest, value: leaf.value},
					fmt.Sprintf("its name resolves to %s on this host or its network", addr))
			}
		}
	}
	return nil
}

func fallbackReachesHost(dest string, reserved func(uint16) bool) bool {
	host, portText, err := net.SplitHostPort(dest)
	if err != nil {
		return true
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 || reserved(uint16(port)) {
		return true
	}
	return namesInternalHost(host)
}

// portRanges is a set of ports as inclusive low-high pairs.
type portRanges [][2]int

func (ranges portRanges) contain(port uint16) bool {
	return slices.ContainsFunc(ranges, func(r [2]int) bool { return int(port) >= r[0] && int(port) <= r[1] })
}

// reservedLocalPorts covers the panel, subscription and core control listeners: a public
// name may resolve to this host by dial time, so a fallback may not use one whatever the host.
func reservedLocalPorts() (func(uint16) bool, error) {
	panel, err := panelPorts()
	if err != nil {
		return nil, err
	}
	control, err := coreControlPorts()
	if err != nil {
		return nil, err
	}
	return slices.Concat(panel, control).contain, nil
}

// panelPorts are the web panel's and subscription server's own: ordinary public ports such
// as 443, which other hosts serve too.
func panelPorts() (portRanges, error) {
	var settings SettingService
	panel, err := settings.GetPort()
	if err != nil {
		return nil, err
	}
	sub, err := settings.GetSubPort()
	if err != nil {
		return nil, err
	}
	ranges := portRanges{{panel, panel}, {sub, sub}}
	if port, set, err := config.GetPortOverride(); err != nil {
		return nil, err
	} else if set {
		ranges = append(ranges, [2]int{port, port})
	}
	return ranges, nil
}

// coreControlPorts are the core's API, metrics, egress bridges and template inbounds, which
// only this host is meant to reach.
func coreControlPorts() (portRanges, error) {
	var ranges portRanges
	for _, text := range xrayOwnPorts() {
		if port, err := strconv.Atoi(text); err == nil {
			ranges = append(ranges, [2]int{port, port})
		}
	}
	// The egress bridges are loopback SOCKS inbounds the config generator adds, never rows.
	for _, ib := range (&InboundService{}).runningLocalInbounds() {
		if ib.Tag == PanelEgressInboundTag || strings.HasPrefix(ib.Tag, "node-egress-") {
			ranges = append(ranges, [2]int{ib.Port, ib.Port})
		}
	}
	template, err := (&SettingService{}).GetXrayConfigTemplate()
	if err != nil {
		return nil, err
	}
	var tmpl struct {
		Inbounds []struct {
			Port json.RawMessage `json:"port"`
		} `json:"inbounds"`
	}
	if err := json.Unmarshal([]byte(template), &tmpl); err != nil {
		return nil, err
	}
	for _, ib := range tmpl.Inbounds {
		fromTemplate, err := templatePortRanges(ib.Port)
		if err != nil {
			return nil, err
		}
		ranges = append(ranges, fromTemplate...)
	}
	return ranges, nil
}

// templatePortRanges reads a template inbound's port the way the core does: a number, or a
// string of comma-separated ports and "low-high" ranges.
func templatePortRanges(raw json.RawMessage) ([][2]int, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var number int
	if json.Unmarshal(raw, &number) == nil {
		return [][2]int{{number, number}}, nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return nil, fmt.Errorf("template inbound port %s: %w", raw, err)
	}
	var ranges [][2]int
	for part := range strings.SplitSeq(text, ",") {
		low, high, isRange := strings.Cut(strings.TrimSpace(part), "-")
		from, err := strconv.Atoi(strings.TrimSpace(low))
		if err != nil {
			return nil, fmt.Errorf("template inbound port %q: %w", text, err)
		}
		to := from
		if isRange {
			if to, err = strconv.Atoi(strings.TrimSpace(high)); err != nil {
				return nil, fmt.Errorf("template inbound port %q: %w", text, err)
			}
		}
		ranges = append(ranges, [2]int{from, to})
	}
	return ranges, nil
}

// relayNetworks are the transports, as xray-core lowercases them, whose listener a TCP
// fallback can hand a connection to.
var relayNetworks = map[string]bool{
	"tcp": true, "raw": true, "ws": true, "websocket": true, "httpupgrade": true,
	"grpc": true, "xhttp": true, "splithttp": true,
}

// relayStream is the part of streamSettings that decides where a listener binds, decoded
// with xray-core's own case-folding: "Method" overrides "network" whatever its case.
type relayStream struct {
	Network     *conf.TransportProtocol `json:"network"`
	Method      *conf.TransportProtocol `json:"method"`
	TLSSettings struct {
		ALPN *conf.StringList `json:"alpn"`
	} `json:"tlsSettings"`
	Sockopt struct {
		V6Only        bool            `json:"v6only"`
		Tproxy        string          `json:"tproxy"`
		Interface     string          `json:"interface"`
		CustomSockopt json.RawMessage `json:"customSockopt"`
	} `json:"sockopt"`
}

// customSockopt is the setsockopt list a stream hands the core, compacted; "" when none.
func customSockopt(stream string) string {
	var s relayStream
	if stream == "" || json.Unmarshal([]byte(stream), &s) != nil {
		return ""
	}
	raw := bytes.TrimSpace(s.Sockopt.CustomSockopt)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) || bytes.Equal(raw, []byte("[]")) {
		return ""
	}
	var compact bytes.Buffer
	if json.Compact(&compact, raw) != nil {
		return string(raw)
	}
	return compact.String()
}

// settingsNetworks is the network list a Shadowsocks or Tunnel inbound gives the core, read
// as xray-core reads it; nil when the protocol has none or the inbound leaves it unset.
func settingsNetworks(protocol model.Protocol, settings string) (*conf.NetworkList, error) {
	if protocol != model.Shadowsocks && protocol != model.Tunnel {
		return nil, nil
	}
	var s struct {
		AllowedNetwork *conf.NetworkList `json:"allowedNetwork"`
		Network        *conf.NetworkList `json:"network"`
	}
	if settings != "" {
		if err := json.Unmarshal([]byte(settings), &s); err != nil {
			return nil, err
		}
	}
	if protocol == model.Tunnel && s.Network == nil {
		return s.AllowedNetwork, nil
	}
	return s.Network, nil
}

func networkListHas(list *conf.NetworkList, want string) bool {
	return slices.ContainsFunc(*list, func(n conf.Network) bool { return strings.ToLower(string(n)) == want })
}

// streamNetwork is the transport xray-core runs a stream on, lowercased: a non-empty "method"
// in any case overrides "network", and neither means tcp.
func streamNetwork(stream string) (string, error) {
	var s relayStream
	if stream != "" {
		if err := json.Unmarshal([]byte(stream), &s); err != nil {
			return "", err
		}
	}
	switch {
	case s.Method != nil && *s.Method != "":
		return strings.ToLower(string(*s.Method)), nil
	case s.Network != nil:
		return strings.ToLower(string(*s.Network)), nil
	}
	return "tcp", nil
}

// relayCarriesTCP reports whether the core gives the inbound a TCP listener; a network list
// it cannot parse, or one without tcp, gives none.
func relayCarriesTCP(protocol model.Protocol, settings, stream string) bool {
	switch protocol {
	case model.VLESS, model.VMESS, model.Trojan, model.HTTP, model.Mixed:
		return true
	case model.MASQUE:
		return masqueTransports(stream)&transportTCP != 0
	case model.Shadowsocks, model.Tunnel:
		list, err := settingsNetworks(protocol, settings)
		return err == nil && (list == nil || networkListHas(list, "tcp"))
	}
	return false
}

// relayAddrs lists the addresses through which a fallback reaches the inbound's own TCP
// listener: while the core serves it, nothing else on this host can hold them.
func relayAddrs(protocol model.Protocol, listen string, port int, settings, stream string) []netip.AddrPort {
	if port <= 0 || port > 65535 || !relayCarriesTCP(protocol, settings, stream) {
		return nil
	}
	var s relayStream
	network, err := streamNetwork(stream)
	if err != nil || (stream != "" && json.Unmarshal([]byte(stream), &s) != nil) {
		return nil
	}
	var alpn []string
	if s.TLSSettings.ALPN != nil {
		alpn = *s.TLSSettings.ALPN
	}
	// A device binding or a raw setsockopt can let another listener share the address.
	if !relayNetworks[network] || (s.Sockopt.Tproxy != "" && s.Sockopt.Tproxy != "off") ||
		s.Sockopt.Interface != "" || customSockopt(stream) != "" ||
		((network == "xhttp" || network == "splithttp") && slices.Contains(alpn, "h3")) {
		return nil
	}
	p := uint16(port)
	if isAnyListen(listen) {
		if s.Sockopt.V6Only {
			return []netip.AddrPort{netip.AddrPortFrom(netip.IPv6Loopback(), p)}
		}
		return []netip.AddrPort{
			netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), p),
			netip.AddrPortFrom(netip.IPv6Loopback(), p),
		}
	}
	ip, err := netip.ParseAddr(listen)
	if err != nil || ip.Zone() != "" || ip.Is4In6() || ip.IsMulticast() || ip.IsLinkLocalUnicast() {
		return nil
	}
	return []netip.AddrPort{netip.AddrPortFrom(ip, p)}
}

func inboundRelayAddrs(ib *model.Inbound) []netip.AddrPort {
	return relayAddrs(ib.Protocol, ib.Listen, ib.Port, ib.Settings, ib.StreamSettings)
}

func configRelayAddrs(ib *xray.InboundConfig) []netip.AddrPort {
	return relayAddrs(model.Protocol(ib.Protocol), configListen(ib.Listen), ib.Port, string(ib.Settings), string(ib.StreamSettings))
}

// derivedFallbackDest is the dest a fallback rule takes from its child: the first address
// relayAddrs proves, so a node accepts what its master generates.
func derivedFallbackDest(child *model.Inbound) string {
	if addrs := inboundRelayAddrs(child); len(addrs) > 0 {
		return addrs[0].String()
	}
	listen := strings.TrimSpace(child.Listen)
	if isAnyListen(listen) {
		listen = "127.0.0.1"
	}
	return net.JoinHostPort(listen, strconv.Itoa(child.Port))
}

// relayChild is the one enabled inbound of this host, other than self, listening on dest.
func relayChild(tx *gorm.DB, self int, dest netip.AddrPort) (*model.Inbound, error) {
	var candidates []model.Inbound
	if err := tx.Where("node_id IS NULL AND enable = ? AND port = ? AND id <> ?", true, dest.Port(), self).
		Find(&candidates).Error; err != nil {
		return nil, err
	}
	var child *model.Inbound
	for i := range candidates {
		if !slices.Contains(inboundRelayAddrs(&candidates[i]), dest) {
			continue
		}
		if child != nil {
			return nil, common.NewErrorf("more than one inbound of this node listens on %s", dest)
		}
		child = &candidates[i]
	}
	if child == nil {
		return nil, common.NewErrorf("no enabled TCP inbound of this node listens on %s", dest)
	}
	return child, nil
}

// coreHoldsRelay reports whether, of the inbounds a core serves, only tag holds dest.
func coreHoldsRelay(inbounds []xray.InboundConfig, tag string, dest netip.AddrPort) bool {
	found := false
	for i := range inbounds {
		if !slices.Contains(configRelayAddrs(&inbounds[i]), dest) {
			continue
		}
		if inbounds[i].Tag != tag || found {
			return false
		}
		found = true
	}
	return found
}

// runningLocalInbounds is what this panel's core serves right now; nil when it cannot tell.
func (s *InboundService) runningLocalInbounds() []xray.InboundConfig {
	rt, err := s.runtimeFor(&model.Inbound{})
	if err != nil {
		return nil
	}
	if core, ok := rt.(runtime.CoreInbounds); ok {
		return core.RunningInbounds()
	}
	return nil
}

// recordLocalReaches stores this host's evidence for ib's listen and fallbacks. A local
// writer approves them; a push keeps an approval only by echoing it, else a running child proves it.
func (s *InboundService) recordLocalReaches(tx *gorm.DB, ib *model.Inbound, update bool) error {
	if ib.NodeID != nil {
		return nil
	}
	reaches, provable, err := localReaches(ib)
	if err != nil {
		return err
	}
	var previous []model.InboundReachGrant
	if update {
		if err := tx.Where("inbound_id = ?", ib.Id).Find(&previous).Error; err != nil {
			return err
		}
	}
	if err := tx.Where("inbound_id = ?", ib.Id).Delete(&model.InboundReachGrant{}).Error; err != nil {
		return err
	}
	var running []xray.InboundConfig
	for i, reach := range reaches {
		if slices.Contains(reaches[:i], reach) {
			continue
		}
		grant := model.InboundReachGrant{InboundID: ib.Id, Field: reach.field, Value: reach.value}
		if s.FromNodeSync && !slices.Contains(previous, grant) {
			if reach.field != reachFallbackDest {
				return pushedReachError(reach, "only an admin of this node may set it")
			}
			if !slices.Contains(provable, reach.value) {
				return pushedReachError(reach, "a local fallback must name the address of an inbound of this node, not a control port")
			}
			dest := netip.MustParseAddrPort(reach.value)
			child, err := relayChild(tx, ib.Id, dest)
			if err != nil {
				return pushedReachError(reach, err.Error())
			}
			if running == nil {
				running = s.runningLocalInbounds()
			}
			if !coreHoldsRelay(running, child.Tag, dest) {
				return pushedReachError(reach, fmt.Sprintf("inbound %q is not serving it in the running core", child.Tag))
			}
			grant.ChildID = child.Id
		}
		if err := tx.Create(&grant).Error; err != nil {
			return err
		}
	}
	return nil
}

func pushedReachError(reach pushReach, why string) error {
	return common.NewErrorf("a pushed inbound may not set %s to %q on this node: %s", reach.field, reach.value, why)
}

// relayHolderChanged reports whether an edit can move what a pushed fallback proved by this
// inbound reaches: its tag, its enable flag or the addresses it serves.
func relayHolderChanged(before, after *model.Inbound) bool {
	return before.Enable != after.Enable || before.Tag != after.Tag ||
		!slices.Equal(inboundRelayAddrs(before), inboundRelayAddrs(after))
}

// hasRelayDependents reports whether a pushed fallback was proven by this inbound, so a
// change to it must rebuild the inbounds that fall back to it.
func hasRelayDependents(tx *gorm.DB, id int) (bool, error) {
	var n int64
	err := tx.Model(&model.InboundReachGrant{}).Where("child_id = ?", id).Count(&n).Error
	return n > 0, err
}

// staleRelayDests lists the pushed fallback dests of inbound id whose child no longer holds
// them among the inbounds a core serves; they would reach whatever takes the address next.
func staleRelayDests(tx *gorm.DB, id int, core func() []xray.InboundConfig) (map[string]bool, error) {
	var grants []model.InboundReachGrant
	if err := tx.Where("inbound_id = ? AND child_id > 0", id).Find(&grants).Error; err != nil || len(grants) == 0 {
		return nil, err
	}
	serving := core()
	stale := map[string]bool{}
	for _, grant := range grants {
		var child model.Inbound
		if err := tx.Where("id = ? AND node_id IS NULL AND enable = ?", grant.ChildID, true).
			Limit(1).Find(&child).Error; err != nil {
			return nil, err
		}
		dest, err := netip.ParseAddrPort(grant.Value)
		if child.Id == 0 || err != nil || !slices.Contains(inboundRelayAddrs(&child), dest) ||
			!coreHoldsRelay(serving, child.Tag, dest) {
			stale[grant.Value] = true
		}
	}
	return stale, nil
}

// withoutStaleRunningRelays applies staleRelayDests to an inbound about to join the running core.
func (s *InboundService) withoutStaleRunningRelays(tx *gorm.DB, ib *model.Inbound) (string, error) {
	if ib.NodeID != nil || ib.Id == 0 {
		return ib.Settings, nil
	}
	if tx == nil {
		tx = database.GetDB()
	}
	stale, err := staleRelayDests(tx, ib.Id, s.runningLocalInbounds)
	if err != nil {
		return "", err
	}
	return withoutStaleRelays(ib.Tag, ib.Settings, stale)
}

// withoutStaleRelays drops from settings every fallback whose dest is stale.
func withoutStaleRelays(tag, settings string, stale map[string]bool) (string, error) {
	if len(stale) == 0 {
		return settings, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(settings), &fields); err != nil {
		return "", err
	}
	for key, raw := range fields {
		if !strings.EqualFold(key, "fallbacks") {
			continue
		}
		var rules []map[string]any
		if err := json.Unmarshal(raw, &rules); err != nil {
			return "", err
		}
		kept := slices.DeleteFunc(rules, func(rule map[string]any) bool {
			for name, value := range rule {
				if dest, ok := value.(string); ok && strings.EqualFold(name, "dest") && stale[dest] {
					logger.Warningf("inbound %q: dropping pushed fallback to %s, no running inbound of this node holds it", tag, dest)
					return true
				}
			}
			return false
		})
		if len(kept) == 0 {
			delete(fields, key)
			continue
		}
		encoded, err := json.Marshal(kept)
		if err != nil {
			return "", err
		}
		fields[key] = encoded
	}
	out, err := json.Marshal(fields)
	return string(out), err
}

// dropStaleRelays applies staleRelayDests to a config about to run: its own inbounds are
// what the core will serve, and a child it cannot bind fails the whole config.
func dropStaleRelays(tx *gorm.DB, inbounds []*model.Inbound, configs []xray.InboundConfig) error {
	if tx == nil {
		tx = database.GetDB()
	}
	var n int64
	if err := tx.Model(&model.InboundReachGrant{}).Where("child_id > 0").Count(&n).Error; err != nil || n == 0 {
		return err
	}
	ids := make(map[string]int, len(inbounds))
	for _, ib := range inbounds {
		ids[ib.Tag] = ib.Id
	}
	for i := range configs {
		id, ok := ids[configs[i].Tag]
		if !ok {
			continue
		}
		stale, err := staleRelayDests(tx, id, func() []xray.InboundConfig { return configs })
		if err != nil {
			return err
		}
		if len(stale) == 0 {
			continue
		}
		settings, err := withoutStaleRelays(configs[i].Tag, string(configs[i].Settings), stale)
		if err != nil {
			return err
		}
		configs[i].Settings = json_util.RawMessage(settings)
	}
	return nil
}

// relayApplyMu orders a child giving up its socket against a master joining the core, so
// a master built while its child served can never land after the child is gone.
var relayApplyMu sync.Mutex

// rebuildRelayDependents rebuilds, in the running core, the local masters whose pushed fallback
// the child proved; false if one could not be rebuilt. Hold relayApplyMu.
func (s *InboundService) rebuildRelayDependents(childID int) bool {
	db := database.GetDB()
	var ids []int
	if err := db.Model(&model.InboundReachGrant{}).Where("child_id = ?", childID).
		Distinct().Pluck("inbound_id", &ids).Error; err != nil {
		logger.Warning("relay dependents of inbound", childID, ":", err)
		return false
	}
	ok := true
	for _, id := range ids {
		var master model.Inbound
		if err := db.Where("id = ? AND node_id IS NULL AND enable = ?", id, true).Limit(1).Find(&master).Error; err != nil {
			ok = false
			continue
		}
		if master.Id == 0 {
			continue
		}
		rt, err := s.runtimeFor(&master)
		if err != nil {
			ok = false
			continue
		}
		built, err := s.buildInboundForLocalRuntime(db, &master)
		// A master the core cannot rebuild stays out of it rather than keep a stale fallback.
		if err := rt.DelInbound(context.Background(), &master); err != nil && !xray.IsMissingHandlerErr(err) {
			logger.Warning("rebuild fallback master", master.Tag, ":", err)
			ok = false
			continue
		}
		if err == nil {
			err = rt.AddInbound(context.Background(), built)
		}
		if err != nil {
			logger.Warning("rebuild fallback master", master.Tag, ":", err)
			ok = false
		}
	}
	return ok
}

// releaseRelayChild takes a child out of the core after its masters stopped falling back to it.
// It reports whether a restart must still finish the job.
func (s *InboundService) releaseRelayChild(rt runtime.Runtime, child *model.Inbound, dependents bool) (bool, error) {
	relayApplyMu.Lock()
	defer relayApplyMu.Unlock()
	rebuilt := !dependents || s.rebuildRelayDependents(child.Id)
	return !rebuilt, rt.DelInbound(context.Background(), child)
}

// addRelayAwareInbound adds an inbound to the core with any fallback its child no longer
// holds dropped at the last moment, then lets the masters this child proves use it again.
func (s *InboundService) addRelayAwareInbound(rt runtime.Runtime, ib *model.Inbound, dependents bool) (bool, error) {
	relayApplyMu.Lock()
	defer relayApplyMu.Unlock()
	settings, err := s.withoutStaleRunningRelays(nil, ib)
	if err != nil {
		return false, err
	}
	payload := *ib
	payload.Settings = settings
	if err := rt.AddInbound(context.Background(), &payload); err != nil {
		return false, err
	}
	return dependents && !s.rebuildRelayDependents(ib.Id), nil
}
