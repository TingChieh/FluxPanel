package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/util/common"
)

// jsonLeaf is one scalar of a JSON document with the lowercased key path leading to it.
// Repeated keys each yield a leaf: xray-core binds keys case-folded, and the last wins.
type jsonLeaf struct {
	path  []string
	value string
}

func (l jsonLeaf) endsWith(suffix ...string) bool {
	return len(l.path) >= len(suffix) && slices.Equal(l.path[len(l.path)-len(suffix):], suffix)
}

// jsonLeaves walks raw token by token, so no repeated key hides behind another.
func jsonLeaves(raw string) []jsonLeaf {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var leaves []jsonLeaf
	var walk func(path []string) bool
	walk = func(path []string) bool {
		tok, err := dec.Token()
		if err != nil {
			return false
		}
		switch tok {
		case json.Delim('{'):
			for dec.More() {
				key, err := dec.Token()
				if err != nil {
					return false
				}
				name, _ := key.(string)
				if !walk(append(slices.Clone(path), strings.ToLower(name))) {
					return false
				}
			}
			_, err = dec.Token()
			return err == nil
		case json.Delim('['):
			for dec.More() {
				if !walk(append(slices.Clone(path), "[]")) {
					return false
				}
			}
			_, err = dec.Token()
			return err == nil
		}
		leaves = append(leaves, jsonLeaf{path: path, value: fmt.Sprint(tok)})
		return true
	}
	walk(nil)
	return leaves
}

// isEnvRef matches what xray-core expands from the panel's environment: a whole value, or
// one entry of a comma list such as a port list.
func isEnvRef(value string) bool {
	for part := range strings.SplitSeq(value, ",") {
		if strings.HasPrefix(strings.TrimSpace(part), "env:") {
			return true
		}
	}
	return false
}

// validateInboundEnvRefs refuses "env:NAME" anywhere the core would expand it: the panel's
// environment (database DSN, token key) must not reach a config or a load error quoting it.
func validateInboundEnvRefs(inbound *model.Inbound) error {
	found := isEnvRef(inbound.Listen)
	for _, raw := range []string{inbound.Settings, inbound.StreamSettings, inbound.Sniffing} {
		for _, leaf := range jsonLeaves(raw) {
			found = found || isEnvRef(leaf.value)
		}
	}
	if found {
		return common.NewError(`an inbound must not refer to environment variables ("env:")`)
	}
	return nil
}

// pushReach is one field of a pushed inbound that names a resource on this host.
type pushReach struct {
	field, value string
}

// validatePushedInbound refuses, on a master's push, the fields that reach this host's own
// files, sockets and services; listen and fallbacks need the evidence recordLocalReaches keeps.
func validatePushedInbound(inbound, stored *model.Inbound) error {
	if (stored == nil || stored.Protocol != inbound.Protocol) && !nodeEligibleProtocols[inbound.Protocol] {
		return common.NewErrorf("%s inbounds cannot be pushed to a node", inbound.Protocol)
	}
	reaches := hostReaches(inbound)
	var allowed []pushReach
	if stored != nil {
		allowed = hostReaches(stored)
	}
	for _, r := range reaches {
		if slices.Contains(allowed, r) {
			continue
		}
		if r.field == reachRealityTarget {
			if err := checkPushedRealityTarget(r.value); err != nil {
				return fmt.Errorf("a pushed inbound may not set %s to %q on this node: %w", r.field, r.value, err)
			}
			continue
		}
		return common.NewErrorf("a pushed inbound may not set %s to %q on this node", r.field, r.value)
	}
	return checkPushedRelayNames(inbound.Settings)
}

// hostReaches lists every REALITY target, public or not: judging one may need a DNS lookup,
// which a target the node already stores must never wait on.
func hostReaches(inbound *model.Inbound) []pushReach {
	var reaches []pushReach
	add := func(field string, leaf jsonLeaf) {
		reaches = append(reaches, pushReach{field: field, value: leaf.value})
	}
	streamLeaves := jsonLeaves(inbound.StreamSettings)
	// A whole object is one reach: a push keeping the type but moving the url or folder
	// is a different reach than the one this node stores.
	object := func(field string, container ...string) {
		var parts []string
		for _, l := range streamLeaves {
			if i := slices.Index(l.path, container[len(container)-1]); i >= len(container)-1 && slices.Equal(l.path[i+1-len(container):i+1], container) {
				parts = append(parts, strings.Join(l.path[i+1:], ".")+"="+l.value)
			}
		}
		slices.Sort(parts)
		reaches = append(reaches, pushReach{field: field, value: strings.Join(parts, ";")})
	}
	for _, leaf := range streamLeaves {
		lower := strings.ToLower(strings.TrimSpace(leaf.value))
		switch {
		case leaf.endsWith("hysteriasettings", "masquerade", "type") && (lower == "file" || lower == "proxy"):
			object("hysteria masquerade", "hysteriasettings", "masquerade")
		case leaf.endsWith("masterkeylog") && lower != "" && lower != "none":
			add("masterKeyLog", leaf)
		case leaf.endsWith("xdrivesettings", "service") && (lower == "local" || lower == "template" || lower == "s3"):
			object("xdrive service", "xdrivesettings")
		case leaf.endsWith("echconfiglist") && strings.Contains(lower, "://"):
			add("echConfigList", leaf)
		case slices.Contains(leaf.path, "finalmask") && leaf.endsWith("type") && lower == "realm":
			add("finalmask", leaf)
		case leaf.endsWith("realitysettings", "target") || leaf.endsWith("realitysettings", "dest"):
			add(reachRealityTarget, leaf)
		}
	}
	for _, leaf := range jsonLeaves(inbound.Settings) {
		switch {
		case leaf.endsWith("domainfronting", "ip"):
			if ip, err := netip.ParseAddr(strings.TrimSpace(leaf.value)); err == nil && isBlockedIP(net.IP(ip.AsSlice())) {
				add("domainFronting ip", leaf)
			}
		}
	}
	return reaches
}

// isPublicRelayTarget reports whether a relay target dials a public host, not this one: a
// bare port, a unix socket and a loopback or private host all stay on the machine.
func isPublicRelayTarget(target string) bool {
	target = strings.TrimSpace(target)
	if strings.HasPrefix(target, "/") || strings.HasPrefix(target, "@") {
		return false
	}
	host, _, err := net.SplitHostPort(target)
	if err != nil {
		return false
	}
	return !namesInternalHost(host)
}

// checkPushedRealityTarget refuses a target on this host. Core control ports are refused for
// any host, since a public name may move here later; panel ports only while it leads here.
func checkPushedRealityTarget(target string) error {
	if !isPublicRelayTarget(target) {
		return errors.New("it names this host or its network")
	}
	host, portText, err := net.SplitHostPort(strings.TrimSpace(target))
	if err != nil {
		return err
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		return fmt.Errorf("its port is not a number from 0 to 65535: %w", err)
	}
	control, err := coreControlPorts()
	if err != nil {
		return fmt.Errorf("the core control ports are unreadable: %w: %w", ErrPanelStateUnreadable, err)
	}
	if control.contain(uint16(port)) {
		return errors.New("its port is a control port of this node's core")
	}
	panel, err := panelPorts()
	if err != nil {
		return fmt.Errorf("the panel and subscription ports are unreadable: %w: %w", ErrPanelStateUnreadable, err)
	}
	if !panel.contain(uint16(port)) {
		return nil
	}
	return checkHostIsElsewhere(host)
}

// ErrTargetUnresolved marks a refusal a later push may clear, unlike one about the target itself.
var ErrTargetUnresolved = errors.New("its name does not resolve")

// checkHostIsElsewhere refuses a host that is, or resolves now to, an address of this host or
// its network. It fails closed: an unresolved name could be this host by the time it is dialed.
func checkHostIsElsewhere(host string) error {
	own, err := hostAddrs()
	if err != nil {
		return fmt.Errorf("this host's own addresses are unreadable: %w: %w", ErrPanelStateUnreadable, err)
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if own[addr.Unmap().WithZone("")] {
			return errors.New("it is an address of this host, on its panel or subscription port")
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), relayLookupTimeout)
	defer cancel()
	addrs, err := lookupRelayHost(ctx, "ip", host)
	if err != nil {
		return fmt.Errorf("its port is this node's panel or subscription port and %w: %w", ErrTargetUnresolved, err)
	}
	if len(addrs) == 0 {
		return fmt.Errorf("its port is this node's panel or subscription port and %w", ErrTargetUnresolved)
	}
	for _, addr := range addrs {
		addr = addr.Unmap().WithZone("")
		if own[addr] || isBlockedIP(net.IP(addr.AsSlice())) {
			return fmt.Errorf("its name resolves to %s on this host or its network, on the panel or subscription port", addr)
		}
	}
	return nil
}

// localInterfaceAddrs lists this host's addresses; tests swap it for a fixed answer.
var localInterfaceAddrs = net.InterfaceAddrs

// hostAddrs is every address known to lead to this host: its interfaces', and the public
// ones the status lookup found, which behind NAT no interface carries.
func hostAddrs() (map[netip.Addr]bool, error) {
	interfaces, err := localInterfaceAddrs()
	if err != nil {
		return nil, err
	}
	own := map[netip.Addr]bool{}
	for _, addr := range interfaces {
		if prefix, err := netip.ParsePrefix(addr.String()); err == nil {
			own[prefix.Addr().Unmap()] = true
		}
	}
	if public := panelPublicIPs.Load(); public != nil {
		for _, text := range public {
			if addr, err := netip.ParseAddr(text); err == nil {
				own[addr.Unmap()] = true
			}
		}
	}
	return own, nil
}
