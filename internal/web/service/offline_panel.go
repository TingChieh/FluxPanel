package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"github.com/xtls/xray-core/infra/conf"
)

// ValidateOfflinePanel uses runtime defaults and transport rules without binding ports or running traffic maintenance.
func ValidateOfflinePanel(settings map[string]string, local []model.Inbound) error {
	if err := checkForwardingPolicy(settings); err != nil {
		return err
	}
	listeners := offlineListeners{byPort: make(map[int][]offlineListener)}
	sub, err := strconv.ParseBool(effectiveSettingValue("subEnable", settings["subEnable"]))
	if err != nil {
		return errors.New("invalid subEnable")
	}
	for _, prefix := range []string{"web", "sub"} {
		if prefix == "sub" && !sub {
			continue
		}
		key := prefix + "Port"
		port, err := strconv.Atoi(effectiveSettingValue(key, settings[key]))
		if err != nil {
			return fmt.Errorf("invalid %s", key)
		}
		if err = listeners.add(prefix, port, bindAddr{listen: settings[prefix+"Listen"]}, transportTCP); err != nil {
			return err
		}
	}
	template, ok := settings["xrayTemplateConfig"]
	if !ok {
		template = defaultValueMap["xrayTemplateConfig"]
	}
	if err = listeners.checkTemplate(template); err != nil {
		return fmt.Errorf("Xray template: %w", err)
	}
	for i := range local {
		if err = listeners.inbound("local inbound", &local[i]); err != nil {
			return err
		}
	}
	return nil
}

func checkForwardingPolicy(settings map[string]string) error {
	if raw, ok := settings[auditCursorSettingKey]; ok {
		var cur auditCursor
		if json.Unmarshal([]byte(raw), &cur) != nil || cur.Offset < 0 || cur.Path == "" {
			return errors.New("invalid access audit cursor")
		}
	}
	if raw, ok := settings[auditConfigSettingKey]; ok {
		cfg := storedAuditConfig{AuditConfig: DefaultAuditConfig()}
		if strings.TrimSpace(raw) == "null" || json.Unmarshal([]byte(raw), &cfg) != nil || validateAuditConfig(cfg.AuditConfig) != nil {
			return errors.New("invalid access audit configuration")
		}
	}
	if entity.CheckNetipAddrOrPrefixList(settings["ipLimitAllowlist"], "invalid address") != nil {
		return errors.New("invalid IP limit allowlist")
	}
	return nil
}

type offlineListener struct {
	label      string
	addr       bindAddr
	transports transportBits
}

type offlineListeners struct {
	byPort map[int][]offlineListener
}

func (l offlineListeners) add(label string, port int, addr bindAddr, bits transportBits) error {
	if port < 1 || port > 65535 {
		return fmt.Errorf("invalid %s port", label)
	}
	if ip := net.ParseIP(addr.listen); ip != nil {
		addr.listen = ip.String()
	} else if addr.listen != "" {
		// A hostname cannot be resolved reliably on the offline migration host.
		addr.listen = ""
	}
	for _, other := range l.byPort[port] {
		if bits&other.transports != 0 && listenOverlaps(addr, other.addr) {
			return fmt.Errorf("%s port conflicts with %s on %d", label, other.label, port)
		}
	}
	l.byPort[port] = append(l.byPort[port], offlineListener{label, addr, bits})
	return nil
}

func (l offlineListeners) inbound(label string, ib *model.Inbound) error {
	if ib.Port == 0 && (strings.HasPrefix(ib.Listen, "/") || strings.HasPrefix(ib.Listen, "@")) {
		return nil
	}
	return l.add(label, ib.Port, inboundBindAddr(ib), inboundTransports(ib.Protocol, ib.StreamSettings, ib.Settings))
}

func (l offlineListeners) checkTemplate(raw string) error {
	// Parse both schemas without building handlers: even the default outbound needs geoip.dat at build time.
	data := []byte(raw)
	var cfg *xray.Config
	var core conf.Config
	if json.Unmarshal(data, &cfg) != nil || cfg == nil || json.Unmarshal(data, &core) != nil {
		return errors.New("invalid configuration")
	}
	if checkTemplateLuaScripts(cfg) != nil || checkTemplateGeodata(cfg.Geodata) != nil {
		return errors.New("invalid routing, DNS or geodata configuration")
	}
	if _, err := matchUserRulesOnInboundIdentities(stripDisabledRules(cfg.RouterConfig)); err != nil {
		return errors.New("invalid routing rules")
	}
	if core.RouterConfig != nil {
		for _, rule := range core.RouterConfig.RuleList {
			if !strings.HasPrefix(strings.TrimSpace(string(rule)), "{") {
				return errors.New("invalid routing rule")
			}
		}
	}
	for _, out := range core.OutboundConfigs {
		if out.Protocol == "" {
			return errors.New("missing outbound protocol")
		}
	}
	for _, in := range cfg.InboundConfigs {
		var listen string
		if len(in.Listen) > 0 && json.Unmarshal(in.Listen, &listen) != nil {
			return errors.New("invalid inbound listen address")
		}
		if in.Protocol == "" {
			return errors.New("missing inbound protocol")
		}
		if in.Protocol == "tun" {
			continue
		}
		ib := model.Inbound{Port: in.Port, Listen: listen, Protocol: model.Protocol(in.Protocol), Settings: string(in.Settings), StreamSettings: string(in.StreamSettings)}
		if err := l.inbound("template inbound", &ib); err != nil {
			return err
		}
	}
	if core.Metrics != nil {
		if err := l.endpoint("metrics", core.Metrics.Listen); err != nil {
			return err
		}
	}
	if core.API != nil {
		return l.endpoint("API", core.API.Listen)
	}
	return nil
}

func (l offlineListeners) endpoint(label, listen string) error {
	if listen == "" {
		return nil
	}
	host, p, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("invalid %s listener", label)
	}
	port, err := strconv.Atoi(p)
	if err != nil {
		return fmt.Errorf("invalid %s port", label)
	}
	return l.add(label, port, bindAddr{listen: host}, transportTCP)
}
