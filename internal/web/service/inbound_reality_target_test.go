package service

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/json_util"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

func realityInbound(port int, target string) *model.Inbound {
	ib := relayInbound(port, "")
	ib.StreamSettings = `{"network":"tcp","security":"reality","realitySettings":{"target":"` + target + `"}}`
	return ib
}

// useHostAddrs gives this host one interface address and one address only NAT knows about.
func useHostAddrs(t *testing.T, onInterface, behindNAT string) {
	t.Helper()
	prevAddrs := localInterfaceAddrs
	localInterfaceAddrs = func() ([]net.Addr, error) {
		return []net.Addr{&net.IPNet{IP: net.ParseIP(onInterface), Mask: net.CIDRMask(24, 32)}}, nil
	}
	prevPublic := panelPublicIPs.Swap(&[2]string{behindNAT, "N/A"})
	t.Cleanup(func() {
		localInterfaceAddrs = prevAddrs
		panelPublicIPs.Store(prevPublic)
	})
}

func saveTestSettings(t *testing.T, settings map[string]string) {
	t.Helper()
	for key, value := range settings {
		if err := (&SettingService{}).saveSetting(key, value); err != nil {
			t.Fatal(err)
		}
	}
}

// A panel or subscription on 443 must not cost a node every ordinary REALITY target, yet a
// target on that port that leads back to this host stays refused, as do core control ports.
func TestPushedRealityTargetOnAPanelPort(t *testing.T) {
	setupConflictDB(t)
	core := useCoreRuntime(t)
	core.serving[PanelEgressInboundTag] = xray.InboundConfig{Tag: PanelEgressInboundTag, Port: 62790, Protocol: "socks", Listen: json_util.RawMessage(`"127.0.0.1"`)}
	t.Setenv("XUI_PORT", "8443")
	saveTestSettings(t, map[string]string{
		"subPort": "443", "webPort": "2083",
		"xrayTemplateConfig": `{"inbounds":[{"tag":"api","port":62789},{"tag":"extra","port":"9443"}],"metrics":{"listen":"127.0.0.1:11111"}}`,
	})
	useHostAddrs(t, "203.0.113.7", "198.51.100.7")
	useRelayResolver(t, map[string]string{
		"www.example.com":       "192.0.2.10",
		"loopback.example.com":  "127.0.0.1",
		"mapped.example.com":    "::ffff:127.0.0.1",
		"interface.example.com": "203.0.113.7",
		"nat.example.com":       "198.51.100.7",
	})
	push := &InboundService{FromNodeSync: true}
	for name, tc := range map[string]struct{ target, why string }{
		"public name on the subscription port": {"www.example.com:443", ""},
		"public name on the panel port":        {"www.example.com:2083", ""},
		"public name on the XUI_PORT panel":    {"www.example.com:8443", ""},
		"public address":                       {"192.0.2.10:443", ""},
		"loopback address":                     {"127.0.0.1:443", "this host or its network"},
		"name of loopback":                     {"loopback.example.com:443", "resolves to 127.0.0.1"},
		"name of mapped loopback":              {"mapped.example.com:443", "resolves to 127.0.0.1"},
		"name of an interface address":         {"interface.example.com:443", "resolves to 203.0.113.7"},
		"name of the address behind NAT":       {"nat.example.com:443", "resolves to 198.51.100.7"},
		"name of this host, panel port":        {"interface.example.com:2083", "resolves to 203.0.113.7"},
		"name of this host, XUI_PORT panel":    {"interface.example.com:8443", "resolves to 203.0.113.7"},
		"interface address":                    {"203.0.113.7:443", "an address of this host"},
		"mapped interface address":             {"[::ffff:203.0.113.7]:443", "an address of this host"},
		"address behind NAT":                   {"198.51.100.7:443", "an address of this host"},
		"unresolvable name":                    {"gone.example.com:443", "no such host"},
		"core API":                             {"www.example.com:62789", "control port"},
		"metrics":                              {"www.example.com:11111", "control port"},
		"template inbound":                     {"www.example.com:9443", "control port"},
		"panel egress":                         {"www.example.com:62790", "control port"},
	} {
		t.Run(name, func(t *testing.T) {
			added, _, err := push.AddInbound(realityInbound(44460, tc.target))
			if err == nil {
				if _, err := push.DelInbound(added.Id); err != nil {
					t.Fatal(err)
				}
			}
			if tc.why == "" {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "may not set REALITY target") || !strings.Contains(err.Error(), tc.why) {
				t.Fatalf("got %v, want a REALITY target refusal saying %q", err, tc.why)
			}
		})
	}
}

// One address of this host among public ones is enough: the core may dial any of them.
func TestPushedRealityTargetWithOneLocalAddressIsRefused(t *testing.T) {
	setupConflictDB(t)
	useCoreRuntime(t)
	saveTestSettings(t, map[string]string{"subPort": "443"})
	prev := lookupRelayHost
	t.Cleanup(func() { lookupRelayHost = prev })
	lookupRelayHost = func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("192.0.2.10"), netip.MustParseAddr("::1")}, nil
	}
	_, _, err := (&InboundService{FromNodeSync: true}).AddInbound(realityInbound(44461, "www.example.com:443"))
	if err == nil || !strings.Contains(err.Error(), "resolves to ::1") {
		t.Fatalf("got %v, want refused for ::1", err)
	}
}

// Without its own address list the node cannot tell a public address from its own.
func TestPushedRealityTargetIsRefusedWhenHostAddressesAreUnreadable(t *testing.T) {
	setupConflictDB(t)
	useCoreRuntime(t)
	saveTestSettings(t, map[string]string{"subPort": "443"})
	useHostAddrs(t, "203.0.113.7", "198.51.100.7")
	localInterfaceAddrs = func() ([]net.Addr, error) { return nil, errors.New("netlink refused") }
	_, _, err := (&InboundService{FromNodeSync: true}).AddInbound(realityInbound(44462, "192.0.2.10:443"))
	if err == nil || !strings.Contains(err.Error(), "netlink refused") {
		t.Fatalf("got %v, want the address list failure", err)
	}
}

// The master echoes stored rows on every sync, so neither a dead resolver nor a target the
// node's admin chose may break it, and only a new target on a panel port costs a lookup.
func TestPushedRealityTargetLookupsOnlyForNewPanelPortTargets(t *testing.T) {
	setupConflictDB(t)
	useCoreRuntime(t)
	saveTestSettings(t, map[string]string{"subPort": "443"})
	var looked []string
	prev := lookupRelayHost
	t.Cleanup(func() { lookupRelayHost = prev })
	lookupRelayHost = func(_ context.Context, _, host string) ([]netip.Addr, error) {
		looked = append(looked, host)
		return nil, errors.New("resolver down")
	}
	for i, target := range []string{"www.example.com:443", "127.0.0.1:443"} {
		stored, _, err := (&InboundService{}).AddInbound(realityInbound(44463+i, target))
		if err != nil {
			t.Fatalf("admin add %s: %v", target, err)
		}
		echo := realityInbound(stored.Port, target)
		echo.Remark = "renamed"
		if err := pushUpdate(t, stored, echo); err != nil {
			t.Errorf("echo of %s: %v", target, err)
		}
		var row model.Inbound
		if err := database.GetDB().First(&row, stored.Id).Error; err != nil || row.Remark != "renamed" {
			t.Errorf("echo of %s stored remark %q (%v)", target, row.Remark, err)
		}
		if err := pushUpdate(t, stored, realityInbound(stored.Port, "other.example.com:8443")); err != nil {
			t.Errorf("target off the panel ports: %v", err)
		}
		if len(looked) != 0 {
			t.Fatalf("looked up %v for an echo or an unrelated port", looked)
		}
	}
	stored, _, err := (&InboundService{}).AddInbound(realityInbound(44470, "www.example.com:443"))
	if err != nil {
		t.Fatal(err)
	}
	if err := pushUpdate(t, stored, realityInbound(44470, "new.example.com:443")); err == nil || !strings.Contains(err.Error(), "resolver down") {
		t.Errorf("new target with a dead resolver: %v", err)
	}
	if len(looked) != 1 || looked[0] != "new.example.com" {
		t.Errorf("looked up %v, want only the new target", looked)
	}
}

// A lifecycle apply has no stored row to echo, so it must pass and fail on the same targets.
func TestLifecycleRealityTargetOnAPanelPort(t *testing.T) {
	setupConflictDB(t)
	useCoreRuntime(t)
	saveTestSettings(t, map[string]string{"subPort": "443"})
	useHostAddrs(t, "203.0.113.7", "198.51.100.7")
	useRelayResolver(t, map[string]string{"www.example.com": "192.0.2.10", "loopback.example.com": "127.0.0.1"})
	for target, want := range map[string]string{
		"www.example.com:443":      "",
		"loopback.example.com:443": "resolves to 127.0.0.1",
		"www.example.com:62789":    "control port",
	} {
		ib := realityInbound(44480, target)
		err := ValidateLifecycleInbound(lifecycle.LifecycleInbound{
			Protocol: string(ib.Protocol), Port: ib.Port, Tag: ib.Tag,
			Settings: ib.Settings, StreamSettings: ib.StreamSettings, Sniffing: "{}",
		})
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%s: got %v, want %q", target, err, want)
		}
	}
}
