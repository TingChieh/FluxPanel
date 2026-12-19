package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/util/json_util"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// coreRuntime is a local runtime whose core serves what was added to it, except on the
// ports another process holds.
type coreRuntime struct {
	fakeNodeRuntime
	mu      sync.Mutex
	serving map[string]xray.InboundConfig
	held    map[int]bool
	// beforeAdd runs as the core starts taking in an inbound.
	beforeAdd func(tag string)
}

func (c *coreRuntime) AddInbound(_ context.Context, ib *model.Inbound) error {
	if c.beforeAdd != nil {
		c.beforeAdd(ib.Tag)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.held[ib.Port] {
		return fmt.Errorf("listen tcp :%d: address already in use", ib.Port)
	}
	c.serving[ib.Tag] = *ib.GenXrayInboundConfig()
	return nil
}

func (c *coreRuntime) DelInbound(_ context.Context, ib *model.Inbound) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.serving, ib.Tag)
	return nil
}

func (c *coreRuntime) RunningInbounds() []xray.InboundConfig {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]xray.InboundConfig, 0, len(c.serving))
	for _, ib := range c.serving {
		out = append(out, ib)
	}
	return out
}

func useCoreRuntime(t *testing.T, held ...int) *coreRuntime {
	t.Helper()
	core := &coreRuntime{serving: map[string]xray.InboundConfig{}, held: map[int]bool{}}
	for _, port := range held {
		core.held[port] = true
	}
	useTestRuntimeManager(t).SetLocalRuntimeOverride(core)
	return core
}

// servingFallbackDests is what the running core's copy of tag falls back to right now.
func (c *coreRuntime) servingFallbackDests(t *testing.T, tag string) []string {
	t.Helper()
	c.mu.Lock()
	ib, ok := c.serving[tag]
	c.mu.Unlock()
	if !ok {
		t.Fatalf("core does not serve %q", tag)
	}
	return fallbackDests(t, string(ib.Settings))
}

func relayInbound(port int, listen string, fallbacks ...map[string]any) *model.Inbound {
	settings := map[string]any{"clients": []any{}, "decryption": "none"}
	if len(fallbacks) > 0 {
		settings["fallbacks"] = fallbacks
	}
	raw, _ := json.Marshal(settings)
	return &model.Inbound{
		Enable: true, Tag: fmt.Sprintf("relay-%d", port), Port: port, Listen: listen,
		Protocol: model.VLESS, Settings: string(raw), StreamSettings: `{"network":"tcp"}`,
	}
}

func dest(target string) map[string]any { return map[string]any{"dest": target} }

// useRelayResolver answers fallback name lookups from names; any other name does not resolve.
func useRelayResolver(t *testing.T, names map[string]string) {
	t.Helper()
	prev := lookupRelayHost
	lookupRelayHost = func(_ context.Context, _, host string) ([]netip.Addr, error) {
		if addr, ok := names[host]; ok {
			return []netip.Addr{netip.MustParseAddr(addr)}, nil
		}
		return nil, fmt.Errorf("lookup %s: no such host", host)
	}
	t.Cleanup(func() { lookupRelayHost = prev })
}

const testSSSettings = `{"method":"2022-blake3-aes-256-gcm","password":"MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZTE=","clients":[],%s}`

func pushUpdate(t *testing.T, stored *model.Inbound, next *model.Inbound) error {
	t.Helper()
	next.Id, next.Tag = stored.Id, stored.Tag
	_, _, err := (&InboundService{FromNodeSync: true}).UpdateInbound(next)
	return err
}

func fallbackDests(t *testing.T, settings string) []string {
	t.Helper()
	var parsed struct {
		Fallbacks []struct {
			Dest any `json:"dest"`
		} `json:"fallbacks"`
	}
	if err := json.Unmarshal([]byte(settings), &parsed); err != nil {
		t.Fatalf("settings %s: %v", settings, err)
	}
	var dests []string
	for _, fb := range parsed.Fallbacks {
		dests = append(dests, fmt.Sprint(fb.Dest))
	}
	return dests
}

func configFallbackDests(t *testing.T, tag string) []string {
	t.Helper()
	cfg, err := (&XrayService{}).GetXrayConfig()
	if err != nil {
		t.Fatalf("GetXrayConfig: %v", err)
	}
	for _, ib := range cfg.InboundConfigs {
		if ib.Tag == tag {
			return fallbackDests(t, string(ib.Settings))
		}
	}
	t.Fatalf("inbound %q missing from the config", tag)
	return nil
}

// P1-1: a port alone, a disabled or never-served row, another family or address, a control
// port or a unix socket must not let a push reach this host.
func TestPushedListenAndFallbackNeedLocalEvidence(t *testing.T) {
	setupConflictDB(t)
	t.Setenv("XUI_PORT", "44106")
	core := useCoreRuntime(t, 44105)
	useRelayResolver(t, map[string]string{"rebind.example.org": "127.0.0.1", "lan.example.org": "192.168.1.10"})
	push := &InboundService{FromNodeSync: true}
	ss := func(network string) func(*model.Inbound) {
		return func(ib *model.Inbound) {
			ib.Protocol, ib.Settings = model.Shadowsocks, fmt.Sprintf(testSSSettings, network)
		}
	}
	sockopt := func(opts string) func(*model.Inbound) {
		return func(ib *model.Inbound) { ib.StreamSettings = `{"network":"tcp","sockopt":` + opts + `}` }
	}
	for port, shape := range map[int]func(*model.Inbound){
		44100: nil,
		44101: func(ib *model.Inbound) { ib.Enable = false },
		44102: func(ib *model.Inbound) { ib.StreamSettings = `{"network":"kcp"}` },
		44103: func(ib *model.Inbound) {
			ib.Listen, ib.StreamSettings = "::", `{"network":"tcp","sockopt":{"v6only":true}}`
		},
		44104: func(ib *model.Inbound) { ib.StreamSettings = `{"Network":"quic"}` },
		44105: nil, 44106: nil, 2053: nil,
		44107: func(ib *model.Inbound) { ib.StreamSettings = `{"Method":"kcp"}` },
		44108: func(ib *model.Inbound) { ib.StreamSettings = `{"network":"tcp","Method":"kcp"}` },
		44109: ss(`"network":["udp"]`),
		44110: ss(`"Network":"udp"`),
		44111: ss(`"network":"UDP"`),
		44112: ss(`"network":"tcp,udp"`),
	} {
		child := relayInbound(port, "127.0.0.1")
		if shape != nil {
			shape(child)
		}
		if _, _, err := push.AddInbound(child); err != nil {
			t.Fatalf("child %d: %v", port, err)
		}
	}
	// Only a node admin may set raw socket options, and none leaves the address provable.
	admin := &InboundService{}
	for port, shape := range map[int]func(*model.Inbound){
		44120: sockopt(`{"customSockopt":[{"level":"41","opt":"26","value":"1"}]}`),
		44121: sockopt(`{"customSockopt":[{"level":"0","opt":"15","value":"1"}]}`),
		44122: sockopt(`{"customSockopt":[{"level":"0","opt":"19","value":"1"}]}`),
		44123: sockopt(`{"customSockopt":[{"level":"41","opt":"75","value":"1"}]}`),
		44124: sockopt(`{"customSockopt":[{"level":"1","opt":"25","type":"str","value":"lo"}]}`),
		44125: sockopt(`{"interface":"lo"}`),
	} {
		child := relayInbound(port, "127.0.0.1")
		shape(child)
		if _, _, err := admin.AddInbound(child); err != nil {
			t.Fatalf("admin child %d: %v", port, err)
		}
	}
	// A row stored before its Method was folded still runs on the transport the core reads.
	legacy := relayInbound(44113, "127.0.0.1")
	legacy.StreamSettings = `{"network":"tcp","Method":"kcp"}`
	if err := database.GetDB().Create(legacy).Error; err != nil {
		t.Fatal(err)
	}
	if err := core.AddInbound(context.Background(), legacy); err != nil {
		t.Fatal(err)
	}
	base, _, err := push.AddInbound(relayInbound(44200, ""))
	if err != nil {
		t.Fatal(err)
	}

	unixType := dest("127.0.0.1:44100")
	unixType["type"] = "unix"
	cases := map[string]struct {
		listen   string
		stream   string
		fallback map[string]any
		field    string
	}{
		"Method kcp child":            {fallback: dest("127.0.0.1:44107"), field: "fallback dest"},
		"network tcp, Method kcp":     {fallback: dest("127.0.0.1:44108"), field: "fallback dest"},
		"legacy row with Method kcp":  {fallback: dest("127.0.0.1:44113"), field: "fallback dest"},
		"shadowsocks [udp]":           {fallback: dest("127.0.0.1:44109"), field: "fallback dest"},
		"shadowsocks Network udp":     {fallback: dest("127.0.0.1:44110"), field: "fallback dest"},
		"shadowsocks network UDP":     {fallback: dest("127.0.0.1:44111"), field: "fallback dest"},
		"IPV6_V6ONLY child":           {fallback: dest("127.0.0.1:44120"), field: "fallback dest"},
		"IP_FREEBIND child":           {fallback: dest("127.0.0.1:44121"), field: "fallback dest"},
		"IP_TRANSPARENT child":        {fallback: dest("127.0.0.1:44122"), field: "fallback dest"},
		"IPV6_TRANSPARENT child":      {fallback: dest("127.0.0.1:44123"), field: "fallback dest"},
		"SO_BINDTODEVICE child":       {fallback: dest("127.0.0.1:44124"), field: "fallback dest"},
		"interface-bound child":       {fallback: dest("127.0.0.1:44125"), field: "fallback dest"},
		"pushed customSockopt":        {stream: `{"network":"tcp","sockopt":{"customSockopt":[{"level":"0","opt":"15","value":"1"}]}}`, field: "customSockopt"},
		"pushed CustomSockopt":        {stream: `{"network":"tcp","Sockopt":{"CustomSockopt":[{"level":"1","opt":"25","type":"str","value":"lo"}]}}`, field: "customSockopt"},
		"shorthand 127.1":             {fallback: dest("127.1:44100"), field: "fallback dest"},
		"shorthand 127.0.1":           {fallback: dest("127.0.1:44100"), field: "fallback dest"},
		"octal loopback":              {fallback: dest("0177.0.0.1:44100"), field: "fallback dest"},
		"hex loopback":                {fallback: dest("0x7f.0.0.1:44100"), field: "fallback dest"},
		"shorthand metadata":          {fallback: dest("169.254.43518:80"), field: "fallback dest"},
		"name resolving to loopback":  {fallback: dest("rebind.example.org:44100"), field: "fallback dest"},
		"name resolving to the LAN":   {fallback: dest("lan.example.org:443"), field: "fallback dest"},
		"filesystem listen":           {listen: "/run/node.sock", field: "listen"},
		"abstract listen":             {listen: "@abstract", field: "listen"},
		"named listen":                {listen: "localhost", field: "listen"},
		"filesystem fallback":         {fallback: dest("/run/node.sock"), field: "fallback dest"},
		"abstract fallback":           {fallback: dest("@@padded"), field: "fallback dest"},
		"port of a child, other host": {fallback: dest("10.0.0.1:44100"), field: "fallback dest"},
		"metadata on a child port":    {fallback: dest("169.254.169.254:44100"), field: "fallback dest"},
		"other loopback address":      {fallback: dest("127.0.0.2:44100"), field: "fallback dest"},
		"other family":                {fallback: dest("[::1]:44100"), field: "fallback dest"},
		"disabled child":              {fallback: dest("127.0.0.1:44101"), field: "fallback dest"},
		"udp child":                   {fallback: dest("127.0.0.1:44102"), field: "fallback dest"},
		"v6only child over ipv4":      {fallback: dest("127.0.0.1:44103"), field: "fallback dest"},
		"case-folded quic child":      {fallback: dest("127.0.0.1:44104"), field: "fallback dest"},
		"child the core never bound":  {fallback: dest("127.0.0.1:44105"), field: "fallback dest"},
		"XUI_PORT panel":              {fallback: dest("127.0.0.1:44106"), field: "fallback dest"},
		"panel port":                  {fallback: dest("127.0.0.1:2053"), field: "fallback dest"},
		"subscription port":           {fallback: dest("127.0.0.1:2096"), field: "fallback dest"},
		"core API port":               {fallback: dest("127.0.0.1:62789"), field: "fallback dest"},
		"public name on panel port":   {fallback: dest("example.org:2053"), field: "fallback dest"},
		"public name, port zero":      {fallback: dest("example.org:0"), field: "fallback dest"},
		"public name, port too high":  {fallback: dest("example.org:65536"), field: "fallback dest"},
		"localhost name":              {fallback: dest("localhost:44100"), field: "fallback dest"},
		"empty host":                  {fallback: dest(":44100"), field: "fallback dest"},
		"bare port":                   {fallback: dest("44100"), field: "fallback dest"},
		"numeric bare port":           {fallback: map[string]any{"dest": 44100}, field: "fallback dest"},
		"padded port":                 {fallback: dest("127.0.0.1:044100"), field: "fallback dest"},
		"unix type on a tcp address":  {fallback: unixType, field: "fallback type"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			build := func(port int) *model.Inbound {
				ib := relayInbound(port, tc.listen)
				if tc.fallback != nil {
					ib = relayInbound(port, tc.listen, tc.fallback)
				}
				if tc.stream != "" {
					ib.StreamSettings = tc.stream
				}
				return ib
			}
			added, _, err := push.AddInbound(build(44201))
			if err == nil {
				_, _ = push.DelInbound(added.Id)
			}
			if err == nil || !strings.Contains(err.Error(), "may not set "+tc.field) {
				t.Errorf("add: %v", err)
			}
			if err := pushUpdate(t, base, build(44200)); err == nil || !strings.Contains(err.Error(), "may not set "+tc.field) {
				t.Errorf("update: %v", err)
			}
		})
	}

	if err := pushUpdate(t, base, relayInbound(44200, "", dest("127.0.0.1:44200"))); err == nil || !strings.Contains(err.Error(), "fallback dest") {
		t.Errorf("fallback to itself accepted: %v", err)
	}
	// The one target a running child proves passes both ways.
	added, _, err := push.AddInbound(relayInbound(44201, "", dest("127.0.0.1:44100")))
	if err != nil {
		t.Fatalf("add with a proven fallback: %v", err)
	}
	if _, err := push.DelInbound(added.Id); err != nil {
		t.Fatal(err)
	}
	if err := pushUpdate(t, base, relayInbound(44200, "", dest("127.0.0.1:44100"))); err != nil {
		t.Fatalf("update with a proven fallback: %v", err)
	}
	// A Shadowsocks child that also serves tcp proves its address like any other.
	if err := pushUpdate(t, base, relayInbound(44200, "", dest("127.0.0.1:44112"))); err != nil {
		t.Errorf("tcp,udp shadowsocks child refused: %v", err)
	}
}

// P1-1: once its child is disabled, moved, made UDP, expired, depleted or deleted, a pushed
// fallback leaves the running parent at once, the next config, and what a push may restate.
func TestPushedFallbackLastsOnlyWhileItsChildServes(t *testing.T) {
	type change struct {
		apply func(t *testing.T, push *InboundService, child *model.Inbound) (bool, error)
		kept  bool
	}
	edit := func(mutate func(*model.Inbound)) func(*testing.T, *InboundService, *model.Inbound) (bool, error) {
		return func(t *testing.T, push *InboundService, child *model.Inbound) (bool, error) {
			next := relayInbound(child.Port, child.Listen)
			next.Remark = child.Remark
			mutate(next)
			next.Id, next.Tag = child.Id, child.Tag
			_, restart, err := push.UpdateInbound(next)
			return restart, err
		}
	}
	trafficJob := func(column string, value any) func(*testing.T, *InboundService, *model.Inbound) (bool, error) {
		return func(t *testing.T, push *InboundService, child *model.Inbound) (bool, error) {
			if err := database.GetDB().Model(&model.Inbound{}).Where("id = ?", child.Id).
				Updates(map[string]any{column: value, "total": 1, "up": 0}).Error; err != nil {
				t.Fatal(err)
			}
			restart, _, err := push.AddTraffic(nil, nil, nil)
			return restart, err
		}
	}
	for name, tc := range map[string]change{
		"disable":       {apply: edit(func(ib *model.Inbound) { ib.Enable = false })},
		"move":          {apply: edit(func(ib *model.Inbound) { ib.Listen = "127.0.0.3" })},
		"to udp":        {apply: edit(func(ib *model.Inbound) { ib.StreamSettings = `{"network":"kcp"}` })},
		"to Method kcp": {apply: edit(func(ib *model.Inbound) { ib.StreamSettings = `{"network":"tcp","Method":"kcp"}` })},
		"expired":       {apply: trafficJob("expiry_time", time.Now().Add(-time.Minute).UnixMilli())},
		"depleted":      {apply: trafficJob("down", 2)},
		"delete": {apply: func(_ *testing.T, push *InboundService, child *model.Inbound) (bool, error) {
			return push.DelInbound(child.Id)
		}},
		"toggle off": {apply: func(_ *testing.T, _ *InboundService, child *model.Inbound) (bool, error) {
			return (&InboundService{}).SetInboundEnable(child.Id, false)
		}},
		"rename only": {apply: edit(func(ib *model.Inbound) { ib.Remark = "renamed" }), kept: true},
	} {
		t.Run(name, func(t *testing.T) {
			setupConflictDB(t)
			core := useCoreRuntime(t)
			push := &InboundService{FromNodeSync: true}
			child, _, err := push.AddInbound(relayInbound(44310, "127.0.0.2"))
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"127.0.0.2:44310"}
			parent, _, err := push.AddInbound(relayInbound(44311, "", dest(want[0])))
			if err != nil {
				t.Fatal(err)
			}
			if got := core.servingFallbackDests(t, parent.Tag); !slices.Equal(got, want) {
				t.Fatalf("proven fallback missing before the change: %v", got)
			}

			restart, err := tc.apply(t, push, child)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.kept {
				want = nil
			}
			// Waiting for a restart would leave the parent dialing a port nothing owns.
			if restart {
				t.Errorf("restart requested; the running parent must be rebuilt in place")
			}
			if got := core.servingFallbackDests(t, parent.Tag); !slices.Equal(got, want) {
				t.Errorf("running parent falls back to %v, want %v", got, want)
			}
			if got := configFallbackDests(t, parent.Tag); !slices.Equal(got, want) {
				t.Errorf("config fallbacks %v, want %v", got, want)
			}
			stored, err := push.GetInbound(parent.Id)
			if err != nil {
				t.Fatal(err)
			}
			err = pushUpdate(t, stored, relayInbound(44311, "", dest("127.0.0.2:44310")))
			if (err == nil) != tc.kept {
				t.Errorf("push restating the fallback: %v", err)
			}
		})
	}
}

// P1-1: a child toggled off while the core is taking in a parent that proved it must not
// leave that parent falling back to the port the child released.
func TestChildToggledOffDuringItsParentsAddLeavesNoStaleFallback(t *testing.T) {
	setupConflictDB(t)
	core := useCoreRuntime(t)
	push := &InboundService{FromNodeSync: true}
	child, _, err := push.AddInbound(relayInbound(44340, "127.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	toggled := make(chan error, 1)
	core.beforeAdd = func(tag string) {
		if tag != "relay-44341" {
			return
		}
		go func() {
			_, err := (&InboundService{}).SetInboundEnable(child.Id, false)
			toggled <- err
		}()
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			var row model.Inbound
			if database.GetDB().First(&row, child.Id).Error == nil && !row.Enable {
				return
			}
		}
		t.Error("child toggle never committed")
	}
	parent, _, err := push.AddInbound(relayInbound(44341, "", dest("127.0.0.2:44340")))
	if err != nil {
		t.Fatal(err)
	}
	if err := <-toggled; err != nil {
		t.Fatal(err)
	}
	if got := core.servingFallbackDests(t, parent.Tag); len(got) != 0 {
		t.Fatalf("running parent falls back to %v after its child stopped", got)
	}
}

// P1-1: a child that serves again gives its parent back the fallback it proved, at once.
func TestReenabledChildRestoresItsParentsFallback(t *testing.T) {
	setupConflictDB(t)
	core := useCoreRuntime(t)
	push := &InboundService{FromNodeSync: true}
	child, _, err := push.AddInbound(relayInbound(44330, "127.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"127.0.0.2:44330"}
	parent, _, err := push.AddInbound(relayInbound(44331, "", dest(want[0])))
	if err != nil {
		t.Fatal(err)
	}
	for _, enable := range []bool{false, true} {
		restart, err := (&InboundService{}).SetInboundEnable(child.Id, enable)
		if err != nil || restart {
			t.Fatalf("enable=%v: restart=%v err=%v", enable, restart, err)
		}
	}
	if got := core.servingFallbackDests(t, parent.Tag); !slices.Equal(got, want) {
		t.Errorf("running parent falls back to %v, want %v", got, want)
	}
}

// P1-1: what a node admin saved stays pushable; what a push or an older version stored
// without local approval does not, though it keeps running as before.
func TestPushEchoesOnlyLocallyApprovedReaches(t *testing.T) {
	setupConflictDB(t)
	useCoreRuntime(t)
	push := &InboundService{FromNodeSync: true}
	legacy := relayInbound(44320, "@admin", dest("/run/local.sock"))
	if err := database.GetDB().Create(legacy).Error; err != nil {
		t.Fatal(err)
	}
	if got := configFallbackDests(t, legacy.Tag); !slices.Equal(got, []string{"/run/local.sock"}) {
		t.Fatalf("legacy row lost its fallback at runtime: %v", got)
	}
	echo := func() *model.Inbound { return relayInbound(44320, "@admin", dest("/run/local.sock")) }
	if err := pushUpdate(t, legacy, echo()); err == nil || !strings.Contains(err.Error(), "may not set listen") {
		t.Fatalf("unapproved legacy socket echoed: %v", err)
	}
	approve := echo()
	approve.Id, approve.Tag = legacy.Id, legacy.Tag
	if _, _, err := (&InboundService{}).UpdateInbound(approve); err != nil {
		t.Fatalf("node admin save: %v", err)
	}
	if err := pushUpdate(t, legacy, echo()); err != nil {
		t.Fatalf("approved echo: %v", err)
	}
	moved := echo()
	moved.Listen = "@changed"
	if err := pushUpdate(t, legacy, moved); err == nil || !strings.Contains(err.Error(), "may not set listen") {
		t.Errorf("changed socket: %v", err)
	}
	if err := pushUpdate(t, legacy, relayInbound(44320, "@admin", dest("/run/other.sock"))); err == nil ||
		!strings.Contains(err.Error(), "may not set fallback dest") {
		t.Errorf("changed fallback: %v", err)
	}
	// The approval belongs to the row: a new inbound that inherits its id inherits none.
	if _, err := push.DelInbound(legacy.Id); err != nil {
		t.Fatal(err)
	}
	if _, _, err := push.AddInbound(echo()); err == nil || !strings.Contains(err.Error(), "may not set listen") {
		t.Errorf("approval outlived its inbound: %v", err)
	}
}

// P1-1: raw socket options a node admin saved stay pushable as saved, and no further.
func TestPushEchoesOnlyApprovedCustomSockopt(t *testing.T) {
	setupConflictDB(t)
	useCoreRuntime(t)
	withSockopt := func(opts string) *model.Inbound {
		ib := relayInbound(44360, "")
		ib.StreamSettings = `{"network":"tcp","sockopt":{"customSockopt":` + opts + `}}`
		return ib
	}
	const approved = `[{"level":"6","opt":"13","value":"1"}]`
	saved, _, err := (&InboundService{}).AddInbound(withSockopt(approved))
	if err != nil {
		t.Fatalf("node admin save: %v", err)
	}
	if err := pushUpdate(t, saved, withSockopt(approved)); err != nil {
		t.Errorf("approved echo refused: %v", err)
	}
	err = pushUpdate(t, saved, withSockopt(`[{"level":"0","opt":"19","value":"1"}]`))
	if err == nil || !strings.Contains(err.Error(), "may not set customSockopt") {
		t.Errorf("changed customSockopt: %v", err)
	}
}

// P1-1: the loopback egress bridges the config generator adds are control ports too: no
// pushed fallback or REALITY target may name one, whatever host it gives.
func TestPushedTargetsAvoidRuntimeEgressPorts(t *testing.T) {
	setupConflictDB(t)
	core := useCoreRuntime(t)
	useRelayResolver(t, map[string]string{"example.org": "203.0.113.10"})
	for tag, port := range map[string]int{PanelEgressInboundTag: 62790, NodeEgressInboundTag(3): 62801} {
		core.serving[tag] = xray.InboundConfig{Tag: tag, Port: port, Protocol: "socks", Listen: json_util.RawMessage(`"127.0.0.1"`)}
	}
	push := &InboundService{FromNodeSync: true}
	reality := func(target string) *model.Inbound {
		ib := relayInbound(44450, "")
		ib.StreamSettings = `{"network":"tcp","security":"reality","realitySettings":{"target":"` + target + `"}}`
		return ib
	}
	for name, tc := range map[string]struct {
		ib    *model.Inbound
		field string
	}{
		"fallback on the panel egress": {relayInbound(44450, "", dest("example.org:62790")), "fallback dest"},
		"fallback on a node egress":    {relayInbound(44450, "", dest("example.org:62801")), "fallback dest"},
		"REALITY on the panel egress":  {reality("www.example.org:62790"), "REALITY target"},
		"REALITY on the core API":      {reality("www.example.org:62789"), "REALITY target"},
		"REALITY on the subscription":  {reality("www.example.org:2096"), "REALITY target"},
	} {
		added, _, err := push.AddInbound(tc.ib)
		if err == nil {
			_, _ = push.DelInbound(added.Id)
		}
		if err == nil || !strings.Contains(err.Error(), "may not set "+tc.field) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, ib := range map[string]*model.Inbound{
		"public fallback":       relayInbound(44451, "", dest("example.org:443")),
		"public REALITY target": reality("www.example.org:443"),
	} {
		added, _, err := push.AddInbound(ib)
		if err != nil {
			t.Errorf("%s refused: %v", name, err)
			continue
		}
		if _, err := push.DelInbound(added.Id); err != nil {
			t.Fatal(err)
		}
	}
}

// P1-1: every dest a master derives from a child it serves is one the node can prove, and a
// public target needs no proof.
func TestDerivedFallbacksPassTheNodeGuard(t *testing.T) {
	setupConflictDB(t)
	useCoreRuntime(t)
	useRelayResolver(t, map[string]string{"example.org": "203.0.113.10"})
	db := database.GetDB()
	push := &InboundService{FromNodeSync: true}
	for i, tc := range []struct{ listen, stream, want string }{
		{"", `{"network":"tcp"}`, "127.0.0.1"},
		{"0.0.0.0", `{"network":"tcp"}`, "127.0.0.1"},
		{"::", `{"network":"tcp"}`, "127.0.0.1"},
		{"::", `{"network":"tcp","sockopt":{"v6only":true}}`, "[::1]"},
		{"::1", `{"network":"ws"}`, "[::1]"},
		{"127.0.0.2", `{"network":"grpc"}`, "127.0.0.2"},
		{"10.0.0.5", `{"network":"tcp"}`, "10.0.0.5"},
		{"203.0.113.7", `{"network":"tcp"}`, "203.0.113.7"},
	} {
		child := relayInbound(44500+i, tc.listen)
		child.StreamSettings = tc.stream
		if _, _, err := push.AddInbound(child); err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&model.InboundFallback{MasterId: 900 + i, ChildId: child.Id}).Error; err != nil {
			t.Fatal(err)
		}
		rules, err := (&FallbackService{}).BuildFallbacksJSON(db, 900+i)
		if err != nil || len(rules) != 1 {
			t.Fatalf("build: %v %v", rules, err)
		}
		want := fmt.Sprintf("%s:%d", tc.want, child.Port)
		if rules[0]["dest"] != want {
			t.Fatalf("listen %q: derived %q, want %q", tc.listen, rules[0]["dest"], want)
		}
		if _, _, err := push.AddInbound(relayInbound(44600+i, "", rules[0])); err != nil {
			t.Errorf("listen %q: derived %s refused: %v", tc.listen, want, err)
		}
	}
	if _, _, err := push.AddInbound(relayInbound(44700, "", dest("example.org:443"))); err != nil {
		t.Errorf("public fallback refused: %v", err)
	}
}

// P1-1: a reconcile creates a fallback child on the node before the master that needs it.
func TestReconcileNodePushesFallbackChildBeforeMaster(t *testing.T) {
	setupConflictDB(t)
	var mu sync.Mutex
	var pushed []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var result any = []any{}
		if strings.HasSuffix(r.URL.Path, "/inbounds/add") {
			tag := r.FormValue("tag")
			mu.Lock()
			pushed = append(pushed, tag)
			mu.Unlock()
			result = map[string]any{"id": len(pushed), "tag": tag}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "obj": result})
	}))
	defer server.Close()
	n := reconcileTestNode(t, server, "fallback", "all", nil)
	seedInboundConflictNode(t, "master", "", 44801, model.VLESS, `{"network":"tcp","security":"tls"}`, `{"clients":[],"decryption":"none"}`, &n.Id)
	seedInboundConflictNode(t, "child", "", 44802, model.VLESS, `{"network":"tcp"}`, `{"clients":[],"decryption":"none"}`, &n.Id)
	var rows []model.Inbound
	db := database.GetDB()
	if err := db.Order("id").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&model.InboundFallback{MasterId: rows[0].Id, ChildId: rows[1].Id}).Error; err != nil {
		t.Fatal(err)
	}
	if err := (&InboundService{}).ReconcileNode(context.Background(), runtime.NewRemote(n, nil), n); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(pushed, []string{"child", "master"}) {
		t.Fatalf("push order %v", pushed)
	}
}
