package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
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
}

func (c *coreRuntime) AddInbound(_ context.Context, ib *model.Inbound) error {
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

func useCoreRuntime(t *testing.T, held ...int) {
	t.Helper()
	core := &coreRuntime{serving: map[string]xray.InboundConfig{}, held: map[int]bool{}}
	for _, port := range held {
		core.held[port] = true
	}
	useTestRuntimeManager(t).SetLocalRuntimeOverride(core)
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
	useCoreRuntime(t, 44105)
	push := &InboundService{FromNodeSync: true}
	for _, port := range []int{44100, 44101, 44102, 44103, 44104, 44105, 44106, 2053} {
		child := relayInbound(port, "127.0.0.1")
		switch port {
		case 44101:
			child.Enable = false
		case 44102:
			child.StreamSettings = `{"network":"kcp"}`
		case 44103:
			child.Listen, child.StreamSettings = "::", `{"network":"tcp","sockopt":{"v6only":true}}`
		case 44104:
			child.StreamSettings = `{"Network":"quic"}`
		}
		if _, _, err := push.AddInbound(child); err != nil {
			t.Fatalf("child %d: %v", port, err)
		}
	}
	base, _, err := push.AddInbound(relayInbound(44200, ""))
	if err != nil {
		t.Fatal(err)
	}

	unixType := dest("127.0.0.1:44100")
	unixType["type"] = "unix"
	cases := map[string]struct {
		listen   string
		fallback map[string]any
		field    string
	}{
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
				if tc.fallback != nil {
					return relayInbound(port, tc.listen, tc.fallback)
				}
				return relayInbound(port, tc.listen)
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
}

// P1-1: once its child is disabled, moved, made UDP or deleted, a pushed fallback leaves both
// the running inbound and the next config, and a push can no longer restate it.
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
	for name, tc := range map[string]change{
		"disable": {apply: edit(func(ib *model.Inbound) { ib.Enable = false })},
		"move":    {apply: edit(func(ib *model.Inbound) { ib.Listen = "127.0.0.3" })},
		"to udp":  {apply: edit(func(ib *model.Inbound) { ib.StreamSettings = `{"network":"kcp"}` })},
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
			useCoreRuntime(t)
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
			if got := configFallbackDests(t, parent.Tag); !slices.Equal(got, want) {
				t.Fatalf("proven fallback missing before the change: %v", got)
			}

			restart, err := tc.apply(t, push, child)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.kept {
				want = nil
			}
			if restart == tc.kept {
				t.Errorf("restart requested = %v, the running parent would keep %v", restart, want)
			}
			stored, err := push.GetInbound(parent.Id)
			if err != nil {
				t.Fatal(err)
			}
			running, err := push.buildInboundForLocalRuntime(database.GetDB(), stored)
			if err != nil {
				t.Fatal(err)
			}
			if got := fallbackDests(t, running.Settings); !slices.Equal(got, want) {
				t.Errorf("runtime fallbacks %v, want %v", got, want)
			}
			if got := configFallbackDests(t, parent.Tag); !slices.Equal(got, want) {
				t.Errorf("config fallbacks %v, want %v", got, want)
			}
			err = pushUpdate(t, stored, relayInbound(44311, "", dest("127.0.0.2:44310")))
			if (err == nil) != tc.kept {
				t.Errorf("push restating the fallback: %v", err)
			}
		})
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

// P1-1: every dest a master derives from a child it serves is one the node can prove, and a
// public target needs no proof.
func TestDerivedFallbacksPassTheNodeGuard(t *testing.T) {
	setupConflictDB(t)
	useCoreRuntime(t)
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
