package service

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/infra/conf"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// A client attached to two inbounds must carry a different core name on each, so
// Xray's per-user counters split its traffic by inbound and therefore by landing.
func TestGetXrayConfig_NamesEachClientPerInbound(t *testing.T) {
	setupSettingTestDB(t)
	ds := seedScaleDataset(t, 2, 2)
	shared := ds.emails[0]
	var record model.ClientRecord
	if err := database.GetDB().Where("email = ?", shared).First(&record).Error; err != nil {
		t.Fatal(err)
	}
	if err := database.GetDB().Create(&model.ClientInbound{ClientId: record.Id, InboundId: ds.inboundIds[1]}).Error; err != nil {
		t.Fatal(err)
	}

	cfg, err := (&XrayService{}).GetXrayConfig()
	if err != nil {
		t.Fatalf("GetXrayConfig: %v", err)
	}
	for _, tag := range ds.tags {
		var names []string
		for _, ib := range cfg.InboundConfigs {
			if ib.Tag != tag {
				continue
			}
			var settings struct {
				Clients []struct {
					Email string `json:"email"`
				} `json:"clients"`
			}
			if err := json.Unmarshal(ib.Settings, &settings); err != nil {
				t.Fatal(err)
			}
			for _, c := range settings.Clients {
				names = append(names, c.Email)
			}
		}
		if want := xray.InboundIdentity(shared, tag); !slices.Contains(names, want) {
			t.Fatalf("inbound %s emits %q, want the shared client as %q", tag, names, want)
		}
	}
}

type userOnlyContext struct {
	routing.Context
	user string
}

func (c userOnlyContext) GetUser() string { return c.user }

// Template rules that route by user must keep matching once clients reach the core
// under per-inbound names; the check runs the core's own rule parser and matcher.
func TestGetXrayConfig_UserRoutingRulesMatchInboundNames(t *testing.T) {
	setupSettingTestDB(t)
	template := `{"outbounds":[{"protocol":"freedom","tag":"direct"},{"protocol":"freedom","tag":"exit-a"},{"protocol":"blackhole","tag":"blocked"}],
		"routing":{"rules":[
			{"type":"field","inboundTag":["api"],"outboundTag":"api"},
			{"type":"field","user":["kui.plane"],"outboundTag":"exit-a"},
			{"type":"field","user":["regexp:^bob$"],"outboundTag":"exit-a"},
			{"type":"field","user":["regexp:^(carol|dave)$"],"outboundTag":"exit-a"},
			{"type":"field","user":["team"],"outboundTag":"exit-a"},
			{"type":"field","user":["regexp:443"],"outboundTag":"blocked"},
			{"type":"field","user":["regexp:443"],"outboundTag":"exit-a"},
			{"type":"field","user":"alice,bob","outboundTag":"exit-a"},
			{"type":"field","user":["alice","bob"],"outboundTag":"exit-a"}
		]}}`
	if err := (&SettingService{}).saveSetting("xrayTemplateConfig", template); err != nil {
		t.Fatalf("seed template: %v", err)
	}

	cfg, err := (&XrayService{}).GetXrayConfig()
	if err != nil {
		t.Fatalf("GetXrayConfig: %v", err)
	}
	routerConf := new(conf.RouterConfig)
	if err := json.Unmarshal(cfg.RouterConfig, routerConf); err != nil {
		t.Fatalf("decode routing: %v", err)
	}
	built, err := routerConf.Build()
	if err != nil {
		t.Fatalf("xray-core refuses the emitted routing: %v", err)
	}
	var userRules [][]string
	var userRuleExits []string
	for _, rule := range built.GetRule() {
		if len(rule.GetUserEmail()) > 0 {
			userRules = append(userRules, rule.GetUserEmail())
			userRuleExits = append(userRuleExits, rule.GetTag())
		}
	}
	if want := []string{"exit-a", "exit-a", "exit-a", "exit-a", "blocked", "exit-a", "exit-a", "exit-a"}; !slices.Equal(userRuleExits, want) {
		t.Fatalf("emitted user rules %q to %q, want exits %q", userRules, userRuleExits, want)
	}

	cases := []struct {
		rule  int
		user  string
		match bool
	}{
		{0, "kui.plane/in-443-tcp", true},
		{0, "kui.plane", true},
		{0, "kuixplane/in-443-tcp", false},
		{0, "kui.plane2/in-443-tcp", false},
		{1, "bob/inbound-20001", true},
		{1, "bobby/inbound-20001", false},
		{2, "dave/inbound-20002", true},
		{2, "carolyn/inbound-20002", false},
		{3, "team/inbound-1", true},
		{3, "team/inbound-1/inbound-1", false},
		// A hit only on the added "/inbound-443" must not block or reroute the user.
		{4, "alice/inbound-443", false},
		{4, "bob443/inbound-1", true},
		{5, "alice/inbound-443", false},
		{5, "bob443/inbound-1", true},
		// The core splits a string user list on ","; each name must match as in the array form.
		{6, "alice/inbound-1", true},
		{6, "bob/inbound-1", true},
		{6, "bob", true},
		{6, "alice,bob/inbound-1", false},
		{6, "zed/alice", false},
		{7, "alice/inbound-1", true},
		{7, "bob/inbound-1", true},
		{7, "bob", true},
		{7, "alice,bob/inbound-1", false},
		{7, "zed/alice", false},
	}
	for _, tc := range cases {
		got := router.NewUserMatcher(userRules[tc.rule]).Apply(userOnlyContext{user: tc.user})
		if got != tc.match {
			t.Errorf("rule %q on %q matched = %v, want %v", userRules[tc.rule], tc.user, got, tc.match)
		}
	}
}

// A user rule that cannot be rewritten exactly must stop the config and the template save,
// naming the entry: as written it would hit "email/tag" suffixes, dropped it would match nobody.
func TestUserRuleThatCannotBeRewrittenRefusesTheConfig(t *testing.T) {
	setupSettingTestDB(t)
	const entry = `regexp:(?:e$|a){2,1000}`
	template := `{"outbounds":[{"protocol":"freedom","tag":"direct"},{"protocol":"blackhole","tag":"blocked"}],
		"routing":{"rules":[{"type":"field","user":["alice",` + strconv.Quote(entry) + `],"outboundTag":"blocked"}]}}`

	if err := (&XraySettingService{}).SaveXraySetting(template); err == nil || !strings.Contains(err.Error(), entry) {
		t.Fatalf("SaveXraySetting = %v, want an error naming %s", err, entry)
	}
	if err := (&SettingService{}).saveSetting("xrayTemplateConfig", template); err != nil {
		t.Fatalf("seed template: %v", err)
	}
	// The watchdog regenerates the config every few seconds; the refusal must not be recomputed.
	for range 2 {
		started := time.Now()
		if cfg, err := (&XrayService{}).GetXrayConfig(); err == nil || !strings.Contains(err.Error(), entry) {
			t.Fatalf("GetXrayConfig = %v, %v; want an error naming %s", cfg != nil, err, entry)
		}
		if took := time.Since(started); took > time.Second {
			t.Fatalf("GetXrayConfig took %v, want the cached refusal", took)
		}
	}
}

// A user rule the panel has not rewritten yet can take seconds; the restart must do that work
// before taking the global lock that every Xray operation waits on.
func TestRestartXrayRewritesUserRulesOutsideTheGlobalLock(t *testing.T) {
	setupSettingTestDB(t)
	const entry = `regexp:(?:f$|b){2,1000}`
	template := `{"outbounds":[{"protocol":"freedom","tag":"direct"}],
		"routing":{"rules":[{"type":"field","user":[` + strconv.Quote(entry) + `],"outboundTag":"direct"}]}}`
	if err := (&SettingService{}).saveSetting("xrayTemplateConfig", template); err != nil {
		t.Fatalf("seed template: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- (&XrayService{}).RestartXray(true) }()
	select {
	case err := <-done:
		t.Fatalf("RestartXray returned %v before the lock could be probed", err)
	case <-time.After(500 * time.Millisecond):
	}
	if !lock.TryLock() {
		t.Error("the global Xray lock is held while the user rules are rewritten")
	} else {
		lock.Unlock()
	}
	if err := <-done; err == nil || !strings.Contains(err.Error(), entry) {
		t.Fatalf("RestartXray = %v, want the refusal naming %s", err, entry)
	}
}
