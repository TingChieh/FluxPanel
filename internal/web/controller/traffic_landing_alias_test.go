package controller

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/web/entity"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

func postLandingAliases(t *testing.T, engine http.Handler, body string) entity.Msg {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/panel/api/traffic/landingAliases", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST %s: status %d, body %s", body, rec.Code, rec.Body.String())
	}
	var msg entity.Msg
	if err := json.Unmarshal(rec.Body.Bytes(), &msg); err != nil {
		t.Fatalf("POST %s: decode %q: %v", body, rec.Body.String(), err)
	}
	return msg
}

// The save replaces the whole table, so a body that does not carry exactly one table must be
// refused, not read as "no mappings" or as a later key's value: only an explicit [] may clear it.
func TestTrafficController_SaveLandingAliasesRequiresTheTable(t *testing.T) {
	engine := newTrafficControllerTestEngine(t)
	svc := &service.TrafficAnalyticsService{}
	stored := []model.LandingAlias{
		{OutboundTag: "to-relay-exit-a", LandingTag: "to-exit-a", Label: "Exit A"},
		{OutboundTag: "to-relay-exit-b", LandingTag: "to-exit-b"},
	}
	if _, err := svc.SaveLandingAliases(stored); err != nil {
		t.Fatalf("seed aliases: %v", err)
	}
	storedNow := func() []model.LandingAlias {
		t.Helper()
		cfg, err := svc.GetLandingAliases()
		if err != nil {
			t.Fatalf("GetLandingAliases: %v", err)
		}
		return cfg.Aliases
	}

	const missing = "invalid landing alias: aliases must be a JSON array; send [] to clear every mapping"
	const valid = `[{"outboundTag":"to-relay-exit-c","landingTag":"to-exit-c"}]`
	unknown := func(key string) string {
		return `invalid landing alias: unknown field "` + key + `"; the body takes only "aliases"`
	}
	cases := []struct {
		name, body, wantDetail string
	}{
		{"missing field", `{}`, missing},
		{"misspelled field", `{"alias":[]}`, unknown("alias")},
		{"null", `{"aliases":null}`, missing},
		{"wrong type", `{"aliases":"to-relay-exit-a"}`, "cannot unmarshal string into Go value of type []model.LandingAlias"},
		{"later key in another case", `{"aliases":` + valid + `,"Aliases":[]}`, unknown("Aliases")},
		{"null then another case", `{"aliases":null,"Aliases":[]}`, unknown("Aliases")},
		{"upper case only", `{"ALIASES":[]}`, unknown("ALIASES")},
		{"repeated key", `{"aliases":` + valid + `,"aliases":[]}`, `invalid landing alias: "aliases" appears more than once`},
		{"trailing data", `{"aliases":[]} trailing`, "invalid landing alias: unexpected data after the JSON object"},
		{"second object", `{"aliases":[]}{"aliases":[]}`, "invalid landing alias: unexpected data after the JSON object"},
		{"not an object", `[]`, "invalid landing alias: the body must be one JSON object"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := postLandingAliases(t, engine, tc.body)
			if msg.Success || !strings.Contains(msg.Msg, tc.wantDetail) {
				t.Fatalf("POST %s = success %v, msg %q; want failure naming %q", tc.body, msg.Success, msg.Msg, tc.wantDetail)
			}
			if got := storedNow(); !slices.Equal(got, stored) {
				t.Fatalf("POST %s changed the table to %+v, want %+v", tc.body, got, stored)
			}
		})
	}

	if msg := postLandingAliases(t, engine, `{"aliases":[]}`); !msg.Success {
		t.Fatalf("explicit clear failed: %q", msg.Msg)
	}
	if got := storedNow(); len(got) != 0 {
		t.Fatalf("explicit clear left %+v", got)
	}
}
