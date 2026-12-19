package controller

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
)

// The lists must survive the body bind; lost, a new master's stops are misread on the node.
func TestInboundUpdateReadsRenewalHolds(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name   string
		master bool
		form   url.Values
		want   map[string]bool
		auto   map[string]bool
	}{
		{"new master", true, url.Values{"remark": {"r"}, runtime.RenewalHoldsField: {`["held"]`}, runtime.RenewalAutoStopsField: {`["spent"]`}}, map[string]bool{"held": true}, map[string]bool{"spent": true}},
		{"new master, none listed", true, url.Values{"remark": {"r"}, runtime.RenewalHoldsField: {`[]`}, runtime.RenewalAutoStopsField: {`[]`}}, map[string]bool{}, map[string]bool{}},
		{"old master", true, url.Values{"remark": {"r"}}, nil, nil},
		{"malformed holds", true, url.Values{runtime.RenewalHoldsField: {"invalid"}}, nil, nil},
		{"operator request", false, url.Values{"remark": {"r"}, runtime.RenewalHoldsField: {`["held"]`}, runtime.RenewalAutoStopsField: {`["spent"]`}}, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			tc.form.Set(runtime.RenewalBlockedField, `["capped"]`)
			c.Request = httptest.NewRequest(http.MethodPost, "/panel/api/inbounds/update/1", strings.NewReader(tc.form.Encode()))
			c.Request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			if tc.master {
				c.Request.Header.Set(wirecodec.MasterPushHeader, "1")
			}
			var ib model.Inbound
			if err := c.ShouldBind(&ib); err != nil {
				t.Fatal(err)
			}
			svc := (&InboundController{}).inboundServiceFor(c)
			if got := svc.MasterRenewalHolds; (got == nil) != (tc.want == nil) || len(got) != len(tc.want) || got["held"] != tc.want["held"] {
				t.Fatalf("holds=%v want %v", got, tc.want)
			}
			if got := svc.MasterAutoStops; (got == nil) != (tc.auto == nil) || len(got) != len(tc.auto) || got["spent"] != tc.auto["spent"] {
				t.Fatalf("auto stops=%v want %v", got, tc.auto)
			}
			if got := svc.MasterRenewalBlocks; got["capped"] != (tc.want != nil) {
				t.Fatalf("renewal blocks=%v, master=%v holds=%v", got, tc.master, tc.want)
			}
		})
	}
}
