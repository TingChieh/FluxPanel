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

// The held list must survive the body bind; lost, every new-master stop is read as an old one.
func TestInboundUpdateReadsRenewalHolds(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name   string
		master bool
		form   url.Values
		want   map[string]bool
	}{
		{"new master", true, url.Values{"remark": {"r"}, runtime.RenewalHoldsField: {`["held"]`}}, map[string]bool{"held": true}},
		{"new master, none held", true, url.Values{"remark": {"r"}, runtime.RenewalHoldsField: {`[]`}}, map[string]bool{}},
		{"old master", true, url.Values{"remark": {"r"}}, nil},
		{"operator request", false, url.Values{"remark": {"r"}, runtime.RenewalHoldsField: {`["held"]`}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/panel/api/inbounds/update/1", strings.NewReader(tc.form.Encode()))
			c.Request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			if tc.master {
				c.Request.Header.Set(wirecodec.MasterPushHeader, "1")
			}
			var ib model.Inbound
			if err := c.ShouldBind(&ib); err != nil {
				t.Fatal(err)
			}
			got := (&InboundController{}).inboundServiceFor(c).MasterRenewalHolds
			if (got == nil) != (tc.want == nil) || len(got) != len(tc.want) || got["held"] != tc.want["held"] {
				t.Fatalf("holds=%v want %v", got, tc.want)
			}
		})
	}
}
