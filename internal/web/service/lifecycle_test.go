package service

import (
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/lifecycle"
)

func TestLifecycleApplyCannotInheritLocalReach(t *testing.T) {
	setupConflictDB(t)
	b := lifecycle.LifecycleInbound{Protocol: "vless", Port: 44100, Tag: "t", Settings: `{"clients":[]}`, StreamSettings: "{}", Sniffing: "{}"}
	for _, tc := range []struct{ listen, stream, want string }{
		{"", "{}", ""},
		{"@socket", "{}", "may not set listen"},
		{"", `{"masterKeyLog":"key.log"}`, "may not set masterKeyLog"},
		{"env:PORT", "{}", "environment variables"},
	} {
		b.Listen, b.StreamSettings = tc.listen, tc.stream
		err := ValidateLifecycleInbound(b)
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("listen=%q stream=%s got %v, want %q", tc.listen, tc.stream, err, tc.want)
		}
	}
}
