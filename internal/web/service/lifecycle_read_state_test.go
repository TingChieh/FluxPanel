package service

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

// A master never retries a payload judged invalid, so a settings read that failed must not be one.
func TestRealityTargetCheckSeparatesUnreadableStateFromAVerdict(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	check := func(target string) error {
		return ValidateLifecycleInbound(lc.LifecycleInbound{
			Port: 44490, Protocol: "vless", Tag: "t", Settings: `{"clients":[],"decryption":"none"}`, Sniffing: "{}",
			StreamSettings: `{"network":"tcp","security":"reality","realitySettings":{"target":"` + target + `"}}`,
		})
	}
	if err := check("www.example.com:8443"); err != nil {
		t.Fatalf("a public target was refused: %v", err)
	}
	if err := database.GetDB().Exec("ALTER TABLE settings RENAME TO unreadable").Error; err != nil {
		t.Fatal(err)
	}
	if err := check("www.example.com:8443"); !errors.Is(err, ErrPanelStateUnreadable) {
		t.Fatalf("an unreadable setting became a verdict: %v", err)
	}
	if err := check("127.0.0.1:8443"); err == nil || errors.Is(err, ErrPanelStateUnreadable) {
		t.Fatalf("a target on this host is a verdict whatever is readable: %v", err)
	}
}
