package model

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/xray"
)

// The live AddInbound path and the full config both build through
// GenXrayInboundConfig; each must name clients per inbound, or a hot re-add
// brings the core back with names the hot user ops and the stats decoder miss.
func TestGenXrayInboundConfigNamesClientsPerInbound(t *testing.T) {
	cases := []struct {
		name     string
		protocol Protocol
		settings string
		key      string
	}{
		{"vless clients", VLESS, `{"clients":[{"email":"alice","id":"a3482e88-686a-4a58-8126-99c9df64b7bf"},{"email":"bob","id":"b3482e88-686a-4a58-8126-99c9df64b7bf"}],"decryption":"none"}`, "clients"},
		{"wireguard peers", WireGuard, `{"clients":[{"email":"alice","publicKey":"pk1","allowedIPs":["10.0.0.2/32"]},{"email":"bob","publicKey":"pk2","allowedIPs":["10.0.0.3/32"]}],"secretKey":"sk"}`, "peers"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ib := &Inbound{Tag: "inbound-20001", Protocol: tc.protocol, Port: 20001, Settings: tc.settings}
			raw := map[string]json.RawMessage{}
			if err := json.Unmarshal(ib.GenXrayInboundConfig().Settings, &raw); err != nil {
				t.Fatal(err)
			}
			var entries []struct {
				Email string `json:"email"`
			}
			if err := json.Unmarshal(raw[tc.key], &entries); err != nil {
				t.Fatalf("decode %s: %v", tc.key, err)
			}
			var names []string
			for _, e := range entries {
				names = append(names, e.Email)
			}
			want := []string{xray.InboundIdentity("alice", ib.Tag), xray.InboundIdentity("bob", ib.Tag)}
			if !slices.Equal(names, want) {
				t.Fatalf("%s emails = %q, want %q", tc.key, names, want)
			}
		})
	}
}
