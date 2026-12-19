package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database/model"
)

// P3-3: a TLS mode no save path writes (a restored or hand-edited row) must not fall back to
// skipping verification, and the node list must say which value is wrong.
func TestProbeRefusesAndNamesAnUnknownStoredTlsMode(t *testing.T) {
	var reached atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Add(1)
		_, _ = w.Write([]byte(`{"success":true,"obj":{}}`))
	}))
	defer srv.Close()
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}
	n := &model.Node{
		Id: 7, Name: "restored", Scheme: "https", Address: u.Hostname(), Port: port,
		BasePath: "/", Enable: true, AllowPrivateAddress: true, TlsVerifyMode: "insecure",
	}
	patch, err := (&NodeService{}).Probe(context.Background(), n)
	if err == nil || !strings.Contains(patch.LastError, `invalid tlsVerifyMode "insecure"`) {
		t.Fatalf("Probe = %v, LastError %q; want the stored mode named", err, patch.LastError)
	}
	if reached.Load() != 0 {
		t.Fatal("probe reached the node without verifying its certificate")
	}
}
