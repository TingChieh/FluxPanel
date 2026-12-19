package sub

import (
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/util/crypto"
)

func TestSubscriptionTLSProtectsFormatsAndAssets(t *testing.T) {
	initSubDB(t)
	seedInfoEndpointSub(t, "secure-sub", "secure@example.com")
	oldFS, oldMode := distFS, gin.Mode()
	oldWriter, oldError := gin.DefaultWriter, gin.DefaultErrorWriter
	SetDistFS(fstest.MapFS{"dist/subpage.html": testDistFS["dist/subpage.html"], "dist/assets/app.js": {Data: []byte("void 0")}})
	t.Cleanup(func() {
		SetDistFS(oldFS)
		gin.SetMode(oldMode)
		gin.DefaultWriter, gin.DefaultErrorWriter = oldWriter, oldError
	})
	cert, err := crypto.GenerateNodeCA("test")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for key, val := range map[string][]byte{"subCertFile": cert.CertPEM, "subKeyFile": cert.KeyPEM} {
		if err := os.WriteFile(filepath.Join(dir, key), val, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	db := database.GetDB()
	for key, value := range map[string]string{"subCertFile": filepath.Join(dir, "subCertFile"), "subKeyFile": filepath.Join(dir, "subKeyFile"), "subListen": "127.0.0.1", "subPort": "0", "subPath": "/sub/", "subJsonPath": "/json/", "subClashPath": "/clash/", "subJsonEnable": "true", "subClashEnable": "true"} {
		if err := db.Where("key = ?", key).Delete(&model.Setting{}).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&model.Setting{Key: key, Value: value}).Error; err != nil {
			t.Fatal(err)
		}
	}
	s := NewServer()
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	for _, path := range []string{"/sub/secure-sub", "/sub/secure-sub?html=1", "/json/secure-sub", "/clash/secure-sub", "/mihomo/secure-sub", "/assets/app.js", "/sub/assets/app.js", "/sub/secure-sub/assets/app.js", "/missing"} {
		resp, err := client.Get("https://" + s.listener.Addr().String() + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		want := http.StatusOK
		if path == "/missing" {
			want = http.StatusNotFound
		}
		if resp.StatusCode != want || resp.TLS == nil || resp.Header.Get("X-Content-Type-Options") != "nosniff" || resp.Header.Get("Referrer-Policy") != "no-referrer" {
			t.Errorf("%s: status %d, nosniff=%q referrer=%q", path, resp.StatusCode, resp.Header.Get("X-Content-Type-Options"), resp.Header.Get("Referrer-Policy"))
		}
	}

	// Connections that never start a TLS handshake still take a slot, and only the budget's.
	client.CloseIdleConnections()
	addr := s.listener.Addr().String()
	idle := make([]net.Conn, 0, maxSubConns)
	defer func() {
		for _, c := range idle {
			_ = c.Close()
		}
	}()
	for range maxSubConns {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		idle = append(idle, c)
	}
	extra, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	_ = extra.SetReadDeadline(time.Now().Add(2 * time.Second))
	if n, err := extra.Read(make([]byte, 1)); n != 0 || err == nil || isTimeout(err) {
		t.Fatalf("connection past the budget stayed open: n=%d err=%v", n, err)
	}
	_ = extra.Close()
	_ = idle[0].Close()
	idle = idle[1:]
	var resp *http.Response
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if resp, err = client.Get("https://" + addr + "/sub/secure-sub"); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatalf("closing a connection did not free its slot: %v", err)
	}
	resp.Body.Close()
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

type subPeer struct {
	net.Conn
	ip     string
	closed bool
}

func (c *subPeer) RemoteAddr() net.Addr { return &net.TCPAddr{IP: net.ParseIP(c.ip), Port: 4321} }
func (c *subPeer) Close() error         { c.closed = true; return nil }

type subPeers struct {
	net.Listener
	next net.Conn
}

func (l *subPeers) Accept() (net.Conn, error) {
	if l.next == nil {
		return nil, net.ErrClosed
	}
	c := l.next
	l.next = nil
	return c, nil
}

func TestSubscriptionAdmissionReservesSlotsAndReleasesOnClose(t *testing.T) {
	peers := &subPeers{}
	l := limitSubscriptionListener(peers)
	accept := func(ip string, want bool) net.Conn {
		t.Helper()
		c := &subPeer{ip: ip}
		peers.next = c
		got, err := l.Accept()
		if (got != nil) != want || c.closed == want || (want && err != nil) {
			t.Fatalf("source %s accepted=%t closed=%t err=%v", ip, got != nil, c.closed, err)
		}
		return got
	}
	first := accept("2001:db8::1", true)
	for i := 1; i < 64; i++ {
		accept("2001:db8::2", true)
	}
	accept("2001:db8::3", false)
	for i := 64; i < 256; i++ {
		accept("127.0.0.1", true)
	}
	accept("::1", false)
	first.Close()
	first.Close()
	accept("2001:db8::3", true)
	accept("192.0.2.1", false)
}
