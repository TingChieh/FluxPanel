package service

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
)

// wireReply is what reached the master, after a test had its way with it.
type wireReply struct {
	status int
	body   string
}

// wireRemote puts the real HTTPS client between the dispatcher and the node, so
// a test can damage the n-th answer to one method after the node acted on it.
func wireRemote(t *testing.T, r *storeRPC, damage func(method string, n int, answer *wireReply)) runtime.LifecycleRPC {
	t.Helper()
	calls := map[string]int{}
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/panel/api/server/status" {
			w.Header().Set(wirecodec.CapsHeader, lc.Capability)
			_, _ = w.Write([]byte(`{"success":true}`))
			return
		}
		method := strings.TrimPrefix(req.URL.Path, "/panel/api/node/lifecycle/v1/")
		raw, err := io.ReadAll(req.Body)
		if err != nil {
			t.Error(err)
		}
		var out any
		switch method {
		case "apply":
			var a lc.LifecycleApply
			if err = lc.Decode(raw, &a); err == nil {
				out, err = r.LifecycleApply(req.Context(), a)
			}
		case "lease":
			var l lc.LifecycleLease
			if err = lc.Decode(raw, &l); err == nil {
				out, err = r.LifecycleLease(req.Context(), l)
			}
		case "snapshot":
			p := lc.LifecyclePeer{V: 1, AuthorityID: req.Header.Get("X-Lifecycle-Authority"), Epoch: req.Header.Get("X-Lifecycle-Epoch"), TargetID: req.Header.Get("X-Lifecycle-Target"), BootID: req.Header.Get("X-Lifecycle-Boot")}
			out, err = r.LifecycleSnapshot(req.Context(), p, req.URL.Query().Get("next"))
		}
		answer := wireReply{status: http.StatusOK}
		switch {
		case errors.Is(err, lc.ErrRefused):
			answer.status = http.StatusForbidden
		case errors.Is(err, lc.ErrConflict):
			answer.status = http.StatusConflict
		case errors.Is(err, lc.ErrInvalid):
			answer.status = http.StatusUnprocessableEntity
		case err != nil:
			answer.status = http.StatusServiceUnavailable
		default:
			body, err := json.Marshal(out)
			if err != nil {
				t.Error(err)
			}
			answer.body = string(body)
			if s, ok := out.(lc.LifecycleSnapshot); ok && method == "apply" && s.Applied[0].Runtime == "pending" {
				answer.status = http.StatusAccepted
			}
		}
		calls[method]++
		damage(method, calls[method], &answer)
		w.WriteHeader(answer.status)
		_, _ = w.Write([]byte(answer.body))
	}))
	t.Cleanup(s.Close)
	u, err := url.Parse(s.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}
	return runtime.NewRemote(&model.Node{Id: 7, Address: u.Hostname(), Port: port, Scheme: "https", TlsVerifyMode: "pin", PinnedCertSha256: wirecodec.Sha256Hex(s.Certificate().Raw), AllowPrivateAddress: true, ApiToken: "token", Enable: true}, nil)
}

// One settled inbound with three clients shares the peer with a new one. Only an
// explicit status may stop either; anything else must heal by itself.
func TestDispatchOnlyExplicitVerdictsAreFinal(t *testing.T) {
	const (
		heals = iota
		parks
		blocks
	)
	answer := func(method string, status int, body string) func(string, int, *wireReply) {
		return func(got string, n int, a *wireReply) {
			if got == method && n <= 2 {
				*a = wireReply{status, body}
			}
		}
	}
	for _, tc := range []struct {
		name   string
		damage func(string, int, *wireReply)
		want   int
	}{
		{"malformed apply reply", answer("apply", 200, "{}"), heals},
		{"malformed lease reply", answer("lease", 200, "{}"), heals},
		{"malformed snapshot reply", answer("snapshot", 200, "{}"), heals},
		{"lease reply of another epoch", func(method string, n int, a *wireReply) {
			if method == "lease" && n <= 2 {
				a.body = strings.Replace(a.body, `"epoch":"4"`, `"epoch":"3"`, 1)
			}
		}, heals},
		{"apply conflict without a body", answer("apply", 409, ""), heals},
		{"malformed readback after a conflict", func(method string, n int, a *wireReply) {
			answer("apply", 409, "")(method, n, a)
			if method == "snapshot" && n == 2 {
				a.body = "{}"
			}
		}, heals},
		{"invalid snapshot request", answer("snapshot", 422, ""), heals},
		{"invalid payload", answer("apply", 422, ""), parks},
		{"refused apply", answer("apply", 403, ""), blocks},
		{"refused lease", answer("lease", 403, ""), blocks},
		{"refused snapshot", answer("snapshot", 501, ""), blocks},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, r, _ := dispatchFixture(t)
			settleClients(t, d, r, map[string][]string{"i9": {"c1", "c2", "c3"}})
			if err := d.PublishDesired(desiredInbound(t, "i1", "1", "c4")); err != nil {
				t.Fatal(err)
			}
			r.confirm = true
			rpc := wireRemote(t, r, tc.damage)
			for range 6 {
				// A damaged answer is reported, never hidden; its effect is what counts.
				_ = d.Sync(t.Context(), "B", rpc)
				r.now += 5000
			}
			blocked := countRows(t, "SELECT count(*) FROM desired_inbound WHERE retry_at_ms=9223372036854775807")
			parked := countRows(t, "SELECT count(*) FROM desired_inbound WHERE retry_at_ms=9223372036854775806")
			if blocked != int64(tc.want/blocks) || parked != int64(tc.want%blocks) {
				t.Fatalf("%d rows blocked, %d parked", blocked, parked)
			}
			if tc.want == blocks {
				return
			}
			links := int64(3)
			if tc.want == heals {
				links = 4
			}
			if _, ack := ackOf(t, "B", "i1"); ack != links-3 {
				t.Errorf("i1 acknowledged at %d, want %d", ack, links-3)
			}
			if n := leasedLinks(t, r.now); n != links {
				t.Errorf("%d links leased, want %d", n, links)
			}
			for _, l := range r.leases {
				if l.InboundID == "i9" && len(l.Grants) != 3 {
					t.Errorf("a healthy batch was split to %d grants", len(l.Grants))
				}
			}
			if n := len(d.target("B").refused); n != 0 {
				t.Errorf("%d healthy grants count as refused", n)
			}
		})
	}
}

// A node that holds a newer generation answers 200 with its own versions. That
// is no damaged reply: the master must stop and ask for review.
func TestDispatchBlocksAPeerThatReportsANewerGeneration(t *testing.T) {
	d, r, store := dispatchFixture(t)
	if _, err := store.Apply(desiredInbound(t, "i1", "5", "c1"), r.now); err != nil {
		t.Fatal(err)
	}
	if err := d.PublishDesired(desiredInbound(t, "i1", "2", "c1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Sync(t.Context(), "B", wireRemote(t, r, func(string, int, *wireReply) {})); err != nil {
		t.Fatal(err)
	}
	if at := countRows(t, "SELECT retry_at_ms FROM desired_inbound"); at != blockedRetryAtMS {
		t.Fatalf("retry at %d, want the target blocked", at)
	}
}

// Bytes our own encoder refuses, say after an upgrade tightened a rule, would be
// refused by the node as well. No retry can fix them.
func TestDispatchParksAPayloadItCannotEncode(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	settleClients(t, d, r, map[string][]string{"i9": {"c1"}})
	if err := d.PublishDesired(desiredInbound(t, "i1", "1", "c4")); err != nil {
		t.Fatal(err)
	}
	if err := database.GetDB().Exec("UPDATE desired_inbound SET content=CAST(json_set(content,'$.inbound.port',70000) AS BLOB) WHERE inbound_id='i1'").Error; err != nil {
		t.Fatal(err)
	}
	applies := 0
	r.sendApply = func() error { applies++; return nil }
	if err := d.Sync(t.Context(), "B", wireRemote(t, r, func(string, int, *wireReply) {})); err != nil {
		t.Fatal(err)
	}
	if at := countRows(t, "SELECT retry_at_ms FROM desired_inbound WHERE inbound_id='i1'"); at != rejectedRetryAtMS || applies != 0 {
		t.Fatalf("retry at %d after %d requests, want it parked unsent", at, applies)
	}
	if n := leasedLinks(t, r.now); n != 1 {
		t.Fatalf("%d leases on the healthy inbound", n)
	}
}
