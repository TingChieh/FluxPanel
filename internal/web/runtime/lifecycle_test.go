package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

func TestLifecycleRequiresFreshVerifiedProbeAndBoundReply(t *testing.T) {
	var step, calls atomic.Int32
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/panel/api/server/status" {
			if step.Load() == 1 {
				http.Redirect(w, r, "/redirect", http.StatusFound)
				return
			}
			if step.Load() != 2 {
				w.Header().Set(wirecodec.CapsHeader, lifecycle.Capability)
			}
			_, _ = w.Write([]byte(`{"success":true,"obj":{}}`))
			return
		}
		calls.Add(1)
		if step.Load() == 3 {
			http.Redirect(w, r, "/redirect", http.StatusTemporaryRedirect)
			return
		}
		boot := "b"
		if step.Load() == 4 {
			boot = "stale"
		}
		_, _ = w.Write([]byte(`{"v":1,"authorityId":"a","epoch":"1","targetId":"t","bootId":"` + boot + `","measurementId":"m","receiveMs":"1","replyMs":"2","applied":[],"usage":[],"finalAcks":[]}`))
	}))
	defer s.Close()
	u, _ := url.Parse(s.URL)
	port, _ := strconv.Atoi(u.Port())
	node := model.Node{Id: 65, Address: u.Hostname(), Port: port, Scheme: "https", TlsVerifyMode: "pin", PinnedCertSha256: wirecodec.Sha256Hex(s.Certificate().Raw), AllowPrivateAddress: true, ApiToken: "token", Enable: true}
	p := lifecycle.LifecyclePeer{V: 1, AuthorityID: "a", Epoch: "1", TargetID: "t", BootID: "b"}
	ctx := context.Background()
	master := NewRemote(&node, nil)
	for i, want := range []error{nil, ErrLifecycleTransport, ErrLifecycleCapability, ErrLifecycleTransport, ErrLifecycleReply} {
		step.Store(int32(i))
		snapshot, err := master.LifecycleSnapshot(ctx, p, "")
		if !errors.Is(err, want) || i == 0 && snapshot.MeasurementID != "m" {
			t.Fatalf("step %d: %+v %v", i, snapshot, err)
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("redirect or downgraded request delivered: %d", calls.Load())
	}
	for _, mode := range []string{"", "skip", "bogus", "mtls", "http"} {
		bad := node
		bad.TlsVerifyMode = mode
		if mode == "http" {
			bad.TlsVerifyMode = "verify"
			bad.Scheme = "http"
		}
		if _, err := NewRemote(&bad, nil).LifecycleSnapshot(ctx, p, ""); !errors.Is(err, ErrLifecycleTransport) {
			t.Errorf("%q accepted: %v", mode, err)
		}
	}
}

func TestLegacyReaderRejectsLifecycleBeforeLookupOrTraffic(t *testing.T) {
	for _, fields := range []string{`"lifecycle":{"v":1}`, `"settings":{"clients":[{"membership":"1"}]}`, `"settings":"{\"clients\":[{\"contractId\":\"p\"}]}"`} {
		var writes atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				writes.Add(1)
			}
			_, _ = w.Write([]byte(`{"success":true,"obj":[{"id":4,"tag":"mixed",` + fields + `}]}`))
		}))
		remote := NewRemote(nodeForPlainServer(t, srv, "verify", "tok"), nil)
		remote.AdoptInboundAlias(&model.Inbound{Tag: "central"}, RemoteInboundOption{Id: 4, Tag: "mixed"})
		if aliases := remote.AdoptedInboundAliases(); len(aliases) != 1 || aliases[0] != "mixed" {
			t.Fatalf("alias missing before fence: %v", aliases)
		}
		if _, err := remote.ListInbounds(context.Background()); !errors.Is(err, lifecycle.ErrConflict) {
			t.Errorf("legacy reader accepted %s: %v", fields, err)
		}
		if aliases := remote.AdoptedInboundAliases(); len(aliases) != 0 {
			t.Errorf("fenced remote retained aliases: %v", aliases)
		}
		if err := remote.DelInbound(context.Background(), &model.Inbound{Tag: "mixed"}); !errors.Is(err, lifecycle.ErrConflict) || writes.Load() != 0 {
			t.Errorf("legacy mutation: %d %v", writes.Load(), err)
		}
		srv.Close()
	}
}

func TestLifecycleCorrelatedAcknowledgements(t *testing.T) {
	var reply atomic.Value
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/panel/api/server/status" {
			w.Header().Set(wirecodec.CapsHeader, lifecycle.Capability)
			_, _ = w.Write([]byte(`{"success":true}`))
			return
		}
		_, _ = w.Write([]byte(reply.Load().(string)))
	}))
	defer s.Close()
	u, _ := url.Parse(s.URL)
	port, _ := strconv.Atoi(u.Port())
	master := NewRemote(&model.Node{Id: 65, Address: u.Hostname(), Port: port, Scheme: "https", TlsVerifyMode: "pin", PinnedCertSha256: wirecodec.Sha256Hex(s.Certificate().Raw), AllowPrivateAddress: true, ApiToken: "token", Enable: true}, nil)
	ctx := context.Background()
	const tuple = `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","bootId":"b",`
	const snapshot = tuple + `"measurementId":"m","receiveMs":"1","replyMs":"2","applied":[],"usage":[],"finalAcks":[]}`
	const lease = tuple + `"inboundId":"i","grants":[{"clientId":"c","membership":"1","memberRevision":"1","enableEpoch":"1","window":"0","leaseSeq":"2","measurementId":"m","offsetMinMs":"-2","offsetMaxMs":"2","issuedMs":"1","untilMs":"30001"}]}`
	const receipts = tuple + `"receipts":[{"clientId":"c","sourceId":"B","streamId":"s","window":"0","seq":"2"}]}`
	var l lifecycle.LifecycleLease
	var b lifecycle.LifecycleReceipts
	if lifecycle.Decode([]byte(lease), &l) != nil || lifecycle.Decode([]byte(receipts), &b) != nil {
		t.Fatal("bad request fixture")
	}
	for _, tc := range []struct {
		raw string
		ok  bool
	}{
		{snapshot, false}, {lease, true}, {strings.Replace(lease, `"leaseSeq":"2"`, `"leaseSeq":"1"`, 1), false}, {strings.Replace(lease, `"i"`, `"j"`, 1), false},
	} {
		reply.Store(tc.raw)
		if _, err := master.LifecycleLease(ctx, l); (err == nil) != tc.ok {
			t.Errorf("lease %s: %v", tc.raw, err)
		}
	}
	for _, tc := range []struct {
		raw string
		ok  bool
	}{
		{snapshot, false}, {receipts, true}, {strings.Replace(receipts, `"seq":"2"`, `"seq":"1"`, 1), false}, {strings.Replace(receipts, `"s"`, `"s2"`, 1), false},
	} {
		reply.Store(tc.raw)
		if _, err := master.LifecycleReceipts(ctx, b); (err == nil) != tc.ok {
			t.Errorf("receipts %s: %v", tc.raw, err)
		}
	}
}

func TestLifecycleChunkAndApplyReply(t *testing.T) {
	const tuple = `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","bootId":"b",`
	const missing = tuple + `"transferId":"tr","missing":[1]}`
	const conflict = tuple + `"inboundId":"i","generation":"3","clientId":"c","memberRevision":"2"}`
	p := lifecycle.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", BootID: "b"}
	digest := strings.Repeat("a", 64)
	chunk := &lifecycle.LifecycleChunk{LifecyclePeer: p, TransferID: "tr", Count: 2, InboundID: "i", Generation: "2", Digest: digest}
	apply := &lifecycle.LifecycleApply{Lifecycle: lifecycle.LifecycleConfig{LifecyclePeer: p, InboundID: "i", Generation: "2"}, Digest: digest}
	snapshot := tuple + `"measurementId":"missing","receiveMs":"1","replyMs":"2","applied":[{"inboundId":"i","generation":"2","digest":"` + digest + `","runtime":"denied"}],"usage":[],"finalAcks":[]}`
	pending := strings.Replace(snapshot, "denied", "pending", 1)
	// A node that already holds a newer generation ignores the apply and says so.
	ahead := strings.Replace(snapshot, `"generation":"2"`, `"generation":"10"`, 1)
	behind := strings.Replace(snapshot, `"generation":"2"`, `"generation":"1"`, 1)
	for _, tc := range []struct {
		status int
		raw    string
		want   error
	}{
		{202, missing, nil},
		{200, missing, ErrLifecycleReply},
		{202, strings.Replace(missing, "[1]", "[2]", 1), ErrLifecycleReply},
		{202, pending, nil},
		{200, snapshot, nil},
		{200, pending, ErrLifecycleReply},
		{202, snapshot, ErrLifecycleReply},
		{200, strings.Replace(snapshot, digest, strings.Repeat("b", 64), 1), ErrLifecycleReply},
		{200, ahead, lifecycle.ErrConflict},
		{200, behind, ErrLifecycleReply},
		{409, strings.Replace(conflict, `"i"`, `"j"`, 1), ErrLifecycleReply},
	} {
		var result LifecycleChunkResult
		err := lifecycleReply(tc.status, []byte(tc.raw), p, chunk, &result)
		if !errors.Is(err, tc.want) || err == nil && ((result.Missing != nil) != (tc.raw == missing) || (result.Applied != nil) == (tc.raw == missing)) {
			t.Errorf("chunk %d %s: %+v %v", tc.status, tc.raw, result, err)
		}
	}
	for _, tc := range []struct {
		status int
		raw    string
		want   error
	}{
		{200, snapshot, nil},
		{202, pending, nil},
		{200, ahead, lifecycle.ErrConflict},
		{200, behind, ErrLifecycleReply},
		{409, conflict, lifecycle.ErrConflict},
		{409, "", lifecycle.ErrConflict},
		{409, "{}", lifecycle.ErrConflict},
		{409, strings.Replace(conflict, `"B"`, `"C"`, 1), ErrLifecycleReply},
		{409, strings.Replace(conflict, `"i"`, `"j"`, 1), ErrLifecycleReply},
		{422, "", lifecycle.ErrInvalid},
	} {
		if err := lifecycleReply(tc.status, []byte(tc.raw), p, apply, &lifecycle.LifecycleSnapshot{}); !errors.Is(err, tc.want) {
			t.Errorf("apply %d %s: %v", tc.status, tc.raw, err)
		}
	}
}

// A sender parks, splits or blocks on a verdict, so no reply that merely cannot
// be used may look like one, and no unreadable body may hide one.
func TestLifecycleUnusableRepliesAreNoVerdicts(t *testing.T) {
	type answer struct {
		status   int
		encoding string
		body     string
	}
	var next atomic.Pointer[answer]
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/panel/api/server/status" {
			w.Header().Set(wirecodec.CapsHeader, lifecycle.Capability)
			_, _ = w.Write([]byte(`{"success":true}`))
			return
		}
		a := next.Load()
		if a.encoding != "" {
			w.Header().Set("Content-Encoding", a.encoding)
		}
		w.WriteHeader(a.status)
		_, _ = w.Write([]byte(a.body))
	}))
	defer s.Close()
	u, _ := url.Parse(s.URL)
	port, _ := strconv.Atoi(u.Port())
	master := NewRemote(&model.Node{Id: 65, Address: u.Hostname(), Port: port, Scheme: "https", TlsVerifyMode: "pin", PinnedCertSha256: wirecodec.Sha256Hex(s.Certificate().Raw), AllowPrivateAddress: true, ApiToken: "token", Enable: true}, nil)
	ctx := t.Context()
	p := lifecycle.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", BootID: "b"}
	const tuple = `{"v":1,"authorityId":"M","epoch":"4","targetId":"B","bootId":"b",`
	apply := lifecycle.LifecycleApply{
		Inbound:   lifecycle.LifecycleInbound{Total: "0", ExpiryTime: "0", Port: 443, Protocol: "vless", Tag: "t", ShareAddrStrategy: "node", Settings: `{"clients":[]}`, StreamSettings: "{}", Sniffing: "{}", TrafficReset: "never"},
		Lifecycle: lifecycle.LifecycleConfig{LifecyclePeer: p, InboundID: "i", Generation: "2", Operation: "replace", EnableEpoch: "1", Members: []lifecycle.LifecycleMember{}, Removed: []lifecycle.LifecycleRemoval{}, InitialLeases: []lifecycle.LifecycleGrant{}},
	}
	var err error
	if apply.Digest, err = apply.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	chunk := lifecycle.LifecycleChunk{LifecyclePeer: p, InboundID: "i", Generation: "2", Digest: apply.Digest, TransferID: "tr", TransferHash: wirecodec.Sha256Hex([]byte("abc")), Count: 1, TotalLength: 3, Data: "YWJj"}
	grant := lifecycle.LifecycleGrant{ClientID: "c", Membership: "1", MemberRevision: "1", EnableEpoch: "1", Window: "0", LeaseSeq: "2", MeasurementID: "m", OffsetMinMS: "-2", OffsetMaxMS: "2", IssuedMS: "1", UntilMS: "30001"}
	lease := lifecycle.LifecycleLease{LifecyclePeer: p, InboundID: "i", Grants: []lifecycle.LifecycleGrant{grant}}
	receipts := lifecycle.LifecycleReceipts{LifecyclePeer: p, Receipts: []lifecycle.LifecycleReceipt{{ClientID: "c", SourceID: "B", StreamID: "s", Window: "0", Seq: "2"}}}
	enroll := lifecycle.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r", Nonce: "n", Capability: lifecycle.Capability}
	encode := func(v any) string {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	snapshot := func(applied string) string {
		return tuple + `"measurementId":"m","receiveMs":"1","replyMs":"2","applied":[` + applied + `],"usage":[],"finalAcks":[]}`
	}
	ack := `{"inboundId":"i","generation":"2","digest":"` + apply.Digest + `","runtime":"denied"}`
	for _, rpc := range []struct {
		name string
		call func() error
		good string
		// stray is well formed but answers something this request never asked.
		stray string
	}{
		{"enroll", func() error { _, err := master.LifecycleEnroll(ctx, enroll); return err }, tuple + `"requestId":"r","capability":"client-lifecycle-v1","measurementId":"m","receiveMs":"1","replyMs":"2"}`, tuple + `"requestId":"r2","capability":"client-lifecycle-v1","measurementId":"m","receiveMs":"1","replyMs":"2"}`},
		{"apply", func() error { _, err := master.LifecycleApply(ctx, apply); return err }, snapshot(ack), snapshot("")},
		{"chunk", func() error { _, err := master.LifecycleChunk(ctx, chunk); return err }, snapshot(ack), snapshot("")},
		{"lease", func() error { _, err := master.LifecycleLease(ctx, lease); return err }, encode(lease), strings.Replace(encode(lease), `"leaseSeq":"2"`, `"leaseSeq":"1"`, 1)},
		{"snapshot", func() error { _, err := master.LifecycleSnapshot(ctx, p, ""); return err }, snapshot(""), encode(lease)},
		{"receipts", func() error { _, err := master.LifecycleReceipts(ctx, receipts); return err }, encode(receipts), strings.Replace(encode(receipts), `"seq":"2"`, `"seq":"1"`, 1)},
	} {
		oversized := rpc.good + strings.Repeat(" ", lifecycle.MaxBody)
		for _, tc := range []struct {
			name string
			answer
			want error
		}{
			{"good", answer{200, "", rpc.good}, nil},
			{"empty object", answer{200, "", "{}"}, ErrLifecycleReply},
			{"not JSON", answer{200, "", "<html>"}, ErrLifecycleReply},
			{"null", answer{200, "", "null"}, ErrLifecycleReply},
			{"accepted", answer{202, "", rpc.good}, ErrLifecycleReply},
			{"encoded", answer{200, "br", rpc.good}, ErrLifecycleReply},
			{"oversized", answer{200, "", oversized}, ErrLifecycleReply},
			{"another peer", answer{200, "", strings.Replace(rpc.good, `"epoch":"4"`, `"epoch":"3"`, 1)}, ErrLifecycleReply},
			{"uncorrelated", answer{200, "", rpc.stray}, ErrLifecycleReply},
			{"refused", answer{403, "br", "{}"}, lifecycle.ErrRefused},
			{"refused oversized", answer{501, "", oversized}, lifecycle.ErrRefused},
			{"invalid", answer{422, "br", "{}"}, lifecycle.ErrInvalid},
			{"conflict", answer{409, "br", "{}"}, lifecycle.ErrConflict},
			{"too large", answer{413, "br", "{}"}, lifecycle.ErrTooLarge},
			{"disabled", answer{503, "br", "{}"}, lifecycle.ErrDisabled},
		} {
			t.Run(rpc.name+"/"+tc.name, func(t *testing.T) {
				next.Store(&tc.answer)
				err := rpc.call()
				if !errors.Is(err, tc.want) {
					t.Fatalf("got %v, want %v", err, tc.want)
				}
				for _, verdict := range []error{lifecycle.ErrInvalid, lifecycle.ErrConflict, lifecycle.ErrRefused, lifecycle.ErrTooLarge, lifecycle.ErrDisabled, ErrLifecycleReply} {
					if errors.Is(err, verdict) != errors.Is(tc.want, verdict) {
						t.Errorf("%v also reads as %v", err, verdict)
					}
				}
			})
		}
	}
}
