package lifecycle

import (
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func validApply(t *testing.T) LifecycleApply {
	t.Helper()
	m := LifecycleMember{
		ClientID: "c7", Email: "cycle", Membership: "3", ContractID: "p1", Kind: "account", Owner: "master", Revision: "16", MemberRevision: "21", Period: "8", Window: "12", EndMS: "1800000000000", DelayedMS: "0", ActivationVersion: "0", Armed: true,
		Policy: LifecyclePolicy{Mode: "interval", Value: 30, Zone: "Asia/Singapore", Cap: "7", Spent: "7", QuotaBytes: "1000"},
		Child:  &LifecycleChild{EndMS: "0", DelayedMS: "0", ActivationVersion: "0", QuotaBytes: "20", Spent: "2"},
		Stops:  []LifecycleStop{{Reason: Manual, Scope: "member", Since: "20"}, {Reason: Account, Scope: "member", Since: "21"}, {Reason: Quota, Scope: "parent", Since: "16", Period: "8"}},
	}
	a := LifecycleApply{
		Inbound:   LifecycleInbound{Total: "0", ExpiryTime: "0", Port: 443, Protocol: "vless", Enable: true, Tag: "t", ShareAddrStrategy: "node", Settings: `{"clients":[{"email":"cycle","enable":false,"id":"0b6d5c2e-7c1a-4f4e-9d3b-000000000000","totalGB":20}]}`, StreamSettings: "{}", Sniffing: "{}", TrafficReset: "never"},
		Lifecycle: LifecycleConfig{LifecyclePeer: LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", BootID: "b7"}, InboundID: "i9", Generation: "58", Operation: "replace", Enabled: true, EnableEpoch: "2", Members: []LifecycleMember{m}, Removed: []LifecycleRemoval{{ClientID: "c6", RemovedAtGeneration: "57"}}, InitialLeases: []LifecycleGrant{}},
	}
	var err error
	a.Digest, err = a.ConfigDigest()
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func validSnapshot(t *testing.T) LifecycleSnapshot {
	t.Helper()
	a := validApply(t)
	return LifecycleSnapshot{
		LifecyclePeer: a.Lifecycle.LifecyclePeer, MeasurementID: "m", ReceiveMS: "1800000001100", ReplyMS: "1800000001105",
		Applied:   []LifecycleApplied{{InboundID: "i9", Generation: "58", Digest: a.Digest, Runtime: "denied"}},
		Statuses:  []LifecycleStatus{{InboundID: "i9", ClientID: "c7", MemberRevision: "21", Reason: "manual", CredentialRemoved: true, DrainDueMS: "0", DrainState: "complete"}},
		FinalAcks: []LifecycleFinalAck{{ClientID: "c7", SourceID: "B", StreamID: "s2", Window: "11", CommittedFinalSeq: "37"}},
		Usage: []LifecycleUsage{{ClientID: "c7", Membership: "3", SourceID: "B", StreamID: "s2", Window: "12", BaseSeq: "40", Seq: "41", Up: "80", Down: "20", CollectedMS: "1800000001000", FirstUseMS: "0", ActivationVersion: "0", NoUseThroughMS: "0", Hours: []LifecycleHour{
			{StartMS: "1800000000000", InboundID: new("i9"), LandingTag: "exit-a", Up: "4", Down: "2"},
			{StartMS: "1800000000000", Up: "1", Down: "0"},
		}}},
	}
}

func decodeFixture(t *testing.T, v Message, want error) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err = Decode(data, v); !errors.Is(err, want) {
		t.Fatalf("decode %s: %v, want %v", data, err, want)
	}
}

func TestLifecycleRequiredFieldsAndStrictObjects(t *testing.T) {
	a, s := validApply(t), validSnapshot(t)
	peer := s.LifecyclePeer
	var l LifecycleLease
	if err := json.Unmarshal([]byte(`{`+tuple+`,"inboundId":"i9","grants":[`+grant+`]}`), &l); err != nil {
		t.Fatal(err)
	}
	for _, v := range []Message{
		&LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r", Nonce: "x", Capability: Capability},
		&LifecycleEnrollment{LifecyclePeer: peer, RequestID: "r", MeasurementID: "m", ReceiveMS: "1", ReplyMS: "2", Capability: Capability},
		&peer, &a, &l, &s,
		&LifecycleReceipts{LifecyclePeer: peer, Receipts: []LifecycleReceipt{{ClientID: "c", SourceID: "B", StreamID: "s", Window: "0", Seq: "1"}}},
		&LifecycleChunk{LifecyclePeer: peer, InboundID: "i", Generation: "58", Digest: a.Digest, TransferID: "tr", TransferHash: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", Index: 0, Count: 1, TotalLength: 3, Data: "YWJj"},
		&LifecycleMissing{LifecyclePeer: peer, TransferID: "tr", Missing: []int{0, 2}},
		&LifecycleConflict{LifecyclePeer: peer, InboundID: "i", Generation: "3", ClientID: "c", MemberRevision: "4"},
	} {
		t.Run(reflect.TypeOf(v).Elem().Name(), func(t *testing.T) {
			decodeFixture(t, v, nil)
			raw, _ := json.Marshal(v)
			var root any
			if err := json.Unmarshal(raw, &root); err != nil {
				t.Fatal(err)
			}
			reject := func(name string) {
				data, _ := json.Marshal(root)
				if err := Decode(data, v); !errors.Is(err, ErrInvalid) {
					t.Fatalf("silently accepted %s: %s", name, data)
				}
			}
			var visit func(any)
			visit = func(x any) {
				switch node := x.(type) {
				case []any:
					for _, item := range node {
						visit(item)
					}
				case map[string]any:
					node["unrecognized"] = false
					reject("unknown key")
					delete(node, "unrecognized")
					for key, val := range node {
						if key != "statuses" {
							delete(node, key)
							reject("missing " + key)
							node[key] = val
						}
						visit(val)
					}
				}
			}
			visit(root)
			for _, bad := range []string{string(raw) + "{}", strings.Replace(string(raw), `"v":1`, `"v":0`, 1), strings.Replace(string(raw), `"v":1`, `"v":2`, 1)} {
				if err := Decode([]byte(bad), v); !errors.Is(err, ErrInvalid) {
					t.Fatalf("accepted invalid envelope: %s", bad)
				}
			}
		})
	}
}

func TestLifecyclePolicyConflictsEvenWithValidDigest(t *testing.T) {
	for name, mutate := range map[string]func(*LifecycleMember){
		"replica owner":        func(m *LifecycleMember) { m.Owner = "node" },
		"unknown kind":         func(m *LifecycleMember) { m.Kind = "group" },
		"missing child":        func(m *LifecycleMember) { m.Child = nil },
		"unknown stop":         func(m *LifecycleMember) { m.Stops[0].Reason = "auto_disabled" },
		"unknown scope":        func(m *LifecycleMember) { m.Stops[0].Scope = "node" },
		"future stop":          func(m *LifecycleMember) { m.Stops[0].Since = "22" },
		"old parent quota":     func(m *LifecycleMember) { m.Stops[2].Period = "7" },
		"no account reason":    func(m *LifecycleMember) { m.Stops[1].Reason = Expiry },
		"duplicate stop":       func(m *LifecycleMember) { m.Stops = append(m.Stops, m.Stops[0]) },
		"stopped release":      func(m *LifecycleMember) { m.Allow = true },
		"over cap":             func(m *LifecycleMember) { m.Policy.Spent = "8" },
		"bad zone":             func(m *LifecycleMember) { m.Policy.Zone = "Local" },
		"bad week":             func(m *LifecycleMember) { m.Policy.Mode = "week"; m.Policy.Value = 8 },
		"bad month":            func(m *LifecycleMember) { m.Policy.Mode = "month"; m.Policy.Value = 32 },
		"bad interval":         func(m *LifecycleMember) { m.Policy.Value = 36501 },
		"armed none":           func(m *LifecycleMember) { m.Policy.Mode = "none"; m.Policy.Value = 0 },
		"delay and end":        func(m *LifecycleMember) { m.DelayedMS = "10000" },
		"child quota mismatch": func(m *LifecycleMember) { m.Child.QuotaBytes = "30" },
		"wrong settings":       func(m *LifecycleMember) { m.Email = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			a := validApply(t)
			mutate(&a.Lifecycle.Members[0])
			a.Digest, _ = a.ConfigDigest()
			decodeFixture(t, &a, ErrInvalid)
		})
	}
}

func TestLifecycleDigestAndLinkIdentity(t *testing.T) {
	a := validApply(t)
	a.Lifecycle.BootID = "other"
	m := &a.Lifecycle.Members[0]
	m.Stops[0], m.Stops[1] = m.Stops[1], m.Stops[0]
	decodeFixture(t, &a, nil)
	a.Lifecycle.Generation = "59"
	decodeFixture(t, &a, ErrInvalid)
	a.Lifecycle.Generation = "58"
	a.Lifecycle.Removed[0].ClientID = "c7"
	a.Digest, _ = a.ConfigDigest()
	decodeFixture(t, &a, ErrInvalid)
	a = validApply(t)
	a.Lifecycle.Members = append(a.Lifecycle.Members, a.Lifecycle.Members[0])
	a.Lifecycle.Members[1].Email = "CYCLE"
	a.Lifecycle.Members[1].ClientID = "other"
	a.Digest, _ = a.ConfigDigest()
	decodeFixture(t, &a, ErrInvalid)
	a = validApply(t)
	a.Inbound.Settings = `{"clients":[],"Clients":[]}`
	if _, err := a.ConfigDigest(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("ambiguous settings accepted: %v", err)
	}
}

func TestLifecycleUsageBindsOriginAndNormalizesResidual(t *testing.T) {
	s := validSnapshot(t)
	decodeFixture(t, &s, nil)
	u := s.Usage[0]
	base := LifecycleReceipt{ClientID: "c7", SourceID: "B", StreamID: "s2", Window: "12", Seq: "40"}
	if id := u.Hours[1].InboundID; id == nil || *id != "" {
		t.Fatalf("missing normalized residual key: %v", id)
	}
	if err := u.CheckBase(base, "3", 75, 18); err != nil {
		t.Fatal(err)
	}
	for _, wrong := range []struct {
		membership string
		up, down   int64
	}{{"4", 75, 18}, {"3", 74, 18}, {"3", 75, 19}} {
		if err := u.CheckBase(base, wrong.membership, wrong.up, wrong.down); !errors.Is(err, ErrConflict) {
			t.Fatalf("accepted bad base %+v", wrong)
		}
	}
	for _, change := range []func(*LifecycleSnapshot){
		func(s *LifecycleSnapshot) {
			s.Usage[0].Hours = append(s.Usage[0].Hours, LifecycleHour{StartMS: "1800000000000", InboundID: new(""), Up: "0", Down: "0"})
		},
		func(s *LifecycleSnapshot) { s.Usage[0].SourceID = "foreign" },
		func(s *LifecycleSnapshot) { s.Usage[0].BaseSeq = "41" },
		func(s *LifecycleSnapshot) { s.Usage[0].Hours[0].StartMS = "1" },
		func(s *LifecycleSnapshot) { s.Usage[0].Hours[0].Up = "9223372036854775807" },
		func(s *LifecycleSnapshot) { s.Usage[0].Hours = make([]LifecycleHour, 257) },
		func(s *LifecycleSnapshot) { s.Applied[0].Runtime = "running" },
		func(s *LifecycleSnapshot) { s.Statuses[0].DrainState = "done" },
		func(s *LifecycleSnapshot) { s.FinalAcks[0].SourceID = "foreign" },
		func(s *LifecycleSnapshot) { s.Usage = append(s.Usage, s.Usage[0]) },
		func(s *LifecycleSnapshot) { s.ReplyMS = "1" },
	} {
		s := validSnapshot(t)
		change(&s)
		decodeFixture(t, &s, ErrInvalid)
	}
}

func TestLifecycleStaleInputsCannotAdvanceFences(t *testing.T) {
	old := validApply(t)
	if err := old.CheckPrevious(old); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*LifecycleApply){
		"epoch":                     func(a *LifecycleApply) { a.Lifecycle.Epoch = "3" },
		"boot":                      func(a *LifecycleApply) { a.Lifecycle.BootID = "stale" },
		"same generation new bytes": func(a *LifecycleApply) { a.Lifecycle.Generation = "58"; a.Inbound.Remark = "edit" },
		"old inbound":               func(a *LifecycleApply) { a.Lifecycle.Generation = "57" },
		"member":                    func(a *LifecycleApply) { a.Lifecycle.Members[0].MemberRevision = "20" },
		"window":                    func(a *LifecycleApply) { a.Lifecycle.Members[0].Window = "11" },
		"spent":                     func(a *LifecycleApply) { a.Lifecycle.Members[0].Policy.Spent = "5" },
		"gate":                      func(a *LifecycleApply) { a.Lifecycle.Enabled = false; a.Inbound.Enable = false },
	} {
		t.Run(name, func(t *testing.T) {
			next := validApply(t)
			next.Lifecycle.Generation = "59"
			edit(&next)
			next.Digest, _ = next.ConfigDigest()
			if err := next.CheckPrevious(old); !errors.Is(err, ErrConflict) {
				t.Fatalf("accepted stale decision: %v", err)
			}
		})
	}
	var l LifecycleLease
	if err := Decode([]byte(`{`+tuple+`,"inboundId":"i9","grants":[`+grant+`]}`), &l); err != nil {
		t.Fatal(err)
	}
	g := l.Grants[0]
	if err := g.CheckPrevious(g); err != nil {
		t.Fatal(err)
	}
	edited := g
	edited.UntilMS = "1800000031000"
	if err := edited.CheckPrevious(g); !errors.Is(err, ErrConflict) {
		t.Fatalf("reused sequence: %v", err)
	}
	edited.LeaseSeq = "2"
	if err := edited.CheckPrevious(g); err != nil {
		t.Fatal(err)
	}
	if err := g.CheckPrevious(edited); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale sequence: %v", err)
	}
}

func TestLifecycleInlineGrantBindsIncomingKeyAndDeadline(t *testing.T) {
	a := validApply(t)
	m := &a.Lifecycle.Members[0]
	m.Child = nil
	m.Kind = "standalone"
	m.MemberRevision = "22"
	m.Window = "13"
	m.EndMS = "1800000032000"
	m.Stops = []LifecycleStop{}
	m.Allow = true
	a.Inbound.Settings = `{"clients":[{"email":"cycle","enable":true,"id":"0b6d5c2e-7c1a-4f4e-9d3b-000000000000","expiryTime":1800000032000,"totalGB":1000}]}`
	var g LifecycleGrant
	if err := json.Unmarshal([]byte(grant), &g); err != nil {
		t.Fatal(err)
	}
	var err error
	a.Digest, err = a.ConfigDigest()
	if err != nil {
		t.Fatal(err)
	}
	a.Lifecycle.InitialLeases = []LifecycleGrant{g}
	decodeFixture(t, &a, nil)
	for _, change := range []func(*LifecycleGrant){
		func(g *LifecycleGrant) { g.ClientID = "other" },
		func(g *LifecycleGrant) { g.Membership = "2" },
		func(g *LifecycleGrant) { g.MemberRevision = "21" },
		func(g *LifecycleGrant) { g.EnableEpoch = "1" },
		func(g *LifecycleGrant) { g.Window = "12" },
		func(g *LifecycleGrant) { g.IssuedMS = "1800000003000"; g.UntilMS = "1800000033000" },
	} {
		bad := g
		change(&bad)
		a.Lifecycle.InitialLeases = []LifecycleGrant{bad}
		decodeFixture(t, &a, ErrInvalid)
	}
	a.Lifecycle.InitialLeases = []LifecycleGrant{g, g}
	decodeFixture(t, &a, ErrInvalid)
}

func TestLifecyclePageLimitsAndChunkRejection(t *testing.T) {
	a := validApply(t)
	p := a.Lifecycle.LifecyclePeer
	r := LifecycleReceipts{LifecyclePeer: p}
	for i := range 513 {
		r.Receipts = append(r.Receipts, LifecycleReceipt{ClientID: strconv.Itoa(i), SourceID: "B", StreamID: "s", Window: "0", Seq: "1"})
	}
	decodeFixture(t, &r, ErrInvalid)
	r.Receipts = r.Receipts[:512]
	decodeFixture(t, &r, nil)
	r.Receipts[1] = r.Receipts[0]
	decodeFixture(t, &r, ErrInvalid)
	r.Receipts[1].SourceID = "M"
	decodeFixture(t, &r, ErrInvalid)
	raw := make([]byte, MaxBody)
	if err := Decode(raw[:MaxPage+1], &r); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversize page: %v", err)
	}
	if err := Decode(raw, &a); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversize request: %v", err)
	}
	for _, change := range []func(*LifecycleChunk){
		func(c *LifecycleChunk) { c.Index = -1 },
		func(c *LifecycleChunk) { c.Index = 1 },
		func(c *LifecycleChunk) { c.Count = 17 },
		func(c *LifecycleChunk) { c.TotalLength = MaxTransfer + 1 },
		func(c *LifecycleChunk) { c.TotalLength = 2 },
		func(c *LifecycleChunk) { c.Data = "@@@@" },
		func(c *LifecycleChunk) { c.Data = "YWJk" },
	} {
		c := LifecycleChunk{LifecyclePeer: p, InboundID: "i", Generation: "58", Digest: a.Digest, TransferID: "tr", TransferHash: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", Count: 1, TotalLength: 3, Data: "YWJj"}
		change(&c)
		decodeFixture(t, &c, ErrInvalid)
	}
}
