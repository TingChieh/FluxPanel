package lifecycle

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const (
	tuple = `"v":1,"authorityId":"M","targetId":"B","epoch":"4","bootId":"b7"`
	grant = `{"clientId":"c7","membership":"3","memberRevision":"22","enableEpoch":"2","window":"13","leaseSeq":"1","measurementId":"b7-19","offsetMinMs":"-20","offsetMaxMs":"20","issuedMs":"1800000002000","untilMs":"1800000032000"}`
)

func TestLeaseWireRejectsSilentDefaultsAndReplay(t *testing.T) {
	valid := `{` + tuple + `,"inboundId":"i9","grants":[` + grant + `]}`
	var got LifecycleLease
	if err := Decode([]byte(valid), &got); err != nil || got.Grants[0].Window != "13" {
		t.Fatalf("valid lease: %+v %v", got, err)
	}
	for _, pair := range [][2]string{
		{`"v":1`, `"v":2`},
		{`"v":1`, `"v":1,"v":1`},
		{`"v":1`, `"V":1`},
		{`"epoch":"4"`, `"epoch":4`},
		{`"epoch":"4"`, `"epoch":"04"`},
		{`"window":"13"`, `"window":"9223372036854775808"`},
		{`"window":"13",`, ``},
		{`"window":"13"`, `"window":null`},
		{"-20", "-0"},
		{"-20", "-2001"},
		{"-20", "21"},
		{"1800000032000", "1800000032001"},
		{grant, grant + "," + grant},
		{grant, ""},
		{grant, "null"},
		{`"leaseSeq":"1"`, `"leaseSeq":"0"`},
	} {
		raw := strings.Replace(valid, pair[0], pair[1], 1)
		if err := Decode([]byte(raw), &got); !errors.Is(err, ErrInvalid) {
			t.Errorf("accepted %v: %v", pair, err)
		}
	}
}

func FuzzLifecycleLease(f *testing.F) {
	f.Add(`{` + tuple + `,"inboundId":"i9","grants":[` + grant + `]}`)
	f.Fuzz(func(t *testing.T, raw string) {
		var v LifecycleLease
		if Decode([]byte(raw), &v) != nil {
			return
		}
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err = Decode(data, &v); err != nil {
			t.Fatalf("accepted non-round-tripping value %q: %v", data, err)
		}
	})
}
