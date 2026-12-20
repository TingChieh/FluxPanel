package service

import (
	"errors"
	"math"
	"testing"
	"time"
)

func TestShadowCalendarExactCutoffs(t *testing.T) {
	for _, tc := range []struct {
		mode, zone, old, now, next string
		value                      int
		steps                      int64
	}{
		{"interval", "UTC", "2024-02-28T00:00:00Z", "2024-02-29T00:00:00Z", "2024-03-01T00:00:00Z", 1, 2},
		{"month", "Asia/Singapore", "2024-01-30T16:00:00Z", "2024-02-28T16:00:00Z", "2024-03-30T16:00:00Z", 31, 2},
		{"week", "Pacific/Apia", "2011-12-23T10:00:00Z", "2011-12-23T10:00:00Z", "2012-01-05T10:00:00Z", 5, 1},
		{"month", "Pacific/Apia", "2011-11-30T10:00:00Z", "2011-11-30T10:00:00Z", "2012-01-29T10:00:00Z", 30, 1},
		{"week", "America/Sao_Paulo", "2018-10-28T03:00:00Z", "2018-10-28T03:00:00Z", "2018-11-04T03:00:00Z", 7, 1},
		{"week", "America/Havana", "2020-10-25T04:00:00Z", "2020-11-01T05:00:00Z", "2020-11-08T05:00:00Z", 7, 2},
	} {
		ms := func(s string) int64 {
			v, err := time.Parse(time.RFC3339, s)
			if err != nil {
				t.Fatal(err)
			}
			return v.UnixMilli()
		}
		p := RenewalPolicy{Mode: tc.mode, Value: tc.value, Zone: tc.zone}
		got, err := p.due(ms(tc.old), ms(tc.now))
		if err != nil || got.Steps != tc.steps || got.End != ms(tc.next) {
			t.Fatalf("%+v: %+v %v", tc, got, err)
		}
	}
	p := RenewalPolicy{Mode: "interval", Value: 1, Zone: "UTC"}
	if _, err := p.due(math.MaxInt64-1, math.MaxInt64); !errors.Is(err, errRenewalInvalid) {
		t.Fatalf("overflow: %v", err)
	}
	for _, now := range []int64{9999, 10000, 10001} {
		d, err := p.due(10000, now)
		if err != nil || now < 10000 && d.Steps != 0 || now >= 10000 && d.Steps != 1 {
			t.Fatalf("at %d: %+v %v", now, d, err)
		}
	}
}
