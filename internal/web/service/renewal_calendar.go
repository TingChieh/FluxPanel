package service

import (
	"errors"
	"math"
	"time"
)

var errRenewalInvalid = errors.New("invalid or unsafe renewal state")

type RenewalPolicy struct {
	Mode, Zone      string
	Value           int
	Cap, QuotaBytes int64
	Armed           bool
}

func (p RenewalPolicy) valid(spent int64) bool {
	maxValue, ok := map[string]int{"none": 0, "interval": 36500, "week": 7, "month": 31}[p.Mode]
	if !ok || p.Value < 0 || p.Value > maxValue || (p.Value == 0) != (p.Mode == "none") || p.Mode == "none" && p.Armed || p.QuotaBytes < 0 || spent < 0 || p.Cap != 0 && p.Cap < spent || p.Zone == "" || p.Zone == "Local" {
		return false
	}
	_, err := time.LoadLocation(p.Zone)
	return err == nil
}

type renewalDue struct{ Steps, End, Boundary int64 }

func (p RenewalPolicy) due(end, now int64) (renewalDue, error) {
	d := renewalDue{End: end}
	if !p.valid(0) || end < 0 || now < 0 {
		return d, errRenewalInvalid
	}
	if end == 0 || now < end || p.Mode == "none" {
		return d, nil
	}
	if p.Mode == "interval" {
		step := int64(p.Value) * 86400000
		d.Steps = (now-end)/step + 1
		if d.Steps > (math.MaxInt64-end)/step {
			return d, errRenewalInvalid
		}
		d.End = end + d.Steps*step
		d.Boundary = d.End - step
		return d, nil
	}
	loc, err := time.LoadLocation(p.Zone)
	if err != nil {
		return d, err
	}
	for d.End <= now {
		if d.Steps >= 4096 {
			return d, errRenewalInvalid
		}
		d.Boundary = d.End
		from := time.UnixMilli(d.End).In(loc)
		if p.Mode == "week" {
			d.End = nextWeeklyRenewal(from, p.Value, loc).UnixMilli()
		} else {
			for i := range 8 {
				y, m := from.Year(), from.Month()+time.Month(i)
				date := time.Date(y, m, min(p.Value, daysInMonth(y, m)), 0, 0, 0, 0, time.UTC)
				if next, ok := localCalendarDateStart(date, loc); ok && next.After(from) {
					d.End = next.UnixMilli()
					break
				}
			}
		}
		if d.End <= d.Boundary {
			return d, errRenewalInvalid
		}
		d.Steps++
	}
	return d, nil
}

// Inclusive conversion is restricted to declared schedule input, never a stop.
func (p RenewalPolicy) scheduleEnd(end int64, inclusive bool) (int64, error) {
	if !inclusive {
		return end, nil
	}
	if end <= 0 || p.Mode != "week" && p.Mode != "month" {
		return 0, errRenewalInvalid
	}
	d, err := p.due(end, end)
	if err != nil || d.End-end > 1000 {
		return 0, errRenewalInvalid
	}
	return d.End, nil
}
