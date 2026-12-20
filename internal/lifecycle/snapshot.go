package lifecycle

import "slices"

type usageKey struct{ client, source, stream, window string }

func (r LifecycleReceipts) validate() bool {
	seen := map[usageKey]bool{}
	for _, a := range r.Receipts {
		key := usageKey{a.ClientID, a.SourceID, a.StreamID, a.Window}
		if a.SourceID != r.TargetID || seen[key] {
			return false
		}
		seen[key] = true
	}
	return r.LifecyclePeer.validate() && len(seen) > 0 && len(seen) <= MaxEntries
}

func (s LifecycleSnapshot) validate() bool {
	if !s.LifecyclePeer.validate() || number(s.ReceiveMS) > number(s.ReplyMS) || len(s.Applied)+len(s.FinalAcks)+len(s.Usage)+len(s.Statuses) > MaxEntries {
		return false
	}
	applied := map[string]bool{}
	for _, a := range s.Applied {
		if applied[a.InboundID] || !slices.Contains([]string{"pending", "serving", "ready", "denied"}, a.Runtime) {
			return false
		}
		applied[a.InboundID] = true
	}
	statuses := map[[2]string]bool{}
	for _, a := range s.Statuses {
		k := [2]string{a.InboundID, a.ClientID}
		if statuses[k] || !slices.Contains([]string{"pending", "complete", "unknown"}, a.DrainState) || a.DrainState == "complete" && !a.CredentialRemoved {
			return false
		}
		statuses[k] = true
	}
	seen := map[usageKey]bool{}
	for _, a := range s.FinalAcks {
		key := usageKey{a.ClientID, a.SourceID, a.StreamID, a.Window}
		if a.SourceID != s.TargetID || seen[key] {
			return false
		}
		seen[key] = true
	}
	for _, u := range s.Usage {
		key := usageKey{u.ClientID, u.SourceID, u.StreamID, u.Window}
		if u.SourceID != s.TargetID || seen[key] || number(u.Seq) <= number(u.BaseSeq) || number(u.CollectedMS) > number(s.ReplyMS) || !u.valid() {
			return false
		}
		seen[key] = true
	}
	return true
}

func (u LifecycleUsage) valid() bool {
	first, watermark := number(u.FirstUseMS), number(u.NoUseThroughMS)
	if max(first, watermark) > number(u.CollectedMS) || first > 0 && watermark >= first {
		return false
	}
	if u.ActivationPeriod == nil && (first != 0 || watermark != 0) || u.ActivationPeriod != nil && u.ActivationVersion == "0" {
		return false
	}
	if len(u.Hours) > 256 {
		return false
	}
	seen := map[[3]string]bool{}
	up, down := number(u.Up), number(u.Down)
	for i, h := range u.Hours {
		if h.InboundID == nil {
			h.InboundID = new(string)
			u.Hours[i].InboundID = h.InboundID
		}
		key := [3]string{h.StartMS, *h.InboundID, h.LandingTag}
		if seen[key] || number(h.StartMS)%3600000 != 0 || number(h.StartMS) > number(u.CollectedMS) || *h.InboundID == "" && h.LandingTag != "" || *h.InboundID != "" && !ValidID(*h.InboundID) {
			return false
		}
		seen[key] = true
		up -= number(h.Up)
		down -= number(h.Down)
		if up < 0 || down < 0 {
			return false
		}
	}
	return u.BaseSeq != "0" || up == 0 && down == 0
}

// Validate a decoded report against the enrolled stream and frozen base.
// No cursor, quota or accounting state is advanced here.
func (u LifecycleUsage) CheckBase(expected LifecycleReceipt, membership string, up, down int64) error {
	if u.ClientID != expected.ClientID || u.SourceID != expected.SourceID || u.StreamID != expected.StreamID || u.Window != expected.Window || u.Membership != membership || u.BaseSeq != expected.Seq || up < 0 || down < 0 {
		return ErrConflict
	}
	leftUp, leftDown := number(u.Up)-up, number(u.Down)-down
	for _, h := range u.Hours {
		if leftUp < number(h.Up) || leftDown < number(h.Down) {
			return ErrConflict
		}
		leftUp -= number(h.Up)
		leftDown -= number(h.Down)
	}
	if leftUp != 0 || leftDown != 0 {
		return ErrConflict
	}
	return nil
}
