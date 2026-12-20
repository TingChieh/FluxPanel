package lifecycle

import "reflect"

// CheckPrevious compares two decoded decisions for one inbound. Only present
// members participate. Removal hints never advance a client watermark.
func (a LifecycleApply) CheckPrevious(previous LifecycleApply) error {
	next, old := a.Lifecycle, previous.Lifecycle
	if next.LifecyclePeer != old.LifecyclePeer || next.InboundID != old.InboundID || number(next.Generation) < number(old.Generation) {
		return ErrConflict
	}
	if next.Generation == old.Generation {
		if a.Digest != previous.Digest {
			return ErrConflict
		}
		return nil
	}
	if old.Operation == "delete" || number(next.EnableEpoch) < number(old.EnableEpoch) || next.Enabled != old.Enabled && next.EnableEpoch == old.EnableEpoch {
		return ErrConflict
	}
	members := map[string]LifecycleMember{}
	for _, m := range old.Members {
		members[m.ClientID] = m
	}
	for _, m := range next.Members {
		prior, ok := members[m.ClientID]
		if !ok {
			continue
		}
		if number(m.MemberRevision) < number(prior.MemberRevision) || number(m.Window) < number(prior.Window) || number(m.Membership) < number(prior.Membership) {
			return ErrConflict
		}
		if m.MemberRevision == prior.MemberRevision && !reflect.DeepEqual(m, prior) {
			return ErrConflict
		}
		if m.ContractID == prior.ContractID {
			if number(m.Revision) < number(prior.Revision) || number(m.Period) < number(prior.Period) || number(m.Policy.Spent) < number(prior.Policy.Spent) {
				return ErrConflict
			}
		} else if m.Membership == prior.Membership {
			return ErrConflict
		}
	}
	return nil
}

// The caller selects the same peer, boot and inbound. An identical retry
// retains the original absolute cutoff. This comparison never grants access.
func (g LifecycleGrant) CheckPrevious(prior LifecycleGrant) error {
	if g.ClientID != prior.ClientID || g.Membership != prior.Membership || g.MemberRevision != prior.MemberRevision || g.EnableEpoch != prior.EnableEpoch || g.Window != prior.Window || number(g.LeaseSeq) < number(prior.LeaseSeq) || g.LeaseSeq == prior.LeaseSeq && g != prior {
		return ErrConflict
	}
	return nil
}

// An ACK must cover the immutable grant batch, including each absolute cutoff.
func (l LifecycleLease) CheckAck(sent LifecycleLease) error {
	if l.LifecyclePeer != sent.LifecyclePeer || l.InboundID != sent.InboundID || len(l.Grants) != len(sent.Grants) {
		return ErrConflict
	}
	byClient := make(map[string]LifecycleGrant, len(sent.Grants))
	for _, g := range sent.Grants {
		byClient[g.ClientID] = g
	}
	for _, g := range l.Grants {
		if byClient[g.ClientID] != g {
			return ErrConflict
		}
	}
	return nil
}

func (r LifecycleReceipts) CheckAck(sent LifecycleReceipts) error {
	if r.LifecyclePeer != sent.LifecyclePeer || len(r.Receipts) != len(sent.Receipts) {
		return ErrConflict
	}
	requested := make(map[usageKey]int64, len(sent.Receipts))
	for _, a := range sent.Receipts {
		requested[usageKey{a.ClientID, a.SourceID, a.StreamID, a.Window}] = number(a.Seq)
	}
	for _, a := range r.Receipts {
		if seq, ok := requested[usageKey{a.ClientID, a.SourceID, a.StreamID, a.Window}]; !ok || number(a.Seq) < seq {
			return ErrConflict
		}
	}
	return nil
}
