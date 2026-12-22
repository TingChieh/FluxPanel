package service

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

func execAll(t *testing.T, statements ...string) {
	t.Helper()
	for _, sql := range statements {
		if err := database.GetDB().Exec(sql).Error; err != nil {
			t.Fatal(err)
		}
	}
}

// inEpoch rebuilds a payload for another pairing epoch.
func inEpoch(t *testing.T, a lc.LifecycleApply, epoch string) lc.LifecycleApply {
	t.Helper()
	a.Lifecycle.Epoch = epoch
	var err error
	if a.Digest, err = a.ConfigDigest(); err != nil {
		t.Fatal(err)
	}
	return a
}

// pairAgain moves target B to a second, empty node under epoch 5.
func pairAgain(t *testing.T, r *storeRPC) {
	t.Helper()
	if err := PairTarget(8, "B", "M", 5, "next", r.now); err != nil {
		t.Fatal(err)
	}
	execAll(t, "UPDATE master_peer SET enrolled=1", "UPDATE replica_fence SET pairing_state='fenced'",
		"DELETE FROM replica_link", "DELETE FROM replica_member", "DELETE FROM replica_inbound")
	token := int64(1)
	if err := PairAuthority("M", "B", 5, "bearer", &token, nil, "next", r.now); err != nil {
		t.Fatal(err)
	}
	execAll(t, "UPDATE replica_fence SET mode='active'")
	if _, err := r.store.Enroll(lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "5", TargetID: "B", RequestID: "r2", Nonce: "next", Capability: lc.Capability}, r.now, r.now); err != nil {
		t.Fatal(err)
	}
}

// A request of epoch 4 is in flight while the target is paired again and the
// same generation is published for epoch 5. Whatever the answer says, it is
// about the old pairing.
func TestDispatchLateAnswerLeavesTheNewPairingAlone(t *testing.T) {
	for _, tc := range []struct {
		name string
		// settled starts with an inbound that only owes leases.
		settled bool
		// arm places the re-pairing inside one request and picks its answer.
		arm func(t *testing.T, r *storeRPC, repair func())
	}{
		{"refused apply", false, func(_ *testing.T, r *storeRPC, repair func()) {
			r.sendApply = func() error { repair(); return lc.ErrRefused }
		}},
		{"invalid apply", false, func(_ *testing.T, r *storeRPC, repair func()) {
			r.sendApply = func() error { repair(); return lc.ErrInvalid }
		}},
		{"lost apply", false, func(_ *testing.T, r *storeRPC, repair func()) {
			r.sendApply = func() error { repair(); return errLost }
		}},
		{"confirmed apply", false, func(_ *testing.T, r *storeRPC, repair func()) {
			r.replyApply = func() error { repair(); return nil }
		}},
		{"refused readback", false, func(_ *testing.T, r *storeRPC, repair func()) {
			r.conflict = true
			r.sendSnapshot = func() error { repair(); return lc.ErrRefused }
		}},
		{"lost readback", false, func(_ *testing.T, r *storeRPC, repair func()) {
			r.conflict = true
			r.sendSnapshot = func() error { repair(); return errLost }
		}},
		{"readback ahead", false, func(t *testing.T, r *storeRPC, repair func()) {
			r.conflict = true
			if _, err := r.store.Apply(desiredInbound(t, "i1", "9", "c1"), r.now); err != nil {
				t.Fatal(err)
			}
			r.replySnapshot = func() error { repair(); return nil }
		}},
		{"confirming readback", false, func(t *testing.T, r *storeRPC, repair func()) {
			r.conflict = true
			if _, err := r.store.Apply(desiredInbound(t, "i1", "1", "c1"), r.now); err != nil {
				t.Fatal(err)
			}
			if err := r.store.Confirm("M", "B", "i1", 1, "ready", nil); err != nil {
				t.Fatal(err)
			}
			r.replySnapshot = func() error { repair(); return nil }
		}},
		{"refused measurement", true, func(_ *testing.T, r *storeRPC, repair func()) {
			r.sendSnapshot = func() error { repair(); return lc.ErrRefused }
		}},
		{"refused lease", true, func(_ *testing.T, r *storeRPC, repair func()) {
			r.sendLease = func() error { repair(); return lc.ErrRefused }
		}},
		{"confirmed lease", true, func(_ *testing.T, r *storeRPC, repair func()) {
			r.replyLease = func() error { repair(); return nil }
		}},
	} {
		for _, sameDigest := range []bool{false, true} {
			name := tc.name
			if sameDigest {
				name += " with an equal digest"
			}
			t.Run(name, func(t *testing.T) {
				d, r, _ := dispatchFixture(t)
				r.confirm = true
				old := desiredInbound(t, "i1", "1", "c1")
				if tc.settled {
					settleClients(t, d, r, map[string][]string{"i1": {"c1"}})
				} else if err := d.PublishDesired(old); err != nil {
					t.Fatal(err)
				}
				next := inEpoch(t, old, "5")
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				repaired := false
				tc.arm(t, r, func() {
					repaired = true
					pairAgain(t, r)
					if err := d.PublishDesired(next); err != nil {
						t.Fatal(err)
					}
					_, key, err := leaseKey(next, next.Lifecycle.Members[0])
					if err != nil {
						t.Fatal(err)
					}
					// The first lease of the new epoch reuses sequence one.
					if err = database.GetDB().Exec("INSERT INTO master_lease VALUES('B','i1','c1',?,1,?,?,'m','{}',0)", key, r.now, r.now+leaseDurationMS).Error; err != nil {
						t.Fatal(err)
					}
					if sameDigest {
						// The digest happens to cover the epoch; the fence must not need it.
						if err = database.GetDB().Exec("UPDATE desired_inbound SET digest=?", old.Digest).Error; err != nil {
							t.Fatal(err)
						}
					}
					// The connection was opened for epoch 4, so nothing else leaves on it.
					stop := func() error { cancel(); return context.Canceled }
					r.sendApply, r.sendLease, r.sendSnapshot = stop, stop, stop
					r.replyApply, r.replyLease, r.replySnapshot = nil, nil, nil
				})
				_ = d.Sync(ctx, "B", r)
				if !repaired {
					t.Fatal("the armed request was never sent")
				}
				if n := countRows(t, "SELECT count(*) FROM desired_inbound WHERE ack_generation=0 AND retry_at_ms=0 AND retry_count=0"); n != 1 {
					t.Fatalf("the late answer reached the new row: ack %d, retry at %d after %d tries", countRows(t, "SELECT ack_generation FROM desired_inbound"),
						countRows(t, "SELECT retry_at_ms FROM desired_inbound"), countRows(t, "SELECT retry_count FROM desired_inbound"))
				}
				if n := countRows(t, "SELECT count(*) FROM master_lease WHERE acknowledged=1"); n != 0 {
					t.Fatal("the late answer confirmed a lease of the new epoch")
				}
				if sameDigest {
					return
				}
				execAll(t, "DELETE FROM master_lease")
				r.sendApply, r.sendLease, r.sendSnapshot = nil, nil, nil
				syncTarget(t, d, r)
				if _, ack := ackOf(t, "B", "i1"); ack != 1 || leasedLinks(t, r.now) != 1 {
					t.Fatalf("the new pairing did not converge: ack %d, %d leases", ack, leasedLinks(t, r.now))
				}
			})
		}
	}
}

// A measurement is only as good as the boot, epoch and node it was taken from.
func TestDispatchMeasuresEveryPairingItself(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	settleClients(t, d, r, map[string][]string{"i1": {"c1"}})
	syncTarget(t, d, r)
	pairAgain(t, r)
	next := inEpoch(t, desiredInbound(t, "i1", "1", "c1"), "5")
	if err := d.PublishDesired(next); err != nil {
		t.Fatal(err)
	}
	if _, err := r.store.Apply(next, r.now); err != nil {
		t.Fatal(err)
	}
	d.settle(next)
	measured := 0
	r.sendSnapshot = func() error { measured++; return nil }
	r.now += 1000
	r.leases = nil
	syncTarget(t, d, r)
	if len(r.leases) != 1 || measured != 1 {
		t.Fatalf("%d leases after %d measurements of the new pairing", len(r.leases), measured)
	}
}

func TestPublishDesiredRefusesAReplacedPairing(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	old := desiredInbound(t, "i1", "7", "c1")
	pairAgain(t, r)
	if err := d.PublishDesired(old); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("content of epoch 4 published into epoch 5: %v", err)
	}
	// The stale generation 7 would otherwise shut out every new one below it.
	if err := d.PublishDesired(inEpoch(t, desiredInbound(t, "i1", "1", "c1"), "5")); err != nil {
		t.Fatal(err)
	}
	stray := inEpoch(t, desiredInbound(t, "i2", "1", "c1"), "5")
	stray.Lifecycle.AuthorityID = "N"
	stray = inEpoch(t, stray, "5")
	if err := d.PublishDesired(stray); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("content of another authority published: %v", err)
	}
}

// An unenrolled peer refuses everything. That is no verdict to remember.
func TestDispatchWaitsForEnrollment(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	r.confirm = true
	execAll(t, "UPDATE master_peer SET enrolled=0", "UPDATE replica_fence SET pairing_state='fenced'")
	if err := d.PublishDesired(desiredInbound(t, "i1", "1", "c1")); err != nil {
		t.Fatal(err)
	}
	applies := 0
	r.sendApply = func() error { applies++; return nil }
	syncTarget(t, d, r)
	if applies != 0 {
		t.Fatal("sent a payload to a peer that had not enrolled")
	}
	execAll(t, "UPDATE master_peer SET enrolled=1", "UPDATE replica_fence SET pairing_state='enrolled'")
	r.now += 5000
	syncTarget(t, d, r)
	if _, ack := ackOf(t, "B", "i1"); ack != 1 || applies != 1 {
		t.Fatalf("not delivered after enrollment: ack %d after %d applies", ack, applies)
	}
}

// Within one pairing, losing a superseded generation must not delay the next.
func TestDispatchLostRequestLeavesANewerGenerationAlone(t *testing.T) {
	d, r, _ := dispatchFixture(t)
	if err := d.PublishDesired(desiredInbound(t, "i1", "1", "c1")); err != nil {
		t.Fatal(err)
	}
	r.sendApply = func() error {
		r.sendApply = nil
		if err := d.PublishDesired(desiredInbound(t, "i1", "2", "c1")); err != nil {
			t.Fatal(err)
		}
		return errLost
	}
	syncTarget(t, d, r)
	if n := countRows(t, "SELECT count(*) FROM desired_inbound WHERE generation=2 AND retry_at_ms=0 AND retry_count=0"); n != 1 {
		t.Fatalf("generation 2 retries at %d", countRows(t, "SELECT retry_at_ms FROM desired_inbound"))
	}
}

// Every row is read again right before it is sent: what the pass saw when it
// began may be superseded, or belong to a node this connection does not reach.
func TestDispatchSendsOnlyWhatIsStillWanted(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, d *RenewalDispatcher, r *storeRPC)
		want   string
	}{
		{"superseded", func(t *testing.T, d *RenewalDispatcher, _ *storeRPC) {
			if err := d.PublishDesired(desiredInbound(t, "i2", "2", "c2")); err != nil {
				t.Fatal(err)
			}
		}, "[i1/4/1 i2/4/2]"},
		{"paired again", func(t *testing.T, d *RenewalDispatcher, r *storeRPC) {
			pairAgain(t, r)
			if err := d.PublishDesired(inEpoch(t, desiredInbound(t, "i2", "1", "c2"), "5")); err != nil {
				t.Fatal(err)
			}
		}, "[i1/4/1]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, r, _ := dispatchFixture(t)
			for _, id := range []string{"i1", "i2"} {
				if err := d.PublishDesired(desiredInbound(t, id, "1", "c"+id[1:])); err != nil {
					t.Fatal(err)
				}
			}
			rpc := &recordingRPC{storeRPC: r}
			r.sendApply = func() error { r.sendApply = nil; tc.change(t, d, r); return errLost }
			if err := d.Sync(t.Context(), "B", rpc); err != nil {
				t.Fatal(err)
			}
			if got := fmt.Sprint(rpc.applies); got != tc.want {
				t.Fatalf("sent %s, want %s", got, tc.want)
			}
		})
	}
}

// recordingRPC notes inbound, epoch and generation of every apply.
type recordingRPC struct {
	*storeRPC
	applies []string
}

func (r *recordingRPC) LifecycleApply(ctx context.Context, a lc.LifecycleApply) (lc.LifecycleSnapshot, error) {
	r.applies = append(r.applies, a.Lifecycle.InboundID+"/"+a.Lifecycle.Epoch+"/"+a.Lifecycle.Generation)
	return r.storeRPC.LifecycleApply(ctx, a)
}
