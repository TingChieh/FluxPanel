package service

import (
	"context"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// enforcedRPC answers an apply the way the HTTP route does: enforce, then report.
type enforcedRPC struct {
	*storeRPC
	t        *testing.T
	enforcer *ReplicaEnforcer
}

func (r enforcedRPC) LifecycleApply(ctx context.Context, a lc.LifecycleApply) (lc.LifecycleSnapshot, error) {
	out, err := r.storeRPC.LifecycleApply(ctx, a)
	if err != nil {
		return out, err
	}
	if err = r.enforcer.Enforce(ctx, r.now); err != nil {
		r.t.Fatal(err)
	}
	applied, err := r.store.Applied("M", "B", a.Lifecycle.InboundID)
	if err != nil {
		r.t.Fatal(err)
	}
	out.Applied = []lc.LifecycleApplied{applied}
	return out, nil
}

// Stopping one client drains its sessions for up to 30s; its sibling's 28s lease must not lapse.
func TestStoppedClientDrainKeepsItsSiblingLeased(t *testing.T) {
	for _, lostReply := range []bool{false, true} {
		name := "confirmed"
		if lostReply {
			name = "lost apply reply"
		}
		t.Run(name, func(t *testing.T) {
			d, r, store := dispatchFixture(t)
			core := &accountCore{inbounds: map[string]xray.InboundConfig{}, users: map[string]map[string]map[string]any{}}
			enforcer, err := NewReplicaEnforcer(store, core, core, false)
			if err != nil {
				t.Fatal(err)
			}
			rpc := enforcedRPC{r, t, enforcer}
			publish := func(generation string, stop bool) {
				a := desiredInbound(t, "i9", generation, "c1", "c2")
				a.Inbound.Settings = `{"clients":[{"email":"c1@x","enable":true,"totalGB":1000,"id":"0b6d5c2e-7c1a-4f4e-9d3b-000000000001"},{"email":"c2@x","enable":true,"totalGB":1000,"id":"0b6d5c2e-7c1a-4f4e-9d3b-000000000002"}]}`
				if stop {
					a.Inbound.Settings = `{"clients":[{"email":"c1@x","enable":false,"totalGB":1000,"id":"0b6d5c2e-7c1a-4f4e-9d3b-000000000001"},{"email":"c2@x","enable":true,"totalGB":1000,"id":"0b6d5c2e-7c1a-4f4e-9d3b-000000000002"}]}`
					m := &a.Lifecycle.Members[0]
					m.Allow, m.MemberRevision = false, "2"
					m.Stops = []lc.LifecycleStop{{Reason: lc.Manual, Scope: "member", Since: "2"}}
				}
				if a.Digest, err = a.ConfigDigest(); err != nil {
					t.Fatal(err)
				}
				if err = d.PublishDesired(a); err != nil {
					t.Fatal(err)
				}
			}
			pass := func() {
				if err := d.Sync(t.Context(), "B", rpc); err != nil {
					t.Fatal(err)
				}
				for range 5 {
					if err := enforcer.Enforce(t.Context(), r.now); err != nil {
						t.Fatal(err)
					}
					r.now += 1000
				}
			}
			publish("1", false)
			pass()
			pass()
			if n := leasedLinks(t, r.now); n != 2 {
				t.Fatalf("%d clients serve before the stop, want 2", n)
			}
			publish("2", true)
			if lostReply {
				r.replyApply = func() error { r.replyApply = nil; return errLost }
			}
			for tick := range 10 {
				pass()
				var live int64
				if err := database.GetDB().Raw("SELECT count(*) FROM replica_link WHERE client_id='c2' AND cutoff_ms>?", r.now).Scan(&live).Error; err != nil {
					t.Fatal(err)
				}
				if ack, _ := ackOf(t, "B", "i9"); live != 1 || core.users["t"]["c2@x"] == nil {
					t.Fatalf("tick %d: the sibling was cut off (live %d, ack %d, users %v)", tick, live, ack, core.users)
				}
			}
		})
	}
}
