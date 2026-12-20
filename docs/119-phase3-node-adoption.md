# Phase 3 node adoption

[Design 119](119-client-renewal-state-machine.md) fixes the product decisions.
This implementation adds the **node side** of V1: enrollment, replica gates,
per-link grant identity, authority leases with fail-closed expiry, durable
ACKs, full-payload storage and snapshot settlement. It adds no master
authority, no operator API and no fleet rollout.

Nothing activates on a stock deployment. A unit only adopts a peer when a
`replica_fence` row exists in `prepaired` or `enrolled` state with mode
`seeded` or `active`; leases are issued only in `active`. Creating that row is
an operator cutover step that this phase does not ship.

## Reproduce

```sh
make dist-stub
go test -count=1 ./internal/lifecycle/... ./internal/xray -run 'Test'
go test -count=1 ./internal/web/controller -run 'TestLifecycle'
go test -race -count=1 -shuffle=on ./internal/lifecycle/...
```

## What the node does

- `POST enroll` consumes a single-use nonce and binds this boot. A cached
  result answers an identical request-ID retry; a different request ID is a
  conflict. A restarted node re-binds its boot, revokes every lease and
  returns every inbound to pending, so no grant survives until a full resync.
- `POST apply` installs one full inbound payload. Configuration and its inline
  leases commit in one transaction. The payload is authoritative for the whole
  inbound: every absent link is erased whether or not it was repeated as a
  removal hint. A lower generation is ignored and reported, an identical
  generation and digest returns durable status and still processes leases, and
  an equal version with different content, a lower window or spent, or a
  contract change at an equal membership fences the target for review.
- Grant identity is `(authority, epoch, target, boot, inbound, enableEpoch,
  client, membership, memberRevision, window)`. An unchanged key keeps its
  credential, lease and drain evidence across a sibling-only generation
  change; a new key revokes the lease but keeps the sequence high watermark.
  A reattach over a tombstone needs a fresh membership or member revision.
- `POST lease` refreshes installed keys only. A repeated sequence with
  identical bytes settles without extending the cutoff; a reused sequence with
  different bytes, an older sequence, a foreign measurement and an expired
  grant are all refused. A transport-only denial lifts on a fresh lease; a
  local emergency stop and a policy stop never do.
- `GET snapshot` reports applied generations, per-link enforcement status and
  durably committed final receipts from persisted rows only, plus a fresh
  boot-scoped clock measurement. `POST receipts` records the highest committed
  sequence per usage key and refuses an older one.
- A five-second job fails closed: an expired lease or a passed deadline
  latches a local denial and withdraws the link even when no authority message
  arrives.
- Parent death: on Linux the core is started from a dedicated OS thread that
  lives for the child's lifetime with the parent-death signal armed before
  exec. `xray.ProbeParentDeath` re-executes this binary in a probe role, kills
  the spawning process and requires the child to disappear within five
  seconds.

## Gates not claimed

- **Credential enforcement wiring.** The state machine persists desired state
  and pending work, and `replica.Teardown` implements the D7 restart rules
  (immediate with `RestartXrayOnClientDisable`, otherwise coalesced to the
  earliest outstanding deadline and never postponed). Neither is yet driven
  from the runtime: mapping an authority inbound incarnation to this panel's
  local inbound row and client rows is not implemented, so no credential is
  removed and no restart is scheduled by this phase.
- **Master dispatch and lease issuance.** `desired_inbound` has no live
  producer, because the Phase 2 authority still runs only in shadow.
- **Chunked transfers.** `POST apply` refuses a chunk envelope with 501
  rather than applying a prefix.
- **Node-side usage collection.** Snapshots carry no byte reports; the
  accumulator that would freeze outstanding batches per stream and window is
  not implemented.
- **Legacy writer retirement.** No legacy writer is retired, because no
  enrolled set exists to retire. The Phase 1 reader fence now admits replica
  rows, which this binary writes, and still refuses authority rows.
- **Cutover, pairing provisioning, minimum reader, mixed binaries, backup and
  restore drills, real-core denial, scale and canary evidence** remain
  external gates.
