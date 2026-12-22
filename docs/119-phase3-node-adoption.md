# Phase 3 node adoption

[Design 119](119-client-renewal-state-machine.md) fixes the product decisions.
This implementation adds the node side of V1 and the master dispatch that
feeds it: enrollment, replica gates, per-link grant identity, authority
leases with fail-closed expiry, durable ACKs, full-payload storage and chunked
transfers, credential enforcement with the D7 restart bound, legacy writer
retirement per enrolled set and operator pairing. It adds no fleet rollout and
no operator UI.

Nothing activates on a stock deployment. A unit only adopts a peer when a
`replica_fence` row exists in `prepaired` or `enrolled` state with mode
`seeded` or `active`; leases are issued only in `active`; and a legacy-mode or
fenced peer leaves every legacy writer untouched.

## Reproduce

```sh
make dist-stub
go test -count=1 ./internal/lifecycle/... ./internal/xray -run 'Test'
go test -count=1 ./internal/web/controller -run 'TestLifecycle'
go test -count=1 ./internal/web/service -run 'TestEnforcement|TestRetirement|TestDispatch|TestPairing|TestPublishDesired'
go test -race -count=1 -shuffle=on ./internal/lifecycle/...
```

## What the node does

- `POST enroll` consumes a single-use nonce and binds this boot. A cached
  result answers an identical request-ID retry; a different request ID is a
  conflict. A restarted node re-binds its boot, revokes every lease and
  returns every inbound to pending, so no grant survives until a full resync.
  Before the core starts, a restart also empties the client list of every
  adopted inbound row, with or without at-rest encryption. Enrollment is
  answered once it is committed: an inbound that fails enforcement is logged
  and stays pending instead of refusing the peer.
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
  grant are all refused, and so is a link whose installed revision is older
  than the client's current one. A transport-only denial lifts on a fresh
  lease; a local emergency stop and a policy stop never do.
- A latched `deadline_expired` denial lifts on every inbound of the client when
  an apply brings a newer member revision whose own and parent deadlines are
  live on the enforcement clock. An equal or older revision never lifts it, and
  no revision lifts a local emergency stop.
- The newest measurement is kept per `(authority, target)`. One authority's
  traffic cannot invalidate another's grants, and a grant echoing another
  peer's measurement is refused. Entries past their ten-second life are
  dropped.
- Only a verdict on the message is final. 403, 409 and 422 mean the panel read
  its state and refused; a storage failure anywhere, including the pairing
  lookup, answers 503, which the master retries with backoff.
- `GET snapshot` reports applied generations, per-link enforcement status and
  durably committed final receipts from persisted rows only, plus a fresh
  boot-scoped clock measurement. `POST receipts` records the highest committed
  sequence per usage key and refuses an older one.
- Chunked applies stage one transfer per peer on private disk, reject a part
  that disagrees with the staged transfer, sweep expired transfers and install
  only the fully assembled payload whose bytes match the bound hash.
- A five-second job fails closed: an expired lease or a passed deadline
  latches a local denial even when no authority message arrives.
- Parent death: on Linux the core is started from a dedicated OS thread that
  lives for the child's lifetime with the parent-death signal armed before
  exec. `xray.ProbeParentDeath` re-executes this binary in a probe role, kills
  the spawning process and requires the child to disappear within five
  seconds.

## Enforcement and D7

Enforcement resolves the local inbound row for an authority incarnation,
removes only revoked credentials, installs granted ones and verifies the
result against the running core. The persisted row carries only currently
granted credentials, so a restart can never re-grant a revoked one. An
unrelated inbound with the same tag is never hijacked, and an unconfirmed
removal is reported as pending with an unknown drain state, never as a settled
denial.

The settings row of an adopted inbound is the only source of its users: a
restart config reads it instead of the legacy client tables, also while the
peer is fenced, so rows left by `x-ui migrate` cannot revive a withdrawn
credential. While the peer is enrolled, the enable flag of a leftover local usage
row does not affect a grant either. A retag onto a taken tag keeps the old tag,
applies the rest and stays pending.

Enforcement never changes or deletes a local client, its links or its usage. Any
local row that already holds a member's email blocks a first adoption. On a bound
inbound a local client is the member itself when it is attached to that inbound
alone and holds the same protocol credential. Any other client, and a usage row
without a client, withholds only that member as `email_conflict`; every withdrawal
and every other grant still applies. An entry that enforcement installed itself is
exempt, so a credential rotation does not interrupt a served member. If that
member later loses its grant while a local row still holds the old credential,
the next grant reports `email_conflict`.

An `email_conflict` clears in one of two ways: the authority gives the member
another email, or the peer is fenced, the local client is renamed or deleted
together with its usage row, and the peer is paired again. The local client
cannot be changed while the peer is enrolled.

Enrollment returns every bound inbound of the peer to pending in its own
transaction. A local client that was added to one while the peer was fenced
therefore stops serving at the next enforcement, and its rows stay.

When an email passes from a removed client to another one, the running
credential is always removed and added again. The removed link then counts as
withdrawn, drains once and settles.

A withdrawal from serving schedules the approved D7 behaviour: an immediate
shared-core restart when `RestartXrayOnClientDisable` is on, otherwise a
coalesced deadline on a dedicated one-second timer that no later edit or
re-grant can postpone. Panel stalls are outside this bound.

A failed kill latches an unconfirmed denial and stops retrying. It is logged as
an error, its drains stay `pending`, and time alone never kills again. A later
withdrawal or failed removal, including one that enforcement registers again
for the same link, re-arms one attempt; a confirmed stop then clears the latch
and completes every retained drain. A failed start after a confirmed stop is
not an unconfirmed denial: the drains stay due and the restart is retried. Both
paths share one backoff, from one second doubling to thirty, counted from the
end of the failed attempt.

## Retirement per enrolled set

Legacy writers refuse an adopted inbound or client while the owning fence is
`enrolled` in a `seeded` or `active` unit: inbound update and delete, client
create, update, delete, attach, detach and the bulk enable, adjust, delete and
attach paths. Automatic purge, auto-renew, invalid-client disable, cross-panel
usage pushes and delayed start skip adopted rows instead of failing a whole
batch. A local client that is also attached elsewhere keeps its delayed start and
renewal there. A `prepaired`, `fenced` or legacy-mode peer retires nothing, so
removing or fencing a pairing restores legacy behaviour for that unit and leaves
every other unit untouched. The exception is `x-ui migrate`: it skips every bound
inbound, fenced peers included, so it never derives client rows from one.

Client settings commits, inbound saves, the enable switch and inbound deletion
check this again inside their write transaction, so a write that began before
enrollment cannot commit after it. Client writes, inbound saves and the enable
switch also hold the inbound's lock until their core change is done, and
enforcement of a bound inbound waits for that lock.

A removed client's email stays guarded until its credential is confirmed gone
and its drain is complete, and as long as another live link carries it. A
deleted inbound is unbound at the same point: its disabled row becomes an
ordinary local one that the admin can delete. Deleting a bound row clears the
binding in the same transaction, so a reused row ID never points a guard or
the enforcer at an unrelated inbound.

## Master dispatch

`PublishDesired` stores the next full payload for a target inbound with a
strictly increasing generation. `RenewalDispatcher.Sync` dispatches due
deliveries, settles an acknowledged generation only when the peer confirms a
non-pending runtime state, and applies the readback rules on a conflict: a
superseded generation is dropped without churn, an already applied digest
settles, and a peer that is ahead of committed state is blocked for review.
A blocked or refusing peer gets no leases for any inbound. A payload the peer
rejects as invalid parks only its own inbound until the desired state changes.
Retries use jittered exponential backoff from one to sixty seconds.

Only an explicit status is a verdict, whatever its body looks like: 403 or 501
blocks the target, and 422 to an apply parks that payload. So does a payload
that fails the master's own encoder, which applies the same rules as the node.
A 422 to a snapshot or lease never blocks. A 409 leads to the readback even
without a body, and so does a 2xx that reports a newer generation of the same
inbound, which is how a node answers an apply it ignored.

An answer counts only for the request it belongs to. Every write it causes is
one statement that requires the authority and epoch of the request in
`master_peer` and its generation and digest in `desired_inbound`, or its
sequence and grant key in `master_lease`. An answer that arrives after a new
pairing or generation changes nothing. A clock measurement counts only for the
peer tuple and boot it was taken from. Only content of the current, enrolled
pairing is dispatched, and `PublishDesired` refuses content of any other
pairing. Every row is read again right before it is sent. A pass serves only the
pairing it started with. The job reads node, authority and epoch together, and
its connection refuses a call for another pairing and ends the pass. So a
re-paired target never reaches its old node.

Any other answer that cannot be used is `ErrLifecycleReply`: a 2xx that does
not decode, has the wrong shape or status, is content-encoded or oversized,
names another peer or does not match the request, and a 409 about another peer
or inbound. It acknowledges, parks and blocks nothing. The apply is retried with
backoff, and a lease batch is neither split nor counted as refused.

Each sync renews the leases of settled inbounds first, then dispatches due
deliveries and returns to the leases whenever five seconds pass in between. A
failure in one phase or inbound never skips the others.

Undelivered inbounds of a target wait in one queue, kept in memory. An inbound
joins at the tail when it is first seen unacknowledged and returns there after
its turn, whether the node confirmed, stayed pending, failed or timed out. A new
generation keeps the place, and so does an inbound that waits out its backoff.
Each gets at most one turn per pass. A delivery cut off by the end of the pass
had no turn: it stays first and gets no backoff.

On a slow node the leases alone can fill a pass. If no due delivery got its turn,
the next pass leads with exactly one, which counts as a turn even if it runs out
of time, and renews the leases afterwards. A delivery starts behind leases only
if the pass has more time left than the last delivery took, or than the
ten-second request timeout while none was timed. Otherwise the time goes to the
oldest leases. A lease is not issued either when the pass cannot outlast the
request, because issuing moves it to the end of the queue. In simulation, with
one second per request, no lease lapses while renewing all of them fills a whole
pass and a delivery takes up to eight seconds, or while they take 13 seconds and
every delivery times out after ten. Beyond that a node is too slow for its
number of inbounds, and leases can lapse.

Lease issuance persists sequence and issuance time before dispatch and never
re-dates a queued lease. It renews a confirmed lease once per five-second tick
and caps each grant at the applicable deadlines. An unconfirmed grant is
repeated byte for byte only while its clock measurement is the newest one. The
node refuses it afterwards, so the master issues the next sequence instead,
which also supersedes a grant whose reply was lost.

The node accepts a measurement for ten seconds. The master requires an ordered
offset interval inside two seconds and pulls a snapshot when its measurement is
older than five seconds, also in the middle of a pass. Every apply or snapshot
request invalidates the previous measurement, because the node may have
replaced it even when the reply is lost.

One lease request carries up to 256 grants of one inbound, half the protocol
limit and far below the 4 MiB body cap. Requests go out by nearest cutoff. An
unconfirmed lease counts from its last attempt, so a request that keeps getting
lost cannot hold the head of the queue. The node installs a request
all-or-nothing. After a refusal the master retries once with a fresh
measurement, then halves the batch after the other inbounds had their turn,
with at most 64 extra requests per pass. A grant refused on its own leaves the
shared batches. It is probed separately with a new sequence after 5 to 60
seconds, or rejoins them when its grant key changes.

The dispatch job starts every target on its own and never waits for one, so a
dead node cannot make cron skip a tick. Eight slots bound the local work and
are released during network waits. A target stops after 14 seconds, just before
the third tick, so its next pass starts on that tick instead of one later. It
never runs twice at once. `PairTarget` and `PairAuthority` are the operator
provisioning steps; they create pairing state and grant no authority.

The master dispatcher accepts single-body applies below 8 MiB. Sending
larger transfers from the master is deferred. The node supports receiving
staged transfers up to 64 MiB. Provisioning does not automate enrollment,
track peer boot changes or publish a resync. An operator must establish the
current boot and enrolled peer before dispatching leases. A higher pairing
epoch clears old desired deliveries and leases on the master.

Lease sequences belong to one pairing epoch. `PairAuthority` withdraws every
grant of the closed epoch and restarts the replica's sequences in the same
transaction, matching the master, whose lease rows are gone. A grant from the
closed epoch cannot be replayed: the fence refuses its envelope, and its
measurement is not current. Generation, membership, revision, window and
receipt watermarks are kept, so the master must publish above them.

## Gates not claimed

- **Usage byte reports.** The node emits no usage reports and the master
  settles none. The Phase 2 authority still runs only in shadow, so there are
  no live cursors to settle into; emitting node reports without a settlement
  path would leave unsettled bytes behind, so neither half is wired.
- **Cutover backfill and seed ACKs.** Pairing and enrollment exist; the
  barrier, legacy inventory backfill and the `seeded` to `active` transition
  do not, because they write authority rows that this binary still refuses to
  open.
- **Operator API and UI.** Pairing is a service-level step; no route, no
  generated schema and no locale entry is added.
- **Minimum reader, mixed binaries, backup and restore drills, real-core
  denial, node e2e, scale and canary evidence** remain external gates.
