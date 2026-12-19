# 119 · Client renewal and lifecycle state machine

**Proposed for owner review.** Design only, based on `main` at
`c7edc34b00d80431ab43f16e0b69c3175e49ff0f`. [PR #82](https://github.com/TingChieh/FluxPanel/pull/82)
is frozen at `3067f677ced0f4bea134153b9c832de1d40dfca9`. Use its failures as
regression cases. Start each implementation phase from reviewed mainline work.

**Decision proposed** — One panel commits each contract's renewal, even when
all its inbounds are remote. Replicas enforce a complete, versioned decision
and report their own bytes. Changing access, buying periods and clearing usage
are three different operations. A disconnected replica can lose availability.
It cannot extend its own deadline or consume another allowance.

Read §2 for decisions needing approval, §§3–6 for the implementation contract,
§7 for cutover and recovery, and §§8–10 for the review record, tests and delivery.

## 1. Failure model on main

| Path in `internal/web/`                                                                      | What can go wrong                                                                                                                                                                                                                                                                                                                                                         |
| -------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `web.go`, `job/xray_traffic_job.go`, `service/inbound_traffic.go`                            | Both traffic jobs have a five-second cadence. Local maintenance depends on collection. `autoRenewClients` selects unbound clients with a local link via `client_inbounds`. `autoRenewAccounts` handles parents. `disableInvalidClients` then sees expired remote-only rows too.                                                                                           |
| `service/inbound_disable.go`, `inbound_traffic_apply.go`, `job/node_traffic_sync_job.go`     | A master can push disabled T0 just after a node bought T1. Reconcile, queued resets and pull run in that order. A dirty or just-pushed snapshot can temporarily freeze adoption. The stale push changes expiry without carrying consumed count. With cap 1 the paid window can be lost. With cap 2 the same boundary can cost twice. Node-first success is also possible. |
| `service/inbound_node.go`, `inbound_node_claims.go`                                          | A seen baseline, counter dip or count change, settings and expiry inform renewal adoption. A dip may be a reset and a future date may be a stale edit. Adopting one node's counters can replace other sources' usage.                                                                                                                                                     |
| `service/inbound_traffic.go`, `client_groups.go`, `client_account.go`, `node_reset_queue.go` | Ordinary enabled mixed renewals can miss remote dirty marking. Zeroing a client without shifting its group baseline erases group history even locally. An email-only reset replay can erase bytes already collected in the new period. Account reset has useful transactional patterns but its unversioned reset cannot establish which window a node holds.              |
| `service/client_bulk.go`, `client_inbound_apply.go`, `runtime/remote.go`                     | `UpdateUser` sends one client. `AddUser` and `RemoveUser` dispatch full updates. `AdvancePushedInbound` can advance the cached fingerprint after a partial call. A reused `runtime.Manager` can skip a required full reconcile.                                                                                                                                           |

In `lifecycleDisabledEmails`, both depletion and `updated_at >= expiry` rounded
to seconds can classify a deliberate stop as automatic. An operator can stop
an already depleted client, edit it after expiry, or revoke it at the exact
previous billing midnight. These histories can produce identical rows.
`auto_disabled` also carries account history. None identifies the deciding
actor, period or permission to resume. Calendar alignment loses even more
information because many instants map to one midnight.

The successive `renewalHeld`, `renewalAutoStopped` and `renewalBlocked` lists
in #82 relied on every sender classifying every disabled row the same way.
Absence could mean release, old peer, filtered manual stop or partial write.
A two-minute hold cannot decide which writer paid, recover lost bytes or
order a revocation. Adding another flag still leaves two renewal writers.

## 2. Open owner decisions

These are **product choices requiring explicit owner approval**. The rest of
this proposal uses the recommended column so the alternatives have observable
costs. Record approval or amend the affected rows and tests **before
implementation**. The Phase 1 schema and protocol encode D3, D4, D6, D7, D8 and
D10. Obtain explicit owner approval for D3, D4, D6 and D8 before Phase 1, and
for D1–D11 before Phase 2; D7 and D10 are already approved. Any earlier work
depending on another decision must obtain that approval first. Record each
chosen value, reviewer and date. Unresolved choices block affected work.

The owner approved D7 and D10 as written on 2026-12-20. D1–D6, D8, D9 and D11
remain **unapproved** and still block the phases that depend on them.

| ID                       | Recommended semantics                                                                                                                                                               | Consequence or alternative requiring a decision                                                                                                                             | Status                        |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------- |
| D1 · Pauses              | Manual stop and disabled account suspend automatic purchase. Expired pauses require an explicit new deadline or confirmed catch-up on resume.                                       | Changes cases where main advances a disabled client. Continuing paid time while paused would consume allowances.                                                            | Unapproved                    |
| D2 · Missed periods      | Charge one per elapsed boundary only if the entire catch-up reaches a live period. No partial charge. Paid time follows the calendar even during an outage of serving nodes.        | Main can spend the remaining cap while still expired. Charging only for delivered service would require a different billing anchor and confirmation protocol.               | Unapproved                    |
| D3 · Disconnection       | Require renewable 30-second authority leases on managed replicas, refreshed every 5 seconds. Budget 2 seconds for clock uncertainty.                                                | A partition interrupts service even on unlimited plans. Longer leases extend exposure to undelivered stops. Immediate remote revocation under partition cannot be promised. | Unapproved                    |
| D4 · Account membership  | Keep child limits as additional restrictions. Parent alone buys periods. Unbind leaves a manual stop pending a reviewed standalone plan.                                            | Unbinding may interrupt access. Automatically restoring an earlier standalone plan risks reviving a revoked credential.                                                     | Unapproved                    |
| D5 · Legacy and repairs  | Quarantine ambiguous stops and unsupported shared ownership. Require reviewed evidence for credits or release.                                                                      | Operators must resolve exceptions. Inferring automatic stops would reduce work at the cost of possible access restoration.                                                  | Unapproved                    |
| D6 · Quota enforcement   | Master aggregates sampled usage. Replicas enforce local limits and grant denial. No replica global overlay.                                                                         | Concurrent sources may overshoot. Strict ceilings require byte reservations and data-plane enforcement.                                                                     | Unapproved                    |
| D7 · Session teardown    | Revoke credentials immediately. For actual withdrawals restart the shared core immediately if `RestartXrayOnClientDisable` is on, otherwise coalesce for at most 30 seconds (§6.2). | This overrides indefinite drain when off. All co-hosted sessions drop on restart. No stall guarantee.                                                                       | **Owner-approved 2026-12-20** |
| D8 · Account attribution | Charge only bytes earned while bound. Preserve prior contributions until parent reset or renewal.                                                                                   | Prior standalone and intervening usage do not follow a client into an account.                                                                                              | Unapproved                    |
| D9 · Bulk deletion       | Allow only terminal exhausted or unscheduled expired standalone clients with settled usage (§4.2).                                                                                  | Quota-only and truncated stops require explicit review.                                                                                                                     | Unapproved                    |
| D10 · Maintenance        | Keep D3 fixed with no maintenance extension. Drain or announce downtime before master work.                                                                                         | At most 28 seconds of nominal usable lease remain after issue, less after transit or missed refreshes. Longer maintenance denies new connections and can trigger D7.        | **Owner-approved 2026-12-20** |
| D11 · Disabled nodes     | `Node.Enable=false` withdraws grants. A configured link still consumes calendar allowances under D2. Require a separate client/account pause to suspend billing.                    | Even a remote-only contract on a disabled node can spend. Show this before disable.                                                                                         | Unapproved                    |

## 3. Authority, identity and persisted state

### 3.1 One writer per contract

Use immutable random IDs for panel installation, contract, client incarnation
and inbound incarnation. A contract is either one standalone client or one
`ClientAccount`. A bound client retains its client ID. Email, protocol UUID,
tag, local row ID and `client_traffics.inbound_id` are lookup attributes.
Rename preserves identity. Clone and delete/recreate allocate new IDs even
when email or a retained traffic row is reused. Keep tombstones.

| Explicit role | May write                                                                                                                                                              | Must refuse                                                                         |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| `local`       | A panel's own unexported contract, hosted only there. Same reducer and ledger as master.                                                                               | Accepting remote policy or merging an unrelated email.                              |
| `master`      | The managing panel for all remote-only, mixed and multi-node links. Writes the contract, desired access, aggregate usage and grants. Its own core is one usage source. | Treating a snapshot as a grant, including a higher count or later deadline.         |
| `node`        | Persisted replica of a named master. Writes local enforcement status and its own observations. A node-owned independent client uses a separate `local` contract.       | Buying periods, changing cap, releasing master stops, or becoming owner on timeout. |

Persist `(authorityId, authorityEpoch, role)` explicitly. The node stores
`role=node` and the grant's `owner=master`. A link change never elects a
writer across panels. Exporting a local contract is a same-authority
`local → master` role promotion. Fence local writes, drain samples, increment
the authority epoch, retain the same authority ID, balances and counters
and seed links under §7. If the epoch is shared, fence and reseed all units
in that namespace together. Last remote detach leaves master ownership.
Moving to a different authority ID requires the explicit transfer in §7.3.
V1 requires direct enrolled sources. Reject multi-master claims and
forwarded aggregates.

On every enrollment, create, rename, adoption and apply, check the panel-wide
`clients.email` and `client_traffics.email` uniqueness constraints, including
case-normalized matches, inside the writer. An independent local client on a
`selected` node can collide with a managed email. Reject the new binding
before any merge or runtime change. Preserve the unrelated owner, quarantine
the incoming claim and require a reviewed rename or transfer.

| Topology                                       | Who advances the contract                           | Who reports bytes                                                      |
| ---------------------------------------------- | --------------------------------------------------- | ---------------------------------------------------------------------- |
| Local links only                               | Local panel once across links                       | Its core once per client                                               |
| Remote only                                    | Master even with no running local core              | Each enrolled origin once                                              |
| Mixed                                          | Master once across all links                        | Its core plus disjoint remote streams                                  |
| Multiple nodes, including offline or new peers | Same master, no election or wait for a renewal vote | Existing origins retain cursors. New origins start at a verified seed. |
| Bound clients in any of these sets             | Parent's owner, one purchase across children        | Each child retains its own source streams                              |

### 3.2 Logical SQLite schema

All IDs below are private to the control plane. Use checked nonnegative
signed 64-bit integers for counters and versions, UTC Unix milliseconds for
instants, and explicit enums. No wraparound. Reject invalid input and
quarantine persisted inconsistencies. Tables may share a transaction.

| Record and unique key                                                                                     | Required data and meaning                                                                                                                                                                                                                                                                                                  |
| --------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `lifecycle_contract(contractId)`                                                                          | Authority tuple, kind, immutable account/client binding, `period`, `revision`, `endMs`, `delayedMs`, nullable `activationPeriod`, activation version and first-use evidence, `policy` (mode, value, zone, cap, quota bytes), `spent`, `stops`, renewal armed flag, schema version. Index due active contracts by deadline. |
| `lifecycle_member(clientId)`                                                                              | Unique current client row, contract ID, membership generation, client revision, `window`, child restrictions, child stop set, immutable source bindings. Link via `client_inbounds` to all inbound IDs. Persist former bindings for late samples.                                                                          |
| `lifecycle_event(authorityId, epoch, commandId)`                                                          | Operator commands and policy transitions only. Request hash, actor, expected versions, event time, before/after, result including zero-effect commands. Never log idle ticks or per-poll samples here. Unique additional purchase key `(contractId, oldPeriod)` on successful renewals.                                    |
| `usage_cursor(clientId, sourceId, streamId, window)`                                                      | Highest accepted sequence, cumulative up/down, closed/final status and receipt. Stream binds origin panel GUID and enrollment. Store opening seed separately from earned usage.                                                                                                                                            |
| `usage_hour(cursorKey, batch, startMs, inboundId, landingTag)`                                            | All key columns are `NOT NULL`. Reserve `""` for missing inbound ID and landing tag (§5.1). Store per-source cumulative hourly subtotals and highest observation sequence. Separate durable pending deltas for the minute flush, keyed by UTC hour, origin node, historical email and landing.                             |
| `sample_fence(sourceId, collectorEpoch)`                                                                  | Last committed local sample sequence and digest. One ordered outstanding batch per collector.                                                                                                                                                                                                                              |
| `lifecycle_account_contribution(parentContractId, parentPeriod, parentResetGeneration, clientId, window)` | Unique across all five non-null fields. Store directional `bindBaselineUp/Down`, `retainedUp/Down`, membership generation and bound flag. Preserve closed rows for history.                                                                                                                                                |
| `scheduled_open(clientId, boundaryMs)`                                                                    | Unique key shared across jobs. Store winning window, command ID and covered causes.                                                                                                                                                                                                                                        |
| `cutover_unit(unitId)`                                                                                    | Mode, manifest hash, barrier ID, legacy mapping, transaction checkpoint and seed ACKs.                                                                                                                                                                                                                                     |
| `desired_inbound(targetId, inboundId)`                                                                    | Monotonic generation, exact serialized desired content or immutable reference, digest, last acknowledged generation/digest, retry state. Separate replica journal of persisted and runtime-applied generations.                                                                                                            |
| `replica_fence(authorityId, targetId)`                                                                    | `authKind`, `apiTokenId` or `mtlsCertSha256`, `pairingState`, one-use pairing nonce hash and deadline, epoch, mode, protocol, boot ID and highest versions.                                                                                                                                                                |
| `replica_link(inboundId, clientId)` within a fence                                                        | Latest attach/removal generation, grant identity, lease sequence and cutoff. Persist inbound generation and enable epoch separately even after deletion.                                                                                                                                                                   |

`period` starts at 1 and identifies a purchased service interval. `spent`
starts at 0 for a newly created plan. Each paid step increments both once,
including audited skipped intervals. `cap=0` means unlimited. Never derive
`spent` from `period` after migration. `revision` starts at 1 and increases
once per committed contract decision, including stop-only edits. Increment
each affected client's `memberRevision` once per committed effective change
to policy, membership or contract decisions, credentials or client
parameters (including UUID, password, flow and email), and on link attach,
detach or reattach. This applies even if displayed enable stays false.
Reissue grants against the new revision on remaining eligible links.
Untouched sibling members keep their revisions and leases. Use this member
revision to order grants across account changes. Ordinary usage and
heartbeats do not bump policy versions unless they trigger a transition.

`window` is a per-client quota generation, persisted in sync with
`client_traffics.quota_revision`. It increases exactly once when counters are
replaced, including a successful multi-step catch-up. A reset can advance
`window` within the same `period`. A backdate changes neither. Stream IDs
survive process restarts. A lost stream requires explicit reseeding.

### 3.3 Access is a conjunction

Persist a set of typed reasons. Each entry has `reason`, `scope` (contract,
member or parent), originating revision, actor and, for quota, the window
or parent period it stopped. Keep simultaneous reasons. The following order
is for display only.

| Stop enum            | Created by                                                                   | Only release                                                              |
| -------------------- | ---------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `migration_legacy`   | Missing identity, invalid policy, ambiguous legacy evidence or fenced repair | Audited resolution with complete state                                    |
| `manual`             | Explicit operator disable, revocation or safe unbind                         | Explicit resume for that scope                                            |
| `account`            | Parent disabled, depleted, expired or under repair                           | New parent decision clearing every parent blocker                         |
| `truncated_catch_up` | Positive remaining allowance cannot reach a future deadline                  | Recompute after funded top-up or explicit replan                          |
| `cap_exhausted`      | Due with zero remaining purchases                                            | Same as above. The final paid period remains valid until due.             |
| `expiry`             | Deadline reached without an authorized live successor                        | Authorized renewal or explicit valid deadline change                      |
| `quota`              | Own or aggregate effective bytes reach a positive limit                      | Matching reset, funded renewal, or audited limit change that covers usage |

`ACTIVE` means no blockers and a live, unlimited or unactivated delayed
deadline. `STOPPED` means at least one blocker. `QUARANTINED` includes
`migration_legacy`. `DELETED` is terminal. Nodes additionally track
`WAITING`, `APPLIED` and `LOCAL_DENY`. Admit new connections only for an active member with
active parent, enabled inbound, valid membership, applied current grant,
unexpired deadline and valid lease where required. Local denial always wins.
Recheck this predicate during config generation, Xray restart, subscription
rendering and runtime add. Legacy enable fields are projections. No state
transition reads back a projection as intent.

## 4. Transition contract

### 4.1 Serialization and effects

Route client CRUD, toggles, bulk edits, account operations, inbound edits,
scheduler ticks, usage receipts and imports through one reducer in `service`
using `submitTrafficWrite` / `runSerializedTx` and one SQLite transaction.
A dedicated deadline worker runs at startup, on due deadlines and at least
every five seconds, including when the local Xray collection job is absent.
Replicas exclude managed links from this worker and all inbound, client
and account branches of `PeriodicTrafficResetJob`, legacy auto-renew,
disable, purge and reset queues. Reject replica-local resets, including
reset-all on managed state. Only the authority schedules managed resets.

Require a field mask to
distinguish omitted fields from explicit intent. A full settings save without
a lifecycle command must rebase onto the current decision or fail with
conflict, even when the caller echoes enable. Never nest a second submission
inside the serialized writer.

1. Authenticate, check scope and resolve immutable IDs. Require a command ID
   and expected member/contract revisions for operator writes. Return the saved result
   on identical retry before checking revisions. Reject ID reuse with different
   input or stale edits with conflict. Reload under the writer. Server jobs
   re-evaluate from current state. A toggle resolves to an explicit target
   once. Never replay a toggle as another inversion.
2. Collect all affected links and account children, sorted and deduplicated.
   Read one `nowMs`. Apply the event below and re-evaluate all restrictions.
   A stop committed first vetoes renewal. A later stop denies access without
   canceling a committed period. A stale operator stop must return a visible
   conflict and be retried against the new version, never report success.
3. Only a decision or configuration change triggers delivery. Usage-only
   increments follow §5 without a new generation. For a decision, atomically
   store state, accounting, event, client/traffic
   projections and **every** hosting inbound's rebased settings. Preserve
   unrelated clients and per-link fields. Bump affected inbound generations,
   persist desired deliveries including local runtime work and mark affected
   nodes dirty in the same transaction. Roll back the entire change on
   failure. In a separate serialized quarantine transaction exclude an
   identifiable malformed member from **both** settings and members.
   Keep its ID only in link removals and diagnostics, withdraw grants and
   rebuild the healthy siblings. If identity or safe parsing is impossible,
   fence the affected inbound and alert. Continue other inbounds.
4. After commit invalidate subscription and config caches, notify readers
   and dispatch via `runtime.Runtime`. Re-read desired generation before
   applying queued work. Never perform network I/O under the writer.
   Report committed, pending enforcement and confirmed enforcement separately.
   Crash recovery scans durable pending work.

### 4.2 Allowed events

Each row describes changes in addition to the common checks above. A
decision changes revisions only when state changes. `Open` is the accounting
operation in §5. Unlisted events are rejected. Repeated ticks on identical
state emit no new delivery. Quarantined rows allow only deny, evidence
collection, audited repair and deletion. Deleted IDs only accept duplicate
deletion and settlement of known closed streams.

| Event and precondition                                                                                | Committed result                                                                                                                                                                                                                                                           | Purchase and usage effects                                                                                                                                              |
| ----------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Create with validated plan and bindings                                                               | Initialize active, delayed or manually stopped. A past deadline requires explicit choice of revoke or funded catch-up.                                                                                                                                                     | Initialize empty. Only explicit catch-up purchases steps. Imported counters use §7.                                                                                     |
| Delayed first use                                                                                     | Require matching activation version and `period == activationPeriod`. Record earliest proven use and compute absolute end once, allowing only a correction to an earlier use in that activation.                                                                           | Pre-stop usage can start the clock while stopped. Never clear the stop or spend while paused. Later-period reports affect history only for activation purposes.         |
| Stop, including `SetClientEnableByEmail(false)` already off, bulk, toggle or explicit disable in edit | Add `manual`. Preserve `armed`. Preserve quota, account and other reasons.                                                                                                                                                                                                 | No change to deadline, spent or window.                                                                                                                                 |
| Shorten or backdate                                                                                   | Store exact requested end, even if equal to a previous boundary. At or before now add `manual` and `expiry`. Preserve `armed`. Future shorten keeps prior stops.                                                                                                           | No automatic refund, reset or purchase.                                                                                                                                 |
| Resume or extend                                                                                      | Resume removes only the named manual reason and leaves `armed` unchanged. A validated future end or explicit unlimited plan clears expiry and due-only cap/truncation blockers. Extend alone retains manual. Expired resume without a plan or catch-up confirmation fails. | No purchase unless confirmed catch-up succeeds atomically. Existing quota still applies.                                                                                |
| Usage reaches positive limit, local or aggregate                                                      | Add `quota` for current scope/window, revoke grants. Preserve `armed`.                                                                                                                                                                                                     | Charge only new bytes. Never spend to escape quota before due.                                                                                                          |
| Due, disarmed, manual, disabled account or without configured links                                   | Add `expiry` when due, retain all other blockers. Record cap/truncation diagnostics independently of manual status.                                                                                                                                                        | Freeze. No reset or purchase.                                                                                                                                           |
| Due, no schedule or cap already spent                                                                 | Add `expiry` and, for a capped schedule with zero left, `cap_exhausted`. Invalid schedule goes to quarantine.                                                                                                                                                              | Freeze.                                                                                                                                                                 |
| Due, armed, positive remaining cap insufficient                                                       | Add `expiry` and `truncated_catch_up`. Record required versus remaining steps.                                                                                                                                                                                             | Freeze, including old usage and global rows.                                                                                                                            |
| Due, armed, sufficient funding, no hard blocker                                                       | Advance to live end. Clear old expiry, cap/truncation and old-window quota only. Re-evaluate remaining restrictions before granting.                                                                                                                                       | Add `k` to period and spent. Open once per distinct member.                                                                                                             |
| Change schedule, zone or cap, including a top-up while stopped                                        | Validate one mode and cap at least spent or unlimited. Preserve current end unless edited. Recompute due blockers and publish even when still off. If armed and due, run the same funded decision now.                                                                     | No count reset. A cap increase alone never clears manual or account.                                                                                                    |
| Change byte limit or correct measured usage                                                           | Recheck actual usage. A larger limit can clear matching quota only when sufficient. Smaller limit may stop immediately.                                                                                                                                                    | Limit edit keeps window. Correction requires audited replacement and a new window, no purchase.                                                                         |
| Explicit or scheduled client, bulk, inbound, account or global traffic reset                          | Apply to distinct affected clients. Honor inbound-only `preserve-client-traffic`. Remove only quota now covered. Recheck account aggregate and deadline. Group-only reset changes just group baseline.                                                                     | Open once, no purchase. An independent reset may clear usage while access remains blocked.                                                                              |
| Bind or move member                                                                                   | Freeze standalone purchases. Retain current bytes, child restrictions and manual stop. Attach to parent and apply parent blockers immediately. Re-evaluate old and new parents.                                                                                            | No purchase or zero. Increment membership generation.                                                                                                                   |
| Disable parent or parent quota/expiry stop                                                            | Set parent reasons and propagate `account` to all children including remote and already-off members. Neither changes `armed`.                                                                                                                                              | Child never buys. No reset on stop.                                                                                                                                     |
| Resume, renew or reset parent                                                                         | Apply corresponding contract rule once. Recompute every child's account reason, own deadline, manual and quota restrictions in the same transaction.                                                                                                                       | Only funded parent renewal increments parent spent. An authorized parent window change opens each child once, even if independently off. Child standalone count frozen. |
| Unbind or delete parent retaining children                                                            | New standalone binding with preserved usage and dormant standalone plan/count, `manual` until approved. Remove only former parent reason. Push all targets immediately.                                                                                                    | No automatic catch-up, reset or enable.                                                                                                                                 |
| Attach, detach, rename, move group, disable inbound                                                   | Preserve contract. Revoke removed links and seed new links at current versions. An inbound gate cannot lift a client stop. Last detach adds a manual stop until reviewed resume.                                                                                           | Keep attribution and cursors. Drain old streams before identity reuse.                                                                                                  |
| Delete, including cascade                                                                             | Revoke, persist higher-generation tombstones, invalidate subscriptions. Reject stale re-adoption. Purge only terminally eligible records under explicit retention policy.                                                                                                  | Shift removed group counters once. Retained history cannot seed a new grant implicitly.                                                                                 |
| Source snapshot, local guard, retry, failed push, new node                                            | Accept eligible usage under §5. Apply §6 delivery rules. A node denial is evidence to evaluate, never permission to release.                                                                                                                                               | No snapshot-based purchase or implicit reset.                                                                                                                           |
| Ambiguous migration, conflict, restore or repair                                                      | Fence, reconcile evidence and follow §7. Never synthesize an enable.                                                                                                                                                                                                       | No implicit balance change.                                                                                                                                             |

`armed` records enrollment in automatic renewal. Require explicit selection
on creation or plan change, reject arming without a schedule. Only an explicit
enrollment command changes it thereafter. Neither a stop nor a release changes
it. An expired, disarmed client needs an explicit deadline or a separately
confirmed one-time purchase. A manual stop, disabled parent, no configured
links or all children manually paused blocks automatic purchase independently.
A disabled node is still configured (D11). Withdraw and invalidate its grants,
attempt immediate denial before suspending sync and report unconfirmed
withdrawals. On re-enable probe, reconcile and issue fresh grants only.

**Mutation entry points**

| Main entry                                              | Required V1 mapping                                                                                                                                                                                                                                                                                                                                                                                                   |
| ------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DelDepleted`, `DelDepletedClients` and automatic purge | Re-read under the writer. Require standalone, fully settled including final usage and denial ACKs, no pending replan/reset, and exactly `{expiry, cap_exhausted}` with finite spent cap, or `{expiry}` with mode `none`. Exclude any other reasons, especially manual, migration, quota, account or truncated. Exclude armed renewable plans with remaining or unlimited cap. Skip ineligible rows and report causes. |
| `BulkAdjust`, expiry and traffic limit helpers          | Apply checked day and byte edits to fresh state, preserve manual and enrollment, re-evaluate quota and deadline. Never call `renewalReenables` to infer intent. Use explicit resume for manual.                                                                                                                                                                                                                       |
| `updateTrafficByEmail` → `UpdateClientTrafficByEmail`   | Require correction permission, reason, command ID, expected revision/window and nonnegative absolute up/down. Drain sources, perform audited replacement with both group shifts (§5), preserve history. No direct SQL overwrite.                                                                                                                                                                                      |
| `SplitInboundClient`                                    | Use the membership barrier below. Assign a new target identity for the split, leave historical bytes on the source, and apply the ordered runtime diff in §6.3.                                                                                                                                                                                                                                                       |
| `Node.Enable`                                           | Enforce D11 even if every link is remote and disabled. Do not infer operator pause from reachability.                                                                                                                                                                                                                                                                                                                 |

**Parent quota under D8.** Serialize every bind, move, unbind and split with
a drain of the old membership. Revoke grants first and require final
settlement through the credential/session cutoff. If the old source is
unavailable, defer the move under denial until settled or explicitly
repaired. Rotate membership and stream IDs on success. Preserve child live
usage and independent limits.

For each direction let `U` be the child's live window bytes. On bind or
rebind set `bindBaseline = U`. Preserve retained bytes only on an exact
match of the full key
`(parentContractId, parentPeriod, parentResetGeneration, clientId, window)`.
Initialize a new key with zero retained bytes. Charge
`retained + (U - bindBaseline)` while bound and `retained` while detached.
At detach add that difference to retained once on the same key, mark it
unbound and clear its baseline. Sum contributions across all windows of
the current parent period and reset generation, including manually
stopped children. A child reset or audited replacement freezes the old
contribution and sets the new baseline to the replacement value. Late
old-window earned bytes increase only the corresponding retained
contribution if that parent interval is still live. A parent reset closes
the old generation, including detached rows, and increments
`parentResetGeneration` atomically. Parent renewal starts a new period.
Open new windows for bound children and initialize their baselines under
the new keys. Detached children keep their windows. Never overwrite a
closed row or carry its bytes into a new generation. On migration
preserve verified current parent charges as retained amounts and use
current child counters as baselines.

For example, bind at 100, detach at 130, rebind at 180,
finish at 190. The parent owes 30 + 10 = 40. The first 100 and intervening
50 stay outside that parent's quota. A different parent charges only its
own bound segment.

If the parent resets between detach and rebind, `(P, 1, 0, c1, 5)` retains
30 historical bytes. Rebinding at 180 creates `(P, 1, 1, c1, 5)` with
baseline 180 and retained 0. At 190 the current generation owes only 10.

### 4.3 Time and exact boundaries

Use half-open periods. `endMs=0` with no delay means no deadline. Normalize
negative duration inputs to `delayedMs>0` and no end. Delayed grants require
a local first-use timer capped by the lease. Report the first use even on
retry. For a delayed account the earliest child starts the parent. Reject
untrusted or impossible timestamps and deny pending review.
Until activation, cap a remote lease at the delay as well as the normal
lease limit. For each serving source require a collection watermark
confirming no first use through that instant or a first-use report.
Set `activationPeriod` to the current period when arming a delayed deadline,
increment its activation version and bind observations to both. An explicit
deadline edit or renewal retires the version. A valid first use collected
before withdrawal still activates a stopped contract. Later evidence cannot
extend time or trigger a purchase on a manually stopped contract.

No delayed lease may extend past the oldest enrolled serving source's
`noUseThroughMs` plus the delay. Include every child source for an account.
Missing evidence blocks extension. New sources start at verified enrollment.
Being offline alone does not remove a source. On confirmed detach or
permanent fencing, revoke its leases, verify core isolation and atomically
retire its watermark. If final usage is unavailable record a gap and
conservatively start the delay at the last proven unused instant (or
enrollment if earlier evidence is missing), then evaluate expiry. Never
issue fresh delayed time from the detach instant. Require explicit review
of the gap before further purchases. Reject delays too short for clock
uncertainty.

Freeze the authority's IANA zone on the plan. Store the computed absolute end
and policy version. Nodes never apply their own zone or recompute a date.
An explicit zone edit acts on future steps. Unknown zone, overflow, clock
regression across a committed boundary or failure to progress stops issuance
and raises an alert. A time change cannot revive an old period.

A hard blocker is manual, parent-disabled, no configured link, all members
paused, unresolved evidence gap or a pending membership barrier. Quarantine
and deletion exit first. Plan validity includes finite spent never exceeding
cap. Replace prior cap/truncation reasons with current diagnostics on each
due decision, including stopped clients.

A purchase preview returns revisions, old period/end and `expectedCatchUpSteps`.
Require these on a confirmed resume, one-time catch-up or any operator command
authorizing an immediate due purchase, including a top-up. Recompute inside
the transaction. A mismatch or insufficient confirmed funding returns 409
with a fresh preview and no change, including no partial release. Ordinary
automatic ticks use the committed plan. Evaluate the following on staged
state before commit. Compute due diagnostics even if manually stopped.

```text
if quarantined or deleted: return unchanged
if corrupt policy or counters: quarantine and return
if endMs == 0 or nowMs < endMs: return without purchase
if mode == none: expire and return
if cap > 0 and spent >= cap:
    if spent > cap: quarantine and return
    expire with cap_exhausted and return
candidate = endMs
k = 0
while candidate <= nowMs:
    candidate = strictlyNext(candidate, mode, zone)
    k += 1
if previewRequired and expectedCatchUpSteps != k: reject 409
if cap > 0 and k > cap - spent: expire with truncated_catch_up
else if hardBlocker or (not armed and not confirmedOneTime): expire
else: commit(candidate, period+k, spent+k, Open)
```

Treat every terminal branch as a return. For confirmed purchases also
reject any non-purchase result before saving staged changes. Persist
quarantine independently if persisted data was corrupt.

For `interval` use 1–36500 fixed 86,400,000 ms days and checked division
for `k`. For `month` use 1–31 clamped independently each month. For `week`
use ISO 1–7. Choose the first valid instant of the target local date, once
on repeated midnight, skip a wholly absent date to the next scheduled date.
Adapt `calendar_renew.go` including `localCalendarDateStart` for both modes.
Bound calendar evaluation to 4096 iterations, quarantine excess for explicit
replanning. Translate inclusive last-second **schedule input** to next
midnight only when explicitly declared inclusive. A revocation never snaps.
Preserve exact legacy cutoffs until reviewed if boundary convention is unclear.

Example with 30-day intervals, T0 due 31 days ago, spent 1 and cap 2.
Two steps are needed. Truncation retains T0, 1 and 80/20 bytes. Raising cap
to 3 opens T2 once with spent 3 if armed. With a manual stop it only updates
policy. At exactly T2 another step would be required. A stop backdated to
T0 after a successful renewal retains the higher period and spent count.

## 5. Accounting and reset invariants

**Open(client, event)** runs once per client in the authority transaction.
Lock the current projection, snapshot its group and old window, call
`adjustGroupBaselinesForRemovedTraffic` once on the distinct set before
zeroing, close old cursors to live charging, increment window and
`quota_revision`, then install zero usage and purge any legacy overlay. For a reviewed replacement of counters also apply the inverse
baseline shift for restored bytes. Keep `AccUp/AccDown`, historical receipts
and last-online high water. Create the desired new window on every source,
including lagging nodes. No second email-only `NodePendingReset` for V1.

Scheduled traffic resets remain separate from expiry renewals. Plan one
transaction per logical boundary, union inbound, own-cycle and parent due
sets with successful renewals, and use a unique `(clientId, boundaryMs)`
opening in `scheduled_open`. Use the policy boundary in UTC milliseconds,
never poll time. For a multi-step purchase use the final crossed boundary
and mark earlier due resets through it covered. Advance a per-client
covered-through watermark only after all causes through that boundary
are evaluated. Reject older job replays, compact covered keys after 48
hours and retain the watermark. If jobs race, reuse that opening with its new bytes intact.
A scheduled reset coinciding with a truncated renewal needs independent
reset authorization. Deduplicate API batches by command ID and client.
A group reset records the current group baseline, never a client reset.

### 5.1 Source settlement

1. Each origin counts raw local Xray bytes once per client across its
   inbounds. Keep `XrayTrafficSample` collection identity, client and traffic
   IDs, collection time and quota revision checks. Stamp the window at
   collection, before retries. Commit sample fence, cumulative stream
   totals and pending history together. Serialize a final drain with a
   window switch. Attribute a straddling read to the window captured at
   drain start. Never replay a reset-on-read sample into another window.
2. Enroll an empty source with an explicit zero cursor. For existing
   histories require a reconciled opening cursor (§7). Pull one cumulative
   observation per origin/client/window, independent of inbound count.
   Authorize source, incarnation, membership, stream and issued window.
   Duplicates and older sequences contribute zero. Equal sequence with
   different content, counter regression at a higher sequence or unknown
   stream is a conflict. Quarantine that stream, preserve the last good
   cursor and deny unsafe grants until repaired. Never interpret a dip as a
   renewal. Before freezing a report, coalesce any number of local polls
   while preserving cumulative totals and all hourly subtotals. Once sent,
   every new report must chain from `baseSeq == cursor.seq`. Skipping a
   transmitted report would lose its hourly breakdown.
3. With a higher sequence compute directional delta = new minus cursor.
   Validate the breakdown below. In one transaction upsert cursor, latest
   content digest, lifetime and quota totals, and aggregated pending hourly
   deltas. ACK only after commit. Never insert a receipt per poll. Idle
   duplicates need no disk writes. Flush pending rows in batches every
   60 seconds, incrementing `traffic_hourlies` and consuming the same
   pending values in one writer transaction. Include pending rows in reads
   under the existing ledger read lock. Crash before flush leaves durable
   pending totals. Crash after flush cannot replay them.
4. Current window delta adds to live counters and participates in quota
   evaluation, even while config is dirty. Old issued window delta updates
   history, lifetime and any retained parent charge under D8, never current
   child quota. For group reporting credit the closed
   window's group by shifting its baseline down by that **new delta** once
   if the same group accounting epoch is still open. A group reset seals
   that epoch. Never re-add pre-reset history across the seal. Future or
   never-issued windows cannot move any cursor. A confirmed final sequence
   seals a source window. Retain the final receipt fence after compaction.
5. Only the master sums disjoint live sources plus its own raw contribution.
   V1 drops replica global overlays. Filter managed IDs from legacy
   `PushGlobalClientTraffics`, `AcceptGlobalTraffic`, display overlays and
   depletion queries. Replica local byte limits and the master's aggregate
   quota verdict both restrict access. Reaching aggregate quota commits a
   deny, stops lease renewal and enqueues full apply even if no single source
   reached the limit. Replicas never forward totals. Reject reports without
   a current or historically issued, still-settling link before seeding
   any row. `nodeClientClaims.usageOnly` applies only to
   legacy units. Preserve claim, origin GUID and sub-ID validation.

**Bounded history transfer.** Keep one immutable outstanding report per
stream/window. `baseSeq` is the last sequence the sender knows was ACKed.
Report cumulative stream totals and `hours` broken down by UTC start,
issued inbound incarnation and `landingTag` at collection. Each bucket holds
the cumulative subtotal since `baseSeq`. Check that directional subtotals
sum exactly to the stream delta. Validate against the historical link and
landing binding. Use `inboundId = ""` and `landingTag = ""` only for the
measured residual after subtracting attributable bytes. Normalize a wire
`inboundId: null` to `""` before grouping, duplicate checks and upsert.
Real inbound IDs must be nonempty. SQLite treats NULLs in unique indexes
as distinct. Use
`ON CONFLICT(cursorKey, batch, startMs, inboundId, landingTag)` to update
the one normalized bucket with its cumulative subtotal. Never add a
replayed subtotal again. Reject over-attribution. Never multiply a shared
email total across links. Store historical email and map source GUID to
node ID at settlement.
Only this path feeds V1 hourly and daily analytics. Exclude V1 from legacy
`RecordTrafficDelta` and `FetchLandingExport` ingestion, including late
legacy imports after cutover.

On lost ACK repeat the identical sequence and digest. The receiver returns
its committed cursor for duplicates. A new sequence must have
`baseSeq == cursor.seq`. Otherwise request the missing base or quarantine
unreconciled gaps. Freeze at most 256 bucket keys per outstanding report.
Additional bytes accumulate separately in the next batch. For a backlog
send oldest buckets first and advance cumulative totals by exactly the
included bytes. Mark final only after all buckets drain. After a matching
receipt delete the frozen batch, keeping the live accumulator. Batches
split across pages only between reports. Keep up to 168 unacknowledged
hours or 4096 pending bucket keys per client across windows, whichever
comes first. Reserve space for a final drain and withdraw grants before
reaching either limit. Exceeding capacity fences collection for review
and records a gap, never silently truncates history.

For local Xray serialize batches with one durable last-sequence fence and
one pending sample per collector. Never move to the next sample before
settling its predecessor. Retire closed remote cursors after final receipt
confirmation and successful history flush. An origin confirms the receipt
by echoing `committedFinalSeq` in the next snapshot (§6.1). Keep that
echo until the receiver advertises its compacted watermark. A stopped
client can seal a stream without changing its window. On later release
issue a new zero-based stream ID and keep the client's aggregate intact.
Fold contiguous finalized windows
into a per-stream closed-through watermark. Refuse older windows even after
compaction. Retire a whole stream into the membership fence when drained.
Limit unsettled windows to 32 per client/source. Block further openings
on exhaustion, raise a reconciliation alert and keep the existing evidence.

A replica receiving a later window atomically seals its current cumulative
stream and starts one empty stream window. Keep sending unacknowledged
closed totals until the cursor ACK is returned. A jump over windows
never served creates no artificial traffic. Same-window changes leave its
counters untouched. Missing final reports remain visible as unsettled.
Uncollected Xray bytes lost in a process crash cannot be reconstructed.
Report gaps, never manufacture credits.

| Worked trace for one grouped client                 | Live up/down | Group total | Lifetime bytes |
| --------------------------------------------------- | ------------ | ----------- | -------------- |
| Previously booked A 60/10 and B 20/10               | 80/20        | 100         | 100            |
| Truncated, repeat A and B, retry stop               | 80/20        | 100         | 100            |
| Funded Open, old B repeats                          | 0/0          | 100         | 100            |
| New A 5/2 twice across two inbounds                 | 5/2          | 107         | 107            |
| Late final old B 23/10 twice, group epoch unchanged | 5/2          | 110         | 110            |
| Lost grant ACK, resend, new A 9/2                   | 9/2          | 114         | 114            |

## 6. Master and node protocol

### 6.1 Enrollment and schema

Advertise `client-lifecycle-v1` in `wirecodec.CapsHeader` on authenticated
`GET panel/api/server/status`. Require a fresh probe before enrollment,
on reconnect, boot ID change, credential change and downgrade suspicion.
Lifecycle endpoints require HTTPS with explicit `Node.TlsVerifyMode`
`verify` (system roots and hostname), `pin` (configured server leaf pin)
or `mtls` (verified server plus client certificate). Reject HTTP, empty,
`skip`, unknown or missing verification material. A dedicated client
refuses **every** redirect in `CheckRedirect`, including same-host HTTPS.
Never learn a new peer from a capability string or redirect.

Under `panel/api/node/lifecycle/v1/` allow only `POST enroll`, `POST apply`,
`POST lease`, `GET snapshot` and `POST receipts`. Extend `checkAPIAuth`
to expose the matched live `ApiToken.Id` and original token scope or the
SHA-256 of the verified mTLS leaf DER from `VerifiedChains`. After route
scope checks require dedicated lifecycle middleware even on the current
admin/session fast paths. Accept exactly one principal, a paired node-sync
or node-admin bearer ID, or the paired verified mTLS leaf fingerprint.
Reject browser sessions, admin or monitor tokens, ambiguous mixed credentials,
disabled or rotated credentials and unpaired peers. Match the stored
`authKind` and principal, authority, epoch, target, method and path before
processing data. No authority from the master-push header, email, payload
GUID or checksum. Public CRUD rejects lifecycle fields.

| Pairing state | Only allowed transition                                                                                                                                                                                                                                                                                      |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Absent        | A local authorized operator on each panel provisions the peer GUIDs, principal, epoch and matching single-use nonce with a ten-minute expiry, entering `prepaired`. This uses a separate local administration flow.                                                                                          |
| `prepaired`   | Only `POST enroll` with the pinned principal, matching nonce, GUIDs, epoch and V1 capability can consume the nonce and atomically enter `enrolled`. Reply with target boot ID and negotiated version. Cache the exact enrollment result for authenticated request-ID retry, never accept a different replay. |
| `enrolled`    | Allow the remaining four methods for that tuple and current boot. A boot change requires a fresh status probe and authenticated full resync before grants. Rotation, ownership conflict or explicit revocation moves to `fenced`.                                                                            |
| `fenced`      | Deny all lifecycle mutations and leases. Local operators must re-pair at a higher epoch with new credentials. Retain old high watermarks.                                                                                                                                                                    |

An apply carries the full validated inbound wire payload plus this required
`lifecycle` object. Use the same schema for add and update. Values below
are illustrative. IDs are opaque strings and 64-bit fields use canonical
unsigned decimal strings within the signed range.

```json
{
  "v": 1,
  "authorityId": "M",
  "epoch": "4",
  "targetId": "B",
  "bootId": "b7",
  "inboundId": "i9",
  "generation": "58",
  "operation": "replace",
  "enabled": true,
  "enableEpoch": "2",
  "members": [
    {
      "clientId": "c7",
      "email": "cycle",
      "membership": "3",
      "contractId": "p1",
      "kind": "standalone",
      "owner": "master",
      "revision": "16",
      "memberRevision": "21",
      "period": "8",
      "window": "12",
      "endMs": "1800000000000",
      "delayedMs": "0",
      "activationPeriod": null,
      "activationVersion": "0",
      "armed": true,
      "policy": {
        "mode": "interval",
        "value": 30,
        "zone": "Asia/Singapore",
        "cap": "7",
        "spent": "7",
        "quotaBytes": "1000"
      },
      "child": null,
      "allow": false,
      "stops": [
        { "reason": "manual", "scope": "member", "since": "20" },
        { "reason": "expiry", "scope": "contract", "since": "16" },
        { "reason": "cap_exhausted", "scope": "contract", "since": "16" }
      ]
    }
  ],
  "removed": [{ "clientId": "c6", "removedAtGeneration": "58" }],
  "initialLeases": []
}
```

`kind=account` uses the parent contract ID, policy, period and revision.
`child` then carries its own `endMs`, `delayedMs`, `activationPeriod`, `activationVersion`, `quotaBytes` and
`spent` (frozen). Send the union of parent and child stops with their
scopes and an `account` reason for blocked parents. Quota entries require
`window` for member quota or `period` for parent quota. `since` is the
originating scope revision. `allow` is the authority verdict before local
enforcement. Require complete arrays even when empty. A release is a
higher member revision with a complete recomputed set, `allow=true` only
when empty and valid. Raising cap to 10 while manually stopped leaves
`manual`. Only a confirmed resume and successful catch-up may then deliver
period 9, spent 8 and window 13 if one step suffices. The inline example
in §6.2 assumes a single combined top-up and confirmed resume at revision 22. Separate commands would each advance the member revision.

`operation` is `replace` or `delete`. Every settings client matches exactly
one active-list member, including valid stopped clients. Omit malformed
members from both arrays under §4.1. A replacement is authoritative for
the entire inbound, including across generation gaps. Delete has no members
and tombstones the inbound.

A removal is strictly a link operation on `(inboundId, clientId)`. Compute
the diff against previously installed links. Erase every absent link even
if absent from `removed`. This list contains only redundant removal hints
ordered by inbound generation. Never compare them to client revision or
advance a sibling watermark. Reattach cancels older hints. Keep at most
1024 most recent unacknowledged hints per inbound, dropping oldest excess
because the diff is complete. Prune on ACK of the removal generation or
later when building the next generation. Never mutate bytes of an existing
generation for GC. Persist the receiver's per-link tombstone through
compaction into its durable inbound generation fence. A deleted incarnation
cannot be reused.

Reject duplicates, ambiguous names, missing
fields, unknown enums, overflow, oversized or invalid payloads and conflicts
with settings. Retain capped decoding and `validatePushedInbound` including
relay and host restrictions. Authenticate the entire envelope, inbound
bytes, origin, route and reply on the pinned channel. Digest protects
content equality. It supplies no authority.

Example reply and next pull. The digest is abbreviated. At sequence 40 the
cursor held 75/18, so sequence 41 contributes exactly 5/2.

```json
{
  "v": 1,
  "authorityId": "M",
  "epoch": "4",
  "targetId": "B",
  "bootId": "b7",
  "measurementId": "b7-19",
  "receiveMs": "1800000001100",
  "replyMs": "1800000001105",
  "applied": [{ "inboundId": "i9", "generation": "58", "digest": "ab12...", "runtime": "denied" }],
  "finalAcks": [
    {
      "clientId": "c7",
      "sourceId": "B",
      "streamId": "s2",
      "window": "11",
      "committedFinalSeq": "37"
    }
  ],
  "usage": [
    {
      "clientId": "c7",
      "membership": "3",
      "sourceId": "B",
      "streamId": "s2",
      "window": "12",
      "baseSeq": "40",
      "seq": "41",
      "up": "80",
      "down": "20",
      "collectedMs": "1800000001000",
      "firstUseMs": "0",
      "activationPeriod": null,
      "activationVersion": "0",
      "noUseThroughMs": "0",
      "final": false,
      "hours": [
        {
          "startMs": "1800000000000",
          "inboundId": "i9",
          "landingTag": "exit-a",
          "up": "4",
          "down": "2"
        },
        {
          "startMs": "1800000000000",
          "inboundId": "",
          "landingTag": "",
          "up": "1",
          "down": "0"
        }
      ]
    }
  ]
}
```

Apply ACK and snapshot share this envelope. `finalAcks` lists each
stream/window whose final receipt the origin has durably committed.
Echo its `committedFinalSeq` until compaction is confirmed. Send an empty
array if none are pending. The window 11 echo above is independent of the
window 12 usage report and carries no bytes.

The inbound-level
`runtime` summarizes its links. Use `pending` for unfinished runtime mutations,
`ready` if any eligible link awaits a lease, `serving` if one or more
serve and all other links are correctly denied, otherwise `denied`.
Include local denial reports keyed by client ID and member revision
when enforcement differs from desired state. For every withdrawal include
`credentialRemoved`, `drainDueMs` and `drainState` (pending, complete or
unknown) in the member status. `receipts` echoes
the peer tuple and highest committed sequence per usage key. No upstream
field can set enable, period, spent or quota policy.

### 6.2 Replica and delivery transitions

| Input                                                                                                                       | Receiver action                                                                                                                                                                                                               | Sender action                                                                                                                                                            |
| --------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| New enrolled node or missing inbound                                                                                        | Install current full state, including spent even if stopped. No grant until enrollment, cursor seed and validation complete.                                                                                                  | Force add. Never bootstrap from the node's apparent remaining allowance.                                                                                                 |
| Higher inbound generation, current epoch                                                                                    | Serialize validation and installation. Apply latest member revision across all local links. Preserve per-link gates. Seal older windows once. Persist deny before removing runtime access.                                    | Record only matching ACK. Wait for runtime reconciliation if pending.                                                                                                    |
| Older **present** member inside a sibling update                                                                            | Return 409 with current generation and member watermark. Never apply this check to a removed link.                                                                                                                            | Resolve against the sender's current desired generation as below.                                                                                                        |
| Same generation and digest                                                                                                  | Return durable status, retry unfinished runtime work only.                                                                                                                                                                    | Settle matching work even after lost ACK.                                                                                                                                |
| Lower generation or stale ACK/pull                                                                                          | Ignore policy and report current versions. Independently settle authorized usage.                                                                                                                                             | Never roll back, clear newer work or dirty from old expiry/enable.                                                                                                       |
| Equal version with different content, lower window or spent within same contract, unexpected future generation, wrong owner | Reject. Withhold grants and isolate authenticated conflicts. Ignore unauthenticated traffic without mutating state.                                                                                                           | Stop issuing leases, invalidate cache, require re-enrollment or audited repair.                                                                                          |
| Local exhaustion, expired deadline, lost clock confidence or lease timeout                                                  | Latch local deny, withdraw credentials under D7, report reason and observed revision. Continue accounting.                                                                                                                    | Evaluate evidence against current window. Issue no lease while unresolved. Never copy the node's enable bit.                                                             |
| Higher valid release or repaired connectivity                                                                               | A newer policy can clear covered local quota/expiry only after checking current counters and time. Fresh matching lease can lift transport-only denial. Manual emergency node stop requires explicit local clearance as well. | Confirm runtime status and display remaining blockers.                                                                                                                   |
| Timeout, offline, partial failure or crash                                                                                  | Keep durable fence. On boot start denied and reconcile pending runtime work before grants.                                                                                                                                    | Retry latest desired state with jittered exponential backoff from 1 to 60 seconds. Continue pulls for other clients. Permanent rejection becomes a visible blocked item. |

Order member revisions globally per client, compare period and spent only
within the same contract, and compare window across membership changes.
Persist per-client fences even on removal. An older attach cannot defeat a
newer tombstone. Store membership, policy and effective deny once per client
on the node. If sibling inbound generations are staggered, immediately
propagate stricter denial across siblings and require each link's current
revision before allowing it. A stopped child never runs standalone renewal,
even with local `account_id` null.

**Per-link grant identity**

A grant key is `(authorityId, epoch, targetId, bootId, inboundId, enableEpoch,
clientId, membership, memberRevision, window)`. Require both inbound
`enabled` and member `allow`. Increment `enableEpoch` on every inbound gate
change, including node disable/re-enable. Revoke affected leases on detach,
tombstone, policy change, credential change or a gate closing. A new link
after detach requires a fresh membership or `memberRevision` (§3.2). Keep the
lease high watermark across retries. The full inbound generation and
digest order configuration only. Carry forward every valid lease for an
unchanged key across sibling edits. Never remove and re-add an unchanged
credential just because the config generation changed.

`POST apply` may carry `initialLeases` for newly eligible or changed links.
Each element inherits the envelope's authority, epoch, target, boot and
inbound fields. Here is a lease for the previously stopped client after
the confirmed purchase in §6.1, assuming a later end than `untilMs`.

```json
{
  "clientId": "c7",
  "membership": "3",
  "memberRevision": "22",
  "enableEpoch": "2",
  "window": "13",
  "leaseSeq": "1",
  "measurementId": "b7-19",
  "offsetMinMs": "-20",
  "offsetMaxMs": "20",
  "issuedMs": "1800000002000",
  "untilMs": "1800000032000"
}
```

Issue inline only from a serialized read of committed, currently eligible
desired state. Validate against the **incoming** grant key. Install the
config and valid lease together in one transaction, then reconcile the
runtime before reporting serving. No preliminary ACK or second RPC is
needed. Ignore expired or replayed initial leases without blocking a valid
config or revocation. Without an applicable lease keep that link denied
and report `ready`. On same-generation retries process leases independently
of config deduplication. `POST lease` uses the same envelope tuple and
a `grants` array of the same entries against **installed** keys. Require a strictly
increasing sequence per key. Repeated sequence and identical bytes return
the stored result without extending time. Refuse conflicting reuse.
Do not treat transport-only renewal as a policy release.

An inline lease may omit a separate refresh round trip only with an already
valid clock measurement. Obtain the first measurement during enrollment or
an authenticated snapshot after reboot. Each measured node response supplies
a boot-scoped `measurementId`, `receiveMs` (n1) and `replyMs` (n2).
Each inline or refresh grant echoes that ID and the verified interval
as signed decimal strings `offsetMinMs` and `offsetMaxMs`. With master
send time m0 = 1800000001080 and receive time m3 = 1800000001125, the
example yields [−20, 20] ms. Both peers check the measurement belongs
to the current boot.

Persist issuance time and sequence before dispatch. Never re-date a queued
lease. Limit duration to 30 seconds, refresh every 5 seconds and cap at
all applicable deadlines and delayed watermarks. Subtract 2 seconds from
the absolute cutoff and arm a monotonic timer for the remaining duration.
Never extend from receive time. Exchange send/receive UTC timestamps over
the paired channel on boot and every refresh. With master times `m0,m3`
and node times `n1,n2`, require the node-minus-master offset interval
`[n2-m3, n1-m0]` to be ordered and contained in ±2 seconds. Echo the
previous measurement ID on issuance. Do not grant on a missing or older
than 10-second measurement, backward wall jump or wall/monotonic drift
exceeding the budget. Keep the earlier timer if contact is lost. Stop
issuance immediately on a master stop. Show exposure until confirmed.

**V1 runtime boundary (D7)**

The guarantee concerns admission on a responsive panel and core. At local
cutoff or receipt of a denial, persist the deny and call Runtime removal
immediately. Confirm absent credentials or report `pending`. On failure,
stop the core immediately and recover only from filtered current grants.
`RemoveUser` cannot disconnect established sessions. For a withdrawal
from serving, persist a restart deadline when denial takes effect. With
`RestartXrayOnClientDisable` on, stop the core immediately. With it off,
coalesce withdrawals until the earliest outstanding deadline, at most 30
seconds after local denial. Never postpone that deadline on new edits or
re-grant. Use a dedicated timer, independent of the 30-second restart cron.
At deadline stop the old core, force kill after 5 seconds and verify exit
before starting a fresh core from current grants. This bounds established
sessions to a 35-second operational target after local denial under healthy
scheduling and successful process control. Report credential withdrawal
and session drain separately. A failed kill is a critical unconfirmed
denial requiring external isolation. Co-hosted sessions disconnect on
restart, even though unaffected leases remain valid. A sibling-only edit
with no serving withdrawal cannot schedule this restart.

On main, `process_other.go` has no parent-death hook. Before advertising
V1 require a launch probe on the actual host. On Linux use a dedicated
spawner goroutine locked to an OS thread throughout child lifetime with
parent-death kill configured before exec. On Windows require successful
kill-on-close JobObject assignment before service. Launch a disposable
helper/child pair using the same mechanism and verify parent death removes
the child within 5 seconds. Require a supported core with tested hot
credential removal and bounded stop/kill to advertise capability.
Complete the paired clock exchange before issuing the first grant.
Refuse activation on probe failure or unsupported platforms. Repeat on
binary or launch-environment change. **Panel stalls are outside this
bound.** Parent death handling cannot fence a paused process. If control
or confirmation is lost, expose unknown enforcement, stop leasing and
require external isolation before transfer or repair. On resume process
overdue denials and drain deadlines before any adds.

For apply and enrollment use a correlated response with the peer tuple,
accepted version, boot ID and applied generations. Return HTTP 403 on
peer mismatch, 409 on stale or conflicting state, 422 on invalid content,
202 for persisted work awaiting runtime, 200 for completed or idempotent
work. A 2xx alone never settles enforcement. Authenticate lease and
receipt responses with the same tuple. Report the accepted lease sequence
or per-stream receipt watermark so a sender can safely retry lost replies.

On an apply 409 reload `desired_inbound` under the writer. If the rejected
generation has been superseded, drop that dispatch and send the latest
without quarantine or dirty churn. Only a rejection of the current
generation triggers one authenticated readback and rebuild. If already
applied with matching digest, settle its confirmed status. If current
data changed, commit a higher generation. If it still conflicts or the
peer is unexpectedly ahead, fence that target for review. Never loop on
the same rejected bytes. In particular, removing c7 from i1 generation 6
at revision 11 succeeds after i2 has applied revision 12. Only i1 loses
the link.

### 6.3 One delivery path

- For managed inbounds disable the direct `UpdateUser`, `AddClient`,
  `DeleteUser`, retag and partial reset shortcuts. Route single, bulk,
  account, reset, add/remove and immediate traffic plans to the same full
  apply used by `ReconcileNode`. Legacy endpoints reject managed mutations.
  A partial success never calls `AdvancePushedInbound` for V1. Keep that
  optimization only for isolated legacy inbounds.
- For `SplitInboundClient` and any shared SS-2022/VLESS key replacement,
  both local and replica diffs execute `RemoveUser` before `AddUser`.
  Confirm removal or verified absence first. On failure deny the target,
  keep pending and reconcile from current state. Never restore a stale
  credential as rollback. A pure authorized retag preserving access to
  the same principal uses the key swap without triggering D7.
- Generate exact config bytes once from a consistent committed view.
  Canonically order keys, members by ID and reasons by scope/reason. Preserve
  ordered Xray arrays. Hash the canonical uncompressed inbound plus lifecycle
  object, including schema, bindings, epoch, generations, count, window,
  policy, explicit empty arrays and tombstones. Exclude volatile transport
  fields (boot, `initialLeases`, clock measurement, request ID), observations and digest itself. Reuse
  the bytes for dispatch, retry, `recordPushedInbound` and comparison.
- Key ACKs by peer, boot, epoch, inbound incarnation, generation and digest.
  Invalidate on reconnect, upgrade, capability/credential changes, missing
  tag, alias/remap, restore, partial RPC, mismatched digest or uncertain
  response. Adoption and a warm `pushedFP` alone prove nothing. Re-probe
  applied state or force full apply. A stopped member settles configuration
  when credential withdrawal is confirmed. Track session drain independently
  without resending configuration. A grant needs matching runtime confirmation to show live.
- Clear dirty via compare-and-set against observed `ConfigDirtyAt` and
  desired generations only when all outstanding work for that snapshot
  has settled. Keep blocked items out of hot retries until capability,
  operator repair or desired state changes. A scheduled retry cursor drives
  outstanding work independently of `config_dirty`. An authenticated,
  current boot report of genuine drift schedules one deduplicated repair.
  Never compare legacy projections to infer drift. After convergence,
  repeated identical pulls issue zero config writes and zero full pushes.

### 6.4 Payload limits and atomic chunking

Keep each HTTP request and response below 8 MiB on wire and decoded,
within main's 10 MiB request and 16 MiB decode limits. Enforce before
allocation and after decompression. Paginate snapshots, leases and
receipt batches at 512 entries or 4 MiB decoded, whichever comes first.
Page on an opaque peer-bound continuation key. Retry immutable usage
reports by stream sequence. Never infer delete from a partial page.

For a large `apply` split the canonical full payload into up to sixteen
4 MiB raw chunks (64 MiB assembled maximum). Use the same route with a
chunk envelope containing peer tuple, inbound ID, generation, digest,
transfer ID, zero-based index, count, total length and base64 data. Bind
the transfer to a hash of all assembled bytes including initial leases
in addition to the stable config digest. Authenticate every chunk.
Stage one transfer per peer on private disk with a 120-second timeout.
Accept identical retries, reject mismatched parts, discard superseded
generations and return 202 with missing indices while incomplete. Never
apply a prefix or mark a config ACK. Verify length and hashes, stream
validate the assembled object under the explicit 64 MiB bound and
atomically install on completion. Recheck grant freshness at commit.
Delete staged data on completion, boot, timeout or conflict. Reject
oversized enrollment or edits before mutation with 413 and require an
inbound split. A deny must still stop leases even if serialization fails.
Prioritize stop delivery and refresh unchanged grants during staging.

## 7. Migration, compatibility and recovery

### 7.1 Startup and per-unit migration

**Startup only.** `internal/database/db.go` installs idempotent empty tables,
constraints and indexes during `InitDB`. Only a verified empty fresh install
records `ClientLifecycleV1` once in `runSeeders(true)`. This marker prevents
repeat seeding and grants no authority to activate V1. The persisted
`cutover_unit` mode alone determines each unit's writer. Units created
while the rollout gate is disabled remain legacy even on a marked fresh
installation. Opening the gate permits new native V1 units. Existing
legacy units still require the operator workflow below.
Never infer freshness from an absent marker alone. No upgrade seeder,
restart, CLI migration or restore may run live backfill. Existing units
resume their durable mode. A missing marker on existing V1 state requires
inspection, never reseeding. Reopening a fresh DB preserves manual stops.

**Operator-driven service workflow for each connected unit (§7.2)**

1. Inventory with a consistent read snapshot. In `legacy → shadow` run the
   reducer against a separate disposable SQLite file, with synthetic IDs,
   disabled runtime/outbox adapters and a comparison report. Shadow never
   writes live V1 rows, sends traffic or owns a grant. Legacy remains the
   sole writer. Discard shadow storage after comparison. Never promote it.
2. On explicit cutover take a restorable `BackupSQLite` snapshot. Acquire
   a durable unit write barrier across API, cron, sync, imports and topology
   mutations. Mark `draining`, deny service, drain ongoing writes, sessions,
   resets, samples and ledger on every host. Reject legacy pushes after the
   barrier. Require confirmation or verified isolation. Re-read from live
   storage under the barrier. If the manifest or evidence changed, compare
   again. Persist the following backfill and mapping in **one transaction
   per unit**, entering `seeded` with issuance disabled.
3. Inventory `clients`, `client_accounts`, `client_inbounds`, every settings
   entry and `client_traffics`. Preserve validated policy, end, spent,
   `quota_revision`, usage, group baselines and history exactly. Initialize
   period and revision to 1 and window to the existing nonnegative quota
   revision, including zero. Preserve a valid parent count separately. Do
   not replay historical periods. Enroll only consistent, explicitly enabled
   live rows with known authority and verified usage. Known disabled parents
   impose `account`. Ambiguous disabled, expired, depleted, mismatched,
   recordless, duplicate, unsupported or orphaned rows stay denied as
   `migration_legacy`. Never infer release from timestamps, counter dips,
   `auto_disabled`, an experimental #82 column or a missing field.
4. Under a collection barrier reconcile final legacy node observations with
   `NodeClientTraffic` cursors, `AccUp/AccDown`, global rows and pending
   `NodePendingReset` deliveries. Preserve aggregate as opening balance.
   Seed each matched source at its last settled raw cumulative totals so
   the first identical sample contributes zero. Retire legacy deliveries
   only with proof of final state and a fence against delayed RPCs. Unknown
   baseline, unmatched reset, unverified global usage or unaccounted gap
   requires reconciliation. Never send a blind zero or sum seeded totals
   over the opening balance.
5. Validate counts, ownership, contributions, group totals, cursors and
   manifest before committing. Pair and enroll under denial. Require all
   sources and inbounds to ACK the fenced seed before a compare-and-set
   from `seeded` to `active` enables the authority writer and grant issuance.
   Keep replicas unable to run legacy jobs. Crashes in `draining` or `seeded`
   resume denied at the last durable checkpoint. Never switch writers from
   an unconfirmed state or repeat a committed backfill.

### 7.2 Compatibility matrix

The cutover unit is the connected set of shared clients, accounts, hosting
inbounds and sources. Do not mix wire modes on an inbound. Keep uninvolved
legacy sets isolated. Version recognition requires the capability and
handshake, including when the peer reports a higher legacy product version.

| Master / node        | Before enrollment                                                                                         | After any V1 fence                                                                                     |
| -------------------- | --------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| Old / old            | Existing behavior and known races. No V1 guarantees.                                                      | Unsupported. Prevent old processes starting on a converted database.                                   |
| Old / new            | New binary in explicit legacy mode can inventory and drain legacy rows. No V1 grants or inferred release. | Reject legacy master writes, including reset-all. Deny at lease expiry.                                |
| New / old or unknown | Refuse managed activation. Drain and independently isolate the legacy core before cutover.                | Stop leases, quarantine target, verify out-of-band isolation. Old software cannot enforce a new fence. |
| New / new            | Negotiate, stop legacy writes, drain and seed while denied.                                               | V1 only. Missing, malformed or downgraded protocol fails closed.                                       |

Bounded fallback is limited to read-only inventory, already isolated
telemetry and best-effort **deny** during one 30-second drain attempt.
It authorizes no grant, adoption, purchase or reset. Lack of confirmation
blocks enrollment. An existing old node can retain access despite a deny
request. Require verified core isolation before proceeding. A time limit
on a request cannot fence an old binary.

Roll out schema and passive readers, upgrade nodes in compatibility mode,
upgrade the master, compare shadow decisions, then fence and enroll one
isolated set at a time. Before the barrier rollback can discard shadow data
and retain unchanged legacy state. From the barrier onward stop leases and writers,
confirm isolation, keep V1 data and roll forward with a compatible reader.
An older binary ignores new columns. Enforce a minimum reader version in
the deployment/startup wrapper outside the restored DB. A legacy downgrade
requires an isolated reviewed export, new credentials and explicit disabled
projections with renewal schedules removed. Never run an old writer directly
on V1 data.

### 7.3 Cross-panel transfer, backup, restore and repair

A cross-panel transfer is an offline operator procedure. Lock the connected
unit on both panels. Stop issuance and writes at the source, confirm all
replicas fenced and sessions drained, settle usage and pending history and
export an immutable transfer manifest with IDs, counters, versions, cursor
fences and content digest. Require independent isolation if a peer is
unreachable. Refuse transfer until all evidence gaps are resolved. Persist
an irreversible retirement record for the old authority/unit on the source
and all targets and revoke its pairing before enabling the destination.
Import into a denied unit under the new authority ID, with fresh pairing
and epoch, retaining client identity, versions, spent, contributions and
settled balances. Reject collisions. Reuse §7.1 seed validation and ACKs.
Recovery after retirement resumes forward under denial. Never elect a
successor on a timeout or restore the retired writer from a backup.

A full backup must round-trip all lifecycle tables, seed history, receipts,
tombstones, pending work and source fences through both SQLite backup and
supported dump/restore paths. Reject newer unknown schemas before replacement.
Treat pre-V1 files as fresh legacy inventory. Portable client JSON lacks
settlement evidence and cannot import authority, grant or live cursor state.

Use offline restore until `ServerService.ImportDB` can guarantee exclusive
writer and reader drain, closed SQLite handles, consistent WAL/SHM handling,
validated staging, fallback and restart even after runtime failure. Reopen
through `database.InitDB` in recovery mode with all grants denied. Fence the
old installation and rotate pairing credentials. Choose a new epoch above
all recorded peer and external high watermarks, re-pair and reconcile
post-backup events and usage before release. Missing peers remain fenced.
If monotonic continuity cannot be proved, retire the authority namespace
and require reviewed re-enrollment. Never restore a lease or cached ACK.

For suspected double spend, lost window or group damage, preserve before
images and compare event IDs, old/new counters, ledger and independent
node evidence. Show a dry-run delta. Require an authorized operator,
reason, evidence reference, expected revisions and unique repair ID.
Post a compensating allowance as increased finite cap or a separately
recorded credit, never decrement spent or rewrite receipts. Apply group
corrections separately and idempotently. Without evidence retain the
balance, flag uncertainty and keep unsafe access off. No bulk historical
refund from email, dates or reset counts.

## 8. Decision log and regression cases

Each row is a separate red-before-green scenario. IDs combine reviewed
head and report label because later reports reuse numbers. “A” through
“E” identify review rounds.

| Case and source                  | Reproduction                                                                                        | Required control and assertion                                                                                            |
| -------------------------------- | --------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| O1 · `cf0dab1` audit/triage P1-2 | Remote-only T0 due, maintenance before or after node tick, caps 1 and 2                             | §§3–4. One master purchase, no disabled T0 push over T1, no second debit.                                                 |
| O2 · `cf0dab1` audit/triage P2-1 | Already-enabled mixed client, 100 bytes, plus local-only variant                                    | §§4–5. All siblings updated, delivery recorded, group remains 100, old baseline cannot recharge.                          |
| A1 · `3da45f0` P1-A              | Previously renewed, revoke expiry or bulk stop during offline reconcile                             | §§4,6. Exact end and manual deny survive push, tick and restart.                                                          |
| A2 · `3da45f0` P1-B              | Global-only exhaustion or short cap, immediate stop push fails                                      | §§4–6. Retry carries actual blockers, no temporary grant or partial purchase.                                             |
| A3 · `3da45f0` P1-C              | Truncated mixed and remote-only, unchanged 80/20                                                    | §5. Live and accumulated 80/20, group 100, no new ledger delta.                                                           |
| A4 · `3da45f0` P1-D              | Two remote siblings, second central settings stale                                                  | §4. Commit both settings and invalidate subscriptions before real peer reconcile. Both show T1.                           |
| A5 · `3da45f0` P2-A              | Manual stop races ahead-node snapshot                                                               | §6. Refuse lifecycle adoption. Same desired ACK settles, next two pulls stay clean.                                       |
| A6 · `3da45f0` P2-B              | One sibling stops while another is due on the same inbound                                          | §§4,6. Full rebuild includes both current decisions. No stale pending expiry leaks.                                       |
| A7 · `3da45f0` P2-C              | Quota reset then set/toggle off                                                                     | §4. Reset clears only quota. Later manual reason survives renewal regardless of legacy flag.                              |
| B1 · `d285c22` P1-1              | Prior-month or prior-week backdate, including exact midnight                                        | §4.3. Accept literal end and revoke. No alignment-based adoption or dirty loop.                                           |
| B2 · `d285c22` P1-2              | Node on T0, master manual or quota stop in T1                                                       | §6. New revision denies before catch-up. No node-side purchase or re-enable.                                              |
| B3 · `d285c22` P2-1              | Set false while already quota-disabled                                                              | §4. Manual reason added even with unchanged enable. Retry idempotent.                                                     |
| C1 · `33fa3a2` P1-1              | Depleted T0 plus T1 stop, or operator claims spent stop                                             | §§3–4. Depletion cannot erase manual or T1 quota. Separate positive case lifts T0 quota on valid renewal.                 |
| C2 · `33fa3a2` P1-2              | Fresh boot, deliberate post-expiry stop, second boot                                                | §7. Marker present exactly once on first boot. Stop unchanged after reopen.                                               |
| D1-review · `b753550` P1         | Disabled, expired or depleted account and exhausted/non-renewable standalone on lagging or new node | §§3,6. Parent binding and spent included on add/update. Runtime stays denied. No node timer purchase.                     |
| E1 · `3067f67` P1-1              | Manually stopped cap or truncated plan, new node starts with count zero                             | §§4–6. Retain authority spent, deadline, bytes and window. Reject future period even within numerical cap. No dirty loop. |
| E2 · `3067f67` P1-2              | Warm cached Remote, account disable/bind then disabled-client cap top-up                            | §6.3. Partial RPC cannot mark full policy delivered. Observe stop and later eligible release on the same Remote.          |

Also retain `3da45f0` P3-A as a robustness case. A missing client record
must deny only the affected member where identifiable and allow healthy
siblings to converge. Keep #78 sample fences and #81 push validation intact.

## 9. Verification and rollout gates

Use real `dbtest.InitDB` fixtures, fixed injected clocks and transaction
barriers. Use `database.InitDB` for first boot, reopen and restore. Exercise
production service entries and authenticated controllers. Capture behavioral
failure on the prior supported path, then green on the change. Where V1 has
no prior API, first test the reachable legacy failure, then remove the new
guard in isolation and require the V1 test to fail for the same invariant.
A missing symbol or a skipped test supplies no behavioral evidence.

| Layer                       | Cases and acceptance                                                                                                                                                                                                                                                                                                                                                                  |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Reducer and persisted state | Run O1–E2 with duplicate, concurrent and reordered events. Assert exact IDs, revisions, reason sets, expiry, spent, window, bytes, settings, subscriptions, outbox and effective runtime. Exercise both writer orders, lost commit reply, stale editor and shared email beyond SQLite bind limits.                                                                                    |
| Time                        | Test now one millisecond before, at and after end, mid-cycle and exactly aligned revoke, inclusive last second, month 31 → February → March, leap day, ISO Sunday, repeated/missing midnight, skipped date, different master/node zones, bad zone, overflow, backward clock and delayed activation by a remote child.                                                                 |
| Accounting                  | Repeat §5 trace locally, remote-only, mixed and with two nodes. Include zero traffic, duplicate inbounds, sequence gaps, dip, stale global after reset, quota by aggregate only, late sample after delete/recreate, group reset between reports, counter correction, lost final receipt, missed reset and concurrent scheduled/manual resets.                                         |
| API and runtime             | Single, toggle, bulk, reset by email, all, parent reset, disabled bind, unbind, rename, detach, clone, import, top-up, expiry/limit reset helpers and stale full settings save. Confirm no bypass of manual/account, even after restart. Preserve protocol-specific credentials and landing restrictions.                                                                             |
| Protocol and cache          | Add cells to `internal/web/node_contract_test.go` for every new Remote call. Test missing caps, forged push marker, wrong peer/scope, stale epoch, malformed and duplicate entries, replayed grants, bad digest, alias adoption, boot change, partial ACK, direct calls and unchanged cached fingerprints. Use the same `Manager.RemoteFor` across ticks.                             |
| Recovery                    | Crash between DB commit, apply, ACK and history flush. Reopen twice. Restore pre-V1 and V1 backups, interrupted seed, missing marker, older master backup with newer node, lost stream, unsupported reader, unknown peer and concurrent repair. Compare exact balances and deny until reconciled.                                                                                     |
| Node e2e                    | Extend `internal/nodee2e/node_sync_test.go` with one master, two nodes, shared inbound and local attachment. Disconnect B at T0, renew A, spend in T1, stop, reconnect B with T0, lose ACK, restart, top up and release. Repeat with a newly added B, mixed binaries in both directions, timed-out lease, panel crash and rollback drill. Check actual RPC counts and two idle pulls. |
| Data plane                  | With real Xray test new admission immediately after credential removal, both D7 flag values, pending versus confirmed drain, co-hosted disconnects, removal/kill failure and restart filtering. Verify parent-death cleanup separately from a simulated stall, which must show unknown enforcement.                                                                                   |

**Round 1 regression gates**

| Scenario                        | Required observation                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 500 clients, one sibling edited | 499 leases keep their cutoffs and credentials. Inline initial grant serves the changed eligible link in one apply. A genuine withdrawal follows D7. Replay across boot, gate change or detach fails.                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| Delayed removal and rejection   | i1@6 removal after i2@9 revision 12 succeeds. Old and current 409 take different paths. Drop ACKs, exceed 1024 removals, reattach, compact and restart without resurrection.                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Pairing and cutover             | Reject admin, session, monitor, wrong token ID or leaf, mixed principals, HTTP, skip, redirects, replayed nonce, foreign usage and local email collision. Upgrade twice during legacy writes and verify zero live seeds. Interrupt each barrier phase and cross-panel handoff.                                                                                                                                                                                                                                                                                                                                                                           |
| Settlement and attribution      | Replay lost bucket ACKs across two landing tags and a minute flush crash. Check zero legacy overlap, D8 example, child resets, old parent period, materialized aggregate stop without overlays and rebind to another account.                                                                                                                                                                                                                                                                                                                                                                                                                            |
| Reducer boundaries              | Quarantined and over-cap inputs never calculate a purchase. Stop/resume preserves intentionally disarmed plans. Preview across midnight conflicts. Test late pre-stop first use, delayed evidence after renewal, detached offline watermark, D9 exclusions and D11 disabled-only billing.                                                                                                                                                                                                                                                                                                                                                                |
| Mutations                       | Simultaneous renewal and scheduled reset opens once across restart. No replica periodic job writes. Test split with shared credentials and failed removal, manual bulk adjustment, audited counter edit, malformed member excluded from both arrays.                                                                                                                                                                                                                                                                                                                                                                                                     |
| Scale                           | Exercise 5,000 active clients on one inbound at five-second cadence for an hour of simulated reporting, including ten lost ACKs, a 168-hour backlog fixture, one oversized single-request payload and a 64 MiB limit violation. Assert at most one live cursor per stream/window, no per-poll receipt growth, bounded staging, exact minute flush totals, duplicate/reordered chunk safety, no partial activation or missed healthy lease. Measure writer queue, WAL, memory, refresh latency and full-apply time on a documented host. Require no writer timeout, no unbounded growth and refresh inside D3 under load before enabling this fleet size. |

**Property tests.** Generate traces of commands, observations, delays,
failures and reboots against an independent model of paid intervals and
unique source receipts. Check after every prefix that authority is unique,
versions never decrease, finite spent never exceeds cap, denied scopes
cannot be bypassed, and paid steps equal the union of committed purchased
intervals. Permuting independent receipts or duplicating any command with
its original ID preserves final totals. Check conservation separately for
up/down, current window, lifetime, group epochs and historical rollups.
After a finite fault sequence, with stable state and successful delivery,
each target must reach the latest generation and become quiet. With a
permanent conflict it must remain visibly fenced without repeated dirty
writes. Persist failing seeds.

**Gates for future implementation PRs**

- Keep current `inbound_autorenew_*`, `node_client_*_sync`, shared lifecycle,
  stale-write, `node_reset_undelivered`, account, group, global and sample
  suites. Retain legacy fixtures for legacy behavior. Add explicit V1
  expectations for changed D1/D2 outcomes, including main's partial spend
  in `TestAutoRenewClients_CatchUpSpendsOneAllowancePerPeriod`.
- Run focused tests with `-race`, `make verify`, `make race`,
  `make node-e2e`, `make vulncheck`, protocol fuzzing and real
  `XRAY_E2E_BINARY` tests. Check logs for skipped gated scenarios. Require
  mixed-version binary evidence separately from same-build node-e2e.
- Shadow at least one boundary per supported mode using replay or a test
  clock, then canary an isolated enrolled set through renewal, denial,
  outage, backup and restore. Compare committed purchases, usage receipts,
  group deltas, unresolved migration counts, oldest pending ACK, denied
  lease duration and repeated generation writes. Halt expansion on any
  unexplained debit, unauthorized access, missed deny bound, duplicate
  booking, unaccounted gap or nonconvergent healthy target. Fence affected
  grants and follow §7. CI alone cannot approve activation.

## 10. Implementation sequence after design approval

Entry gates apply **before writing code**. Phase 1 requires recorded D3,
D4, D6 and D8 decisions; D7 and D10 are already owner-approved (2026-12-20).
Phase 2 requires all D1–D11, of which D7 and D10 are approved and D1–D6, D8, D9
and D11 still await the owner. Block any phase whose dependencies change until
the owner reaffirms the affected decisions. Design review or green CI alone
authorizes no implementation.

| Phase                   | Deliverable                                                                                                                                                                                                                                      | Exit condition                                                                                                     |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------ |
| 1 · Schema and protocol | Add migrations, fresh markers, IDs, journal, negotiated DTOs, auth, validators, Runtime methods and contract tests. Leave issuance disabled.                                                                                                     | Clean fresh/reopen/restore and wire rejection matrix. Old readers isolated.                                        |
| 2 · Master authority    | Build reducer, calendar evaluation, parent rules, source receipts, window settlement, projections and transactional delivery. Run in shadow with no second writer.                                                                               | O1/O2 and accounting properties pass. Shadow output is isolated and reviewed.                                      |
| 3 · Node adoption       | Implement enrollment, replica gates, leases, D7 restart and parent-death handling, durable ACKs, full-payload cache and snapshot settlement. Retire legacy writers per enrolled set.                                                             | E1/E2, mixed binaries, crash and real-core denial gates pass. No fleet rollout yet.                                |
| 4 · Operator semantics  | Show blockers, owner, end and zone, spent/remaining, paused purchase, projected catch-up cost, target enforcement lag, repair evidence and restore preview. Make stop, resume, replan, reset and top-up distinct actions with conflict feedback. | UI and API agree on all transitions. Document recovery, rehearse rollback and canary only after explicit approval. |
| 5 · Cleanup             | After migration evidence, remove superseded inference and direct shortcuts only where no legacy consumers remain. Archive regression links and ask the owner to close #82 as superseded.                                                         | No code imported from #82, no remaining dependent legacy fleet, decision and incident history retained.            |

For future routes update the scope registry, `endpoints.ts`, generated
schemas and OpenAPI, docs API copy and MDX per project guidance. Add both
locales for operator changes. Keep release/version changes and deployment
authorization separate from this design.
