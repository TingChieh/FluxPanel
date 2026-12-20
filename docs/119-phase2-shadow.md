# Phase 2 renewal replay

[Design 119](119-client-renewal-state-machine.md) fixes the product decisions.
This implementation exercises the authority inside an isolated replay. It has
no startup registration, HTTP entry point, live traffic callback, outbound
transport, lease issuer or Xray operation. Legacy jobs remain the only live
writers. Do not seed the panel database. The Phase 1 reader fence still
refuses a database with lifecycle rows.

## Reproduce

From the repository root, use Go 1.27 with CGO and SQLite support.

```sh
make dist-stub
go test -count=1 -v ./internal/web/service -run 'TestRenewalShadowLegacyComparison|TestShadowO[12]'
go test -race -count=1 -shuffle=on ./internal/web/service -run '^(TestShadow|TestRenewalShadow|FuzzRenewal)'
go test ./internal/web/service -run '^$' -fuzz '^FuzzRenewalConservation$' -fuzztime=30s
```

The first test runs the real legacy renewal on a disposable panel fixture,
then checks the same economics in a separate SQLite database. It checks
that the live fixture has unchanged traffic and no lifecycle journal writes.
These are the expected differences for a 30-day policy with two allowances.

| Replay                    | Legacy purchases | Shadow purchases | Legacy group bytes | Shadow group bytes |
| ------------------------- | ---------------: | ---------------: | -----------------: | -----------------: |
| Remote only, one day late |                0 |                1 |                100 |                100 |
| Local, 95 days late       |                2 |                0 |                100 |                100 |
| Local, one day late       |                1 |                1 |                  0 |                100 |

O1 runs remote settlement on either side of the boundary with caps one and
two. O2 replays local, mixed and two remote sources with a shared inbound,
duplicate receipts, a late final report and a minute flush. The last live
window has 9 up and 2 down. Lifetime, group and pending plus flushed history
each have 92 up and 22 down. The account example charges 40 on rebind or
10 if the parent reset while detached. The generated traces compare every
prefix against an independent model of paid days and directional traffic.

## Reviewing an additional trace

Use `renewal_replay_test.go` as a fixture builder. Each call to
`service.NewRenewalShadow` creates a private, single-connection SQLite
database with the unchanged Phase 1 schema and disposable projection tables.
Close the replay when finished. The fixture supplies trusted, synthetic
identities, explicit intent, reviewed starting balances and new zero-based
streams. It must represent a complete connected set. Use one source per
client and origin, and one link per inbound. The local origin has node
number zero and a distinct synthetic target ID for wire validation.
Use synthetic credentials only. Full deliveries and event images are private.

- Drive `Apply` with a fixed authority time in UTC milliseconds, explicit
  epoch, command ID, actor and one action. Operator inputs carry expected
  contract and applicable member revisions. Drive `tick` per owning contract
  independently of source reachability. A preview conflict rolls back the
  proposed command. Resubmit an explicit confirmation against the fresh
  period, revision, deadline and step count.
- Pass Phase 1 snapshot bytes to `Settle` with the independently supplied
  peer and enrollment. Local input is an already captured cumulative batch
  with a collector epoch and ordered sample sequence. The replay does not
  consume live reset-on-read counters. Run `Flush` at simulated minute
  boundaries. The receiver retains final cursors during the replay.
- Inspect `Review` for decisions, stop provenance, parent contributions,
  counters, link gates and pending work. Its remote cutoff is an upper
  bound with a 30-second maximum and a two-second uncertainty budget.
  Maintenance does not extend it. Simulate refreshes every five seconds.
  Disabled nodes retain calendar obligations. Withdrawals require immediate
  credential denial. Actual session drain remains unknown in a replay.
  The D7 runtime must restart immediately with the flag enabled or coalesce
  for at most 30 seconds otherwise.
- Read `Pending` for exact full configurations and digests. The generation
  comparison is the shadow dirty indicator. Feed matching synthetic
  acknowledgements to `Confirm`. These settle configuration only. A move
  first withdraws the old links. Completion requires current confirmation,
  final usage, reviewed drain evidence and fresh streams. Repair preserves
  the last good balance and requires a separate release from manual stop.

## Boundaries

The replay reloads the connected set inside its writer for each transaction.
It is intended for bounded traces. Closing it discards the private database.
Replay from the reviewed seed and inputs to repeat a run. It does not
establish process-crash durability, adoption, identity migration, scale or
fleet readiness. A shadow configuration ACK gives no evidence about real
credential removal or session drain.

The V1 usage DTO carries one activation tuple. If both a parent and its
child need separate delayed first-use evidence, the replay quarantines the
ambiguous seed and rejects a second delayed edit. Resolve the representation
before enabling that combination. No new DTO, pairing rule or inferred
activation is introduced.

Minimum-reader checks, mixed binaries, real Xray denial and restart,
backup and restore drills, long-running scale and canary evidence remain
external gates. Same-build node tests exercise existing behavior only.
