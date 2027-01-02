# Simulator

Two command line programs that act as the venue's outside world:

- `cmd/load-tester` sends a mixed stream of new orders, changes and cancels, and reports what came back and how fast.
- `cmd/scenario-smoke` plays one written-down scenario and checks the outcome.

The tests need nothing running:

```bash
cd services/simulator && go test ./...
```

## Load Tester CLI

`cmd/load-tester` drives mixed submit/modify/cancel traffic against the platform runtime API and prints a rich JSON session report.

What it includes:
- configurable concurrency, rate, duration, timeout
- configurable action mix percentages
- automatic reference-data and order-actor role seeding
- latency percentiles (global + per-action)
- status-code and error breakdown
- trace integrity checks (`/traces/{traceId}/events`, which the venue must have open for its own tools) for sequence continuity

### Run

```bash
cd services/simulator
go run ./cmd/load-tester \
  --base-url http://localhost:8080 \
  --duration 45s \
  --workers 12 \
  --rate 200 \
  --mode strict-lifecycle \
  --submit-pct 60 \
  --modify-pct 25 \
  --cancel-pct 15 \
  --trace-check-limit 100 \
  --report-out /tmp/reef-load-report.json
```

### Key Flags

- `--base-url`: runtime base URL
- `--duration`: total run time
- `--workers`: concurrent workers
- `--rate`: global requests/sec (`0` = unthrottled)
- `--timeout`: per-request timeout
- `--submit-pct`, `--modify-pct`, `--cancel-pct`: must sum to `100`
- `--mode`: `chaos`, `strict-lifecycle`, or `capacity-baseline`
- `--profile-mm-pct`, `--profile-inst-pct`, `--profile-retail-pct`, `--profile-noise-pct`: worker profile mix, must sum to `100`
- `--tail`: stream newly observed trades/events while running
- `--tail-interval`: tail poll frequency (for example `2s`)
- `--tail-lines`: max trade/event lines printed per poll
- `--qty-min`, `--qty-max`: quantity randomization range
- `--price-min`, `--price-max`: price randomization range
- `--trace-check-limit`: number of unique traces validated at end of run
- `--strict-min-live-orders`: strict-mode minimum local live-order depth required before modify/cancel
- `--report-out`: optional JSON report file path
- `--pretty-summary`: print a human-readable summary in console (JSON remains default output)

### Mode Guidance

- `chaos`: randomized actions regardless of order lifecycle state; useful for resilience and rejection-path testing.
- `strict-lifecycle`: forces submit when no local live orders exist, prunes clearly terminal rejected orders from worker state, and briefly backs off to submit-only recovery after stale lifecycle rejects; useful for cleaner business-throughput measurements.
- `capacity-baseline`: throughput-focused profile with submit-heavy behavior and reduced invalid modify/cancel noise; useful for capacity benchmarking.

### Profile Model

The tester now assigns workers to four behavior profiles:
- `market-maker`: tighter prices around mid, smaller frequent quote adjustments
- `institutional`: larger sizes and more modify activity
- `retail`: smaller sizes and submit-heavy behavior
- `noise`: random background flow

Before traffic starts, the load tester seeds an `order_trader` role with
`order.submit`, `order.cancel`, and `order.modify`, then binds every emitted
actor ID to that role. Persona sessions seed their named actors; default runs
seed `bot-{worker}` actors.

### Report Additions

- `acceptedBusinessOpsRps`: successful business operations per second
- `throughput`: canonical metric taxonomy with `attemptedPerSecond`, `acceptedPerSecond`, and optional `completedPerSecond`, `projectedPerSecond`, and `visiblePerSecond`
- `quality`: end-to-end success, valid-intent success, invalid-intent rate, and system-failure proxy metrics
- `rejectReasons`: grouped rejection code/reason breakdown
- `rejectTaxonomy`: reject-code counts with percentage-of-failures/rejects (includes boundary error envelopes such as `ABUSE_BLOCKED` on non-2xx responses when present)

Tail usage example:

```bash
go run ./cmd/load-tester \
  --base-url http://localhost:8080 \
  --duration 30s \
  --workers 8 \
  --rate 100 \
  --tail \
  --tail-interval 2s \
  --tail-lines 4
```

Pretty summary example:

```bash
go run ./cmd/load-tester \
  --base-url http://localhost:8080 \
  --duration 30s \
  --workers 8 \
  --rate 100 \
  --mode strict-lifecycle \
  --pretty-summary
```

Environment overrides are supported using `REEF_*` variables that match the flag names, for example `REEF_BASE_URL`, `REEF_WORKERS`, `REEF_RATE`, `REEF_DURATION`.
Set `--seed` or `REEF_SEED` to force deterministic worker random sources for non-session runs.

## Scenarios

`cmd/scenario-smoke` compiles a scenario definition into deterministic executable command steps plus replay/final-state assertions. By default it is a dry-run that emits seed requests and executable `/api/v1/orders/submit` requests without sending them. Add `--live --base-url http://127.0.0.1:8080` to seed reference/auth data, send executable submit requests, and wait for command status visibility. A test compares the dry run of the hidden-cross scenario with the report in `replay/golden`.

Live seeding uses the admin gateway routes under `/admin/v1/reference/...` and `/admin/v1/auth/...`. If the local stack was started with an admin token, set `ADMIN_API_TOKEN` before running the smoke command; generated reports redact the `Authorization` header. When submit, command-status, and read APIs are split across local roles, keep `--base-url` pointed at command submit and set `--status-base-url` and `--read-base-url` for `GET /api/v1/commands/{commandId}` and assertion reads. In the `stream-direct-nodb` materializer profile, use `--base-url http://127.0.0.1:8080 --status-base-url http://127.0.0.1:8084 --read-base-url http://127.0.0.1:8084` because `platform-api` intentionally has no runtime DB while `platform-projector-0` serves canonical command status and projected reads. For durable replay lock runs against retained streams, add `--run-scoped-command-ids` so executable command ids and idempotency keys are prefixed with the current scenario run id while order ids, trade ids, and scenario metadata remain contract-stable. On clean stacks where `/api/v1/data/availability` is expected to be globally drained, add `--require-zero-projection-lag` to make nonzero required read-surface lag fail the P1 assertion report.

For the P1 live assertion path, add `--assertions`. The report records command completion, a public-depth visibility timeline captured after the hidden sell is accepted and before the first visible buy is submitted, own-order final lifecycle and filled quantities, participant-scoped fill proof from `/api/v1/orders/fills`, public trade tape facts, end-state public depth non-leak proof, `/api/v1/data/availability` source/freshness metadata, and projection lag rows.

For a P1 lock gate, attach replay/checksum evidence and require it so a live report cannot pass without the replay proof. Strict P1 mode also requires `visibilityTimeline.publicDepthHiddenRestingExposed=false` with at least one `visibilityTimeline.publicDepthChecks` row; `scenario-smoke` records this in the live report and folds it into `replayChecksum` when the replay artifact omits it. Use `--attach-replay-to-report` with `--replay-check-report` to attach a replay artifact to an existing smoke report without resubmitting deterministic commands.

For the P2 settlement assertion path, seed the narrow settlement fact bundle before the assertion smoke so the report reads the runtime API rather than an offline artifact:

```bash
make dev-scenario-smoke SCENARIO=../../packages/scenario-definitions/scenarios/v1/P2_SETTLEMENT_BREAK_REPAIR.yaml SCENARIO_RUN_ID=p2-settlement-live ARGS="--live --base-url http://127.0.0.1:8080"
make dev-seed-p2-settlement-facts SCENARIO_RUN_ID=p2-settlement-live
make dev-scenario-smoke SCENARIO=../../packages/scenario-definitions/scenarios/v1/P2_SETTLEMENT_BREAK_REPAIR.yaml SCENARIO_RUN_ID=p2-settlement-live ARGS="--live --base-url http://127.0.0.1:8080 --assertions --seed-reference=false --pretty"
```

From `services/simulator`:

```bash
go run ./cmd/scenario-smoke \
  --scenario ../../packages/scenario-definitions/scenarios/v1/P1_GOLDEN_HIDDEN_CROSS_T1.yaml \
  --scenario-run-id p1-golden-hidden-cross-local \
  --pretty
```

Add `--live --base-url http://127.0.0.1:8080 --assertions` to play it against a running venue and check the result.

## Persona Session Support

The load tester supports config-driven persona sessions (named actors, strategies, market universe, groups, deterministic seeds, and deterministic faults).

Example session file:
- [`packages/scenario-definitions/persona-session.example.yaml`](../../packages/scenario-definitions/persona-session.example.yaml)
