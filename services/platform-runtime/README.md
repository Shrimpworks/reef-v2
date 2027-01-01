# Platform Runtime

This service is the Kotlin-based Reef platform runtime. It is the core artifact
used by the default Reef-only profile; optional products attach through
product-neutral route and risk extension ports.

Responsibilities:

- expose HTTP and WebSocket APIs
- handle platform commands
- orchestrate domain workflows
- persist canonical state
- publish domain events
- build read models for UI consumption
- integrate with the matching engine
- expose generic admin/data gateway contracts without importing optional-product implementations

Current state includes:

- Kotlin source and Gradle build scaffold
- `GET /health`
- routes without a version, for the venue's own tools only: `POST /orders/submit`, `/orders/cancel` and `/orders/modify`,
  `GET /orders`, `/orders/{orderId}`, `/trades`, `/events` and `/traces/{traceId}/events` (everybody's orders and trades),
  and everything under `/reference/` and `/auth/`. They need `PLATFORM_LEGACY_MUTATION_ROUTES_ENABLED=true` and the header
  `X-Reef-Internal-Route: true`, and answer other machines only with `PLATFORM_INTERNAL_HTTP_MODE=enabled`
- `POST /api/v1/orders/submit` (requires `X-Client-Id` + `Idempotency-Key`)
- `POST /api/v1/orders/cancel` (requires `X-Client-Id` + `Idempotency-Key`)
- `POST /api/v1/orders/modify` (requires `X-Client-Id` + `Idempotency-Key`)
- `GET /api/v1/commands/{commandId}` with provider-neutral command status
- participant-scoped own-order/fill reads, public market-data snapshots/depth/trade tape/bars, and data-availability inventory
- scenario-scoped settlement facts, obligation, exception, ledger, proof, and score reads
- reference data endpoints for instruments, participants, and accounts
- query endpoints for orders, trades, events, and trace timelines
- transport path to the Go matching engine over HTTP or gRPC
- unit-testable API and application layers
- runtime-to-engine transport selection (`ENGINE_TRANSPORT=http|grpc|grpc-stream`)

What an answer to an order, a cancel or a change means when commands go through the log (`stream-ack`):

| Answer | Meaning | What to do |
|---|---|---|
| 202 | The log has the command. It will be carried out once, whatever fails next. | Ask for the result at `statusUrl`. |
| `COMMAND_OUTCOME_UNKNOWN`, or no answer | It may have been placed. | Ask at `statusUrl`, or send it again with the same `Idempotency-Key`. |
| `COMMAND_NOT_PLACED`, or any refusal that names a reason | It was not placed. | Send it again if you still want it. |

Sending the same command again is always safe: a second copy is recognised by intake, and if not there,
by the engine. At `statusUrl`, `UNCONFIRMED` means that intake has the command but does not know whether
the log does.

`GET /readyz` answers 503 when something this process needs is missing, or when one of its background
loops has errors or has stopped. `GET /health` only says that the process is up.

Current persistence caveat:

- durable mode uses explicit domain-schema table names instead of relying on JDBC `currentSchema`
- migration-owned runtime/auth/boundary table definitions are applied automatically by local dev startup/reset
- the runtime defaults to `RUNTIME_DB_BOOTSTRAP_MODE=validate`; `compat` remains available only as a local repair fallback
- narrowing/removing service-side compatibility bootstrap code is still pending
- the intended direction is split-ready domain schemas (`runtime`, `boundary`, `auth`, `admin`) with migration-owned tables and procedure-first critical write paths

Run locally when Gradle is available:

```bash
cd services/platform-runtime
GRADLE_USER_HOME=/tmp/reef-gradle ./gradlew test
RUNTIME_PERSISTENCE=inmemory GRADLE_USER_HOME=/tmp/reef-gradle ./gradlew run
```

`./gradlew test` skips the tests that need a database. From the repository root, this runs every
test against a throwaway Postgres, or only the ones you name:

```bash
./tests/database/run.sh
./tests/database/run.sh --tests '*OrderViewsTest'
```

A new database test takes its connection from `TestDatabase`. It then gets a migrated database of its
own, and is skipped when there is none.

Transport config:

- `PLATFORM_HTTP_SERVER=jdk|netty` selects the runtime HTTP adapter (default `jdk`). The `netty` adapter is currently a measured hot-path adapter for submit/status/internal stats during no-DB ceiling tests.
- `PLATFORM_NETTY_BOSS_THREADS=1`, `PLATFORM_NETTY_WORKER_THREADS=0`, `PLATFORM_NETTY_APPLICATION_THREADS`, and `PLATFORM_NETTY_APPLICATION_MAX_PENDING_TASKS=2048` tune the Netty adapter. `0` worker threads uses Netty's default event-loop sizing; blank application threads use a CPU-aware runtime default.
- `ENGINE_TRANSPORT=grpc` (Docker dev default; real gRPC client path to matching-engine)
- `ENGINE_TRANSPORT=grpc-stream` (experimental submit-order lane transport using persistent bidirectional gRPC streams; cancel/modify fall back to unary gRPC)
- `ENGINE_TRANSPORT=http` (legacy HTTP client path, useful for A/B comparisons)
- `ENGINE_GRPC_STREAM_LANES=16` and `ENGINE_GRPC_STREAM_QUEUE_CAPACITY=100000` tune the experimental stream transport lanes and per-lane in-flight capacity.
- `MATCHING_ENGINE_BASE_URL` for HTTP transport (default `http://localhost:8081`)
- `MATCHING_ENGINE_GRPC_TARGET` for gRPC transport target (default `localhost:9081`)
- `ENGINE_GRPC_DEADLINE_MS` for runtime-to-engine gRPC command deadlines (default `2000`)

External boundary config:

An unknown value for one of the modes below stops the start.

- `EXTERNAL_API_AUTH_MODE=allow-all|static-token` (default `allow-all`)
- `EXTERNAL_API_TOKENS=client-1:token-1:actors=bot-1:participants=participant-1:accounts=account-1` (used by `static-token`; non-local deployments require actor, participant, and account scopes per client)
- `EXTERNAL_API_RATE_LIMIT_MODE=allow-all|fixed-window` (default `allow-all`)
- `EXTERNAL_API_RATE_LIMIT_MAX` (default `120`)
- `EXTERNAL_API_RATE_LIMIT_WINDOW_SECONDS` (default `60`)
- `EXTERNAL_API_ABUSE_BREAKER_MODE=off|reject-rate` (default `off`)
- `EXTERNAL_API_ABUSE_BREAKER_ENABLED=true|false` (default `true` when mode is `reject-rate`)
- `EXTERNAL_API_ABUSE_BREAKER_REJECT_RATE_ENABLED=true|false` (default `true`)
- `EXTERNAL_API_ABUSE_BREAKER_MAX_REJECTS` (default `50`)
- `EXTERNAL_API_ABUSE_BREAKER_WINDOW_SECONDS` (default `30`)
- `EXTERNAL_API_ABUSE_BREAKER_BLOCK_SECONDS` (default `60`)
- `EXTERNAL_API_ABUSE_BREAKER_REJECT_CODES` comma list (default `INVALID_STATE,NOT_FOUND,REFERENCE_DATA_ERROR,VALIDATION_ERROR`)
- `EXTERNAL_API_ABUSE_BREAKER_ROUTES` comma list (default `/api/v1/orders/submit,/api/v1/orders/modify,/api/v1/orders/cancel`)
- `EXTERNAL_API_ABUSE_BREAKER_ROUTE_POLICIES` optional comma list of `route:maxRejects/windowSeconds/blockSeconds` (example: `/api/v1/orders/modify:10/30/120`)
- `EXTERNAL_API_ABUSE_BREAKER_WARN_ONLY=true|false` (default `false`)
- `EXTERNAL_API_AUTHORIZATION_CACHE_TTL_MS` (default `1000`) bounds how long submit/cancel/modify hot paths reuse actor-role and role-permission reads before rechecking persistence.
- `EXTERNAL_API_REFERENCE_DATA_CACHE_TTL_MS` (default `1000`) bounds how long submit hot paths reuse instrument/participant/account validation results before rechecking persistence.
- `EXTERNAL_API_IDEMPOTENCY_STORE=inmemory|postgres` (default `inmemory`)
- `EXTERNAL_API_COMMAND_CAPTURE_MODE=postgres|inmemory|disabled` (default `postgres`)
- `EXTERNAL_API_COMMAND_PROCESSING_MODE=sync-result|stream-ack` (default `sync-result`, which waits for the engine; `stream-ack` is the fast path and requires the configured JetStream or Kafka-compatible durable provider)
  Both make the same checks. On the fast path, a command whose actor lacks the permission gets 403 `AUTHORIZATION_ERROR`,
  and an order naming an instrument, participant or account that does not exist gets 400 `REFERENCE_DATA_ERROR`, before
  anything reaches the log. Repeating an accepted command still gets 202. These refusals are stored only with
  `EXTERNAL_API_BOUNDARY_REJECTION_LOG=postgres`, or `auto` (the default) when a risk control uses Postgres; `off` never stores them.
- `RUNTIME_PERSISTENCE=postgres|inmemory|noop` has no default: without it the runtime does not start. `inmemory` loses all orders and trades at a restart (`noop` is benchmark-only: keeps reference/auth setup data but drops command outcomes, orders, trades, events, canonical facts, and projections)
- `STREAM_ACK_INTAKE_STORE=postgres|inmemory` selects stream-ack idempotency/intake reservation storage. For no-DB long soaks with `inmemory`, keep `STREAM_ACK_INMEMORY_INTAKE_MAX_ENTRIES` positive to bound replay-window memory and use `STREAM_ACK_INMEMORY_INTAKE_SHARDS` to reduce monitor contention.
- `STREAM_ACK_PUBLISHER=stream|log|noop` selects the stream-ack publisher override. `noop` is benchmark-only and must not be used for durable acceptance claims because the response no longer proves broker append.
- `PLATFORM_RUNTIME_ROLE=materializer` consumes durable venue-event batches and persists compact canonical command outcomes. Submit outcome payloads carry the `acceptedOrder` projection fact, so no-DB direct-consume projection can rebuild order rows without enabling `command_log.command_payloads`.
  A command that reached the engine twice has two results. The first keeps the command id. A later one is stored as
  `<command id>#<partition>:<stream sequence>`: in full if the engine accepted it, or as a record tied to no order if it
  was refused. Two different results for the same place in the stream still stop that batch.
- `PLATFORM_LEGACY_MUTATION_ROUTES_ENABLED=true|false` (code default `false`; local compose default `true`; legacy mutation and reference-data POST routes also require `X-Reef-Internal-Route: true`)
- `RUNTIME_DB_BOOTSTRAP_MODE=validate|compat` (default `validate`, which only checks the tables; `compat` creates them from an older copy, use it only for local repair/debug)

Command status lookup:
- `GET /api/v1/commands/{commandId}` returns command status from the materialized outcome, the event batch, the stream reference or the command capture, whichever is furthest along.

Operational stats endpoint:
- `GET /internal/boundary/abuse/stats` (returns breaker mode/config and counters: `trips`, `blocks`, `releases`, `activeBlockedClients`)

When `EXTERNAL_API_IDEMPOTENCY_STORE=postgres`, the runtime reuses:

- `RUNTIME_DB_URL`
- `RUNTIME_DB_USER`
- `RUNTIME_DB_PASSWORD`

The Postgres boundary stores create/read `boundary.api_idempotency_records` and `boundary.api_command_captures` by default.

Current limitation:

- local verification in the Codex sandbox may still need elevated execution because Gradle opens local coordination sockets
- CI is configured to run the Kotlin test suite through the checked-in wrapper

Build guidance:

- follow [`docs/steering/architecture.md`](../../docs/steering/architecture.md)
- follow [`docs/steering/kotlin.md`](../../docs/steering/kotlin.md)
- start as a modular monolith with clear bounded contexts

Admin CLI:

- entrypoint: `com.reef.platform.admin.AdminMainKt`
- commands include:
  - reference upserts (`instrument-upsert`, `participant-upsert`, `account-upsert`)
  - role/permission admin (`role-upsert`, `role-assign`, `roles-list`, `actor-roles`)
  - calendar and override management (`calendar-upsert`, `calendar-list`, `override-upsert`, `override-list`)
  - simulation controls (`sim-start`, `sim-pause`, `sim-stop`, `sim-state`)
  - trace inspection (`events-recent`, `trace-events`)

Order command authorization:

- submit/cancel/modify require actor role permissions (`order.submit`, `order.cancel`, `order.modify`)
- local seed scripts can upsert `order_trader` through internal `/auth/roles` and `/auth/actor-roles` endpoints
- those HTTP seed endpoints are guarded by `X-Reef-Internal-Route: true` and the same flag as reference-data seed endpoints
