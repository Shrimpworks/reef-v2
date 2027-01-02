# What comes over from v1

See also the [Calcify review](calcify-review.md).

From [dills122/reef](https://github.com/dills122/reef) at `a093599`. "Tested" means a copy was built
and its tests run on 31 December 2026. "Read" means judged from the code only.

## Bring across

| Piece | Work needed | Basis |
|---|---|---|
| Order book (`internal/book`) | None expected | Tested: passes on its own |
| Intake, streaming path and log | None to keep its speed. In v1 it skipped the role and reference-data checks; they are added | Tested: see [throughput](throughput.md) |
| Engine service (`internal/app`) | Remove Calcify hooks; add venue time and trace fields to published results | Tested: all engine tests pass as is, but the core does not build without the Calcify files. Removal looks mechanical (read) |
| Engine publish and replay (`internal/streamdirect`) | Keep the atomic output-and-position commit and the rebuild that fails closed; wire in snapshots later | Read |
| Deterministic ids, checksummed batches | Keep | Read |
| Ledger core (`calcify/finance`, still in v1; not in this repository) | Add members and clearing house accounts, wider money, transfers and recorded refusals | Tested: 54 tests pass alone, with the store, filter, wire and key-value interface it needs |
| Naive ledger as a test oracle | Keep | Tested as part of the 54 |
| Fenced, set-based projector | Keep the idea; one owner per log partition; store every movement | Read |
| Message shapes (`order_execution.proto`), source-position block | Add trace fields to trades and executions | Read |
| Per-order checks: limits, price collars, circuit breakers | Keep | Read |

## Rewrite or build new

| Piece | Why |
|---|---|
| Trade processing and clearing | Allocation, confirmation, affirmation, clearing and novation are automatic placeholder records |
| Netting | Not in the code |
| Settlement dates, calendars, sessions | Not in the code, or not wired |
| Tracing and viewer | No spans; no playback of a recorded run |

## Leave behind

- Bot arena, bot SDK and arena web app (a separate project)
- The Command-log, captured-ack and accepted-async paths; NATS; the worker that took orders from the log and asked the
  engine for each. The engine reads the log itself
- Kafka Streams finance service, its single-copy settings and the finite P3 profile
- The settlement placeholder: its tables, routes, exception queue and scores. The record names are worth a look in v1 when
  post-trade is built; the failed-payment scenario (`P2_SETTLEMENT_BREAK_REPAIR.yaml`) is kept
- Cash held per instrument lane
- The pointer, verifier, receipt and resolver chain: put member and account on the trade instead
- Most of `scripts/dev` and the compatibility SQL that defines the schema twice

## Worth remembering from v1

- Fix the machine class early. Laptop figures ran 2 to 2.7 times above the target servers.
- Keep exactly one supported way to run the full chain, so no run measures the wrong setup.
- Define what a speed claim counts, on what hardware, for how long, before chasing it.
