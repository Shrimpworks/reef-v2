# Calcify financial ledger: decision inventory

> Working note by an AI agent, 31 December 2026. Code claims come from reading; nothing was run.
> `reef:` is dills122/reef and `reef-records:` is dills122/reef-records.

Purpose: decide what to reuse for a multi-machine post-trade simulator (follow one trade end to end, watch it under load, kill a machine and have a checker find nothing lost, duplicated or unbalanced).

## How this was checked

- Sources: `reef` (head `a093599`, read only) and the Calcify work records clone.
- Code claims come from reading the source. **No test, build or benchmark was run.** All performance figures are quoted from the project's own documents.
- "By reading" means a behaviour I inferred from the code and did not reproduce.
- Not every calcify file was read. See the last section.
- Paths below: `finance/` = `services/platform-runtime/src/main/kotlin/com/reef/platform/calcify/finance/`.

Codes used in the table:

- **Status**: `code` = runs in an opt-in JVM role; `frozen` = the finite proof path; `test` = test-only; `design` = document only.
- **Backing**: E external source, M measurement, R reasoning, O owner choice, Od decided by an agent under delegation.
- **Origin**: S single server, A arena workload, T 10k trades/s target, `-` none of these.

## Read this first

- There are two ledgers. `FinanceLedger` is the frozen "finite" proof (tiny bounds, whole-state work per decision). `CapacityLedger` is the one worth lifting. `Main.kt` selects it with `CALCIFY_CAPACITY_PLAN_FILE`; it is in no compose stack. (The line in `CALCIFY_CAPACITY_PROFILE.md` saying the launcher role in Main is not built is out of date.)
- The pure ledger is small, deterministic and JDK-only. It is the reusable asset.
- The service around it is **single-instance in practice**: by reading, a second instance or a task moving between instances makes processes exit. It cannot be the multi-machine runtime as it stands.
- The capacity profile's broker and crash tests are **not run in CI**.

## Summary

| ID | Decision | Status | Backing | Origin | Verdict |
| --- | --- | --- | --- | --- | --- |
| A1 | Flat accounts, no participant hierarchy | code | O, Od | A | ADAPT |
| A2 | Exact int64 units and nanos; one cash asset | code | R | - | ADAPT |
| A3 | Issuance account; every asset sums to zero | code | R | - | KEEP |
| A4 | Cash held per lane | code | O, M | T, S | DROP |
| A5 | Lifetime budgets on captures, controls, attempts | code | O | S | DROP |
| A6 | Configuration digest bound into chain genesis | code | R | - | KEEP |
| D1 | Atomic gross DvP in one decision | code | O, E, R | - | KEEP |
| D2 | Unreserved; balances checked only at settle | code | O | - | ADAPT |
| D3 | First settle follows capture at once | code | Od | A | ADAPT |
| D4 | Combined `capture-settle-v1` decision | code (opt-in) | M, O | T | DROP |
| D5 | Funding and repair are operator controls | code | O | - | ADAPT |
| R1 | No reservations or credit in the ledger | code (absence) | O | - | ADAPT |
| R2 | Arena receivable-credit policy | design + JS model | E, R | A | DROP |
| O1 | One obligation per trade, PENDING or SETTLED | code | O, R | - | ADAPT |
| O2 | Numbered attempts, manual repair | code | R | - | ADAPT |
| O3 | Refusals are not recorded | code | O, R | - | ADAPT |
| O4 | Refused captured trade stops the lane | code | R | - | DROP |
| I1 | Action key + input digest idempotency | code | R | - | KEEP |
| I2 | Business execution key, deterministic trade id | code | R | - | KEEP |
| I3 | Canonical length-framed encoding | code | R | - | KEEP |
| Q1 | One writer per ledger; decision log is the order | code | O, R | - | KEEP |
| Q2 | Two input topics merged by timestamp trick | code | R | - | ADAPT |
| Q3 | Lanes = engine partitions (instrument groups) | code | Od, M | T | ADAPT |
| C1 | Hash-chained decisions carrying their input | code | R | - | KEEP |
| C2 | Per-decision state commitment (Patricia trie) | code | M, R, E | T | KEEP |
| C3 | Unkeyed digests, no external anchor | code | R | S | ADAPT |
| C4 | Lagged, hybrid and sliced commitment variants | design | M, R | T | DROP |
| C5 | Reference implementation and Python goldens | test | R | - | KEEP |
| S1 | Kafka Streams exactly-once, RocksDB, changelog | code | R, M | - | KEEP |
| S2 | Replication factor 1, zero standbys, pinned | code | R | S | DROP |
| S3 | Restore rebuilds memory by full store scan | code | M | S | ADAPT |
| S4 | Head check against a startup snapshot of the log | code | R | S | ADAPT |
| S5 | Evict settled trades from memory (D-059) | code | M, O | T, A | ADAPT |
| S6 | Lane snapshot file on clean close | code | M, O | T | DROP |
| P1 | SQL read model from the decision log | code | R | - | KEEP |
| P2 | Projector inside the ledger process, epoch fence | code | O | S | ADAPT |
| P3 | SQL schema: current state, no legs, no time | code | R | - | ADAPT |

## Account and asset model

**A1. Flat accounts.**
- What: an account is a string id. Positions are keyed (account, asset). The capacity ledger admits an account on its first `Fund`; the finite one has a fixed set of 2 to 16.
- Why: D1 generalised the fixture's "buyer/seller" names; "accounts are state" was taken under delegation.
- Problems: no participant, client, custodian or house accounts; no open, close or freeze; a trade for a never-funded account is refused.
- Verdict ADAPT: keep the (account, asset) position key, add participant to account hierarchy and explicit account opening. A visitor needs to see who owns what.

**A2. Integer money.**
- What: quantity in whole units, price in nanos, cash in nanos, all int64; overflow is refused, never wrapped. One cash asset per plan; a security's asset id is its instrument id.
- Problems: **the issuance account holds minus the sum of all funding, so one lane ledger can ever issue at most 9.22e18 nanos of an asset, about $9.2 billion of cash** (by reading `planLegs`; there is no withdraw input to give it back). A single trade's notional has the same cap. No currencies, FX, fees or rounding rules.
- Verdict ADAPT: keep exact integers; use a wider type or coarser cash unit and allow several cash assets before "institutional" sizes.

**A3. Balanced issuance.**
- What: `Fund` moves value from one opening account to a real account. Each asset sums to zero per ledger; the opening account never goes positive, others never negative. Checked per decision (legs balance) and in full at restore.
- Problems: the invariant is per lane ledger; nothing checks across lanes.
- Verdict KEEP: this is the checker's definition of "balanced".

**A4. Cash per lane.**
- What: each lane holds its own cash for each account; the operator splits funding across lanes (`CapacityControlWriter.fundCash`).
- Why: one writer per lane for throughput (sharding option S1, owner-accepted capacity goal).
- Problems: a trade can fail for cash in one lane while cash is idle in another. Rebalancing is designed (C1/C3) but **no transfer or withdraw input exists**, so it cannot be done at all today.
- Verdict DROP: 10k is not the simulator's goal. Use one cash book per participant. One lane measured 6.6k to 8.2k trades/s on a laptop (project rule: laptops overstate servers 2 to 2.7x) and about 3.5k on a Xeon c-32. If you shard to teach sharding, make cash movement a first-class two-step transfer with a cross-shard conservation check.

**A5. Lifetime budgets.** `maxCaptures`, `maxObligations`, `maxSettleAttempts`, `maxControls`, projector `sequenceBound`. These came from the bounded proof. A capture that hits a budget is not a benign refusal, so the lane stops. DROP; make them metrics and alerts.

**A6. Genesis binds configuration.** The chain's first link hashes the config digest, so a store or log from another configuration is rejected. KEEP (it also means config changes need a new ledger; version that deliberately).

## DvP semantics

**D1. Atomic gross delivery versus payment.**
- What: settle is four legs (cash buyer to seller, security seller to buyer) in one decision, all or nothing, one trade at a time.
- Backing: owner D2; PFMI exchange-of-value principle cited as an analogy only.
- Problems: no netting, no CCP or novation, no partial settlement, no fees.
- Verdict KEEP: simple, visible, and easy for a checker to verify. Add netting or a CCP later as separate stages that emit obligations.

**D2. Unreserved.** Nothing is earmarked at trade time; settle compares balances then. A shortfall records `INSUFFICIENT_CASH` or `INSUFFICIENT_SHARES` and leaves the obligation pending. ADAPT: keep the check; decide separately whether to show holds (see R1).

**D3. Immediate settlement.**
- What: with `autoSettle`, the processor decides `Capture` then `Settle` attempt 1 in the same record (two decisions, "two-step", the default).
- Why: instant post-trade profile for the arena.
- Problems: there is no settlement date or settlement calendar; a delayed settle must be sent as an operator control.
- Verdict ADAPT: keep two separate decisions, and let a settlement scheduler issue `Settle` at the simulated T+n.

**D4. `capture-settle-v1`.** One decision per booked trade, 1.33 to 1.39x less stream-thread CPU on the real stack (1.6x without a broker). It adds a second code path through ledger, projector and tools. DROP: it exists only for 10k.

**D5. Operator controls.** `Fund` and `Settle` must carry `authority = OPERATOR`, else `UNAUTHORIZED`. That field is self-declared by whoever writes the message; the real control is the topic ACL (finite profile has an ACL isolation test). ADAPT: keep the role split; do not present the field as authentication.

## Reservations and credit

**R1. None in the ledger.** Inputs are only `Capture`, `CaptureSettle`, `Fund`, `Settle`. No holds, limits, borrowing or lending. `scripts/dev/calcify-financial/reservation-model.mjs` is a small fixture model; `calcify/financial/FinancialKernel.kt` (test sources) is an earlier JSON-state prototype with a due queue, continuation and exception records. ADAPT: pre-trade limits belong in the venue risk gate; post-trade can add position earmarks if the lesson needs them.

**R2. Arena credit policy** (`CALCIFY_ARENA_CREDIT_POLICY.md`): receivable-backed credit with per-account and pool caps and a 30 s expiry; executable JS reference model, never integrated into the ledger, uses its own "minor units". DROP: a game-fairness feature.

## Obligations and statuses

**O1. Obligation.** One per execution, `PENDING` or `SETTLED`, residual cash and shares either full or zero. No instruction, matching, affirmation, allocation, cancel, correction, buy-in or terminal fail. ADAPT: the state-machine shape is reusable; an institutional simulator needs the longer lifecycle, and this is most of the new domain work.

**O2. Attempts and repair.** Each settle attempt has a number and a recorded outcome; repeating a number is `PRIOR_ATTEMPT`; settling twice is `ALREADY_SETTLED`. Retry is manual (`repair`). Funding does not wake pending trades. ADAPT: keep numbered attempts, add an automatic retry queue with a defined order.

**O3. Unrecorded refusals.** Unknown account, unauthorized, invalid input, conflicts, budgets and so on produce no decision, only a process counter. ADAPT: a visitor and a checker need to see every rejected input; write a rejection record (in the decision log or an exception log).

**O4. Stop the lane.** A captured trade the ledger refuses (other than a redelivery) throws; the lane stops with the input retained; recovery is fund and restart. Good instinct (never silently skip an executed trade), bad operation: one unfunded account halts every trade in the lane. Self-trades (buyer = seller) would also stop it; the matcher's self-trade prevention makes that unlikely. DROP the stop; ADAPT to a recorded suspense item that blocks only that trade.

## Identities and deduplication

**I1. Action key + input digest.** Every input has (namespace, domain, actionId). Same key and same bytes is `PRIOR_RESULT`; same key and different bytes is `ACTION_CONFLICT`; neither changes state. This makes retries safe for any producer. KEEP. Cost: every key is kept for the life of the ledger (in memory, or in the store plus a bloom filter when evicting).

**I2. Execution identity.** (run, session, instrument, executionId), a second guard independent of the action key. The matcher's id is `exec-v2-` + SHA-256 over run, session, instrument, both order ids, incoming sequence and match ordinal, so it is stable across retries (`services/matching-engine/internal/app/service.go`). The capture action key uses only `executionId`, which is safe because of that; any new producer must keep the property. KEEP, and use `executionId` as the end-to-end trace key.

**I3. Canon encoding.** Length-framed, strict UTF-8, domain labels; text non-blank, no control characters, at most 128 bytes. All digests depend on it. KEEP.

## Ordering

**Q1. Single writer, decision sequence is the truth.** Each lane is one Streams task on one thread; decisions are numbered; each published decision carries its input. Owner choice D7 ("order is established in the processor's own transactional history"). KEEP: it makes replay, followers and checking straightforward.

**Q2. Two inputs merged by timestamp.** Controls are stamped 0 and captures at least 1 so buffered funding beats buffered trades. With `max.task.idle.ms = 0` the interleaving depends on what has arrived, so **replaying the input topics does not necessarily reproduce the decision log**; only the decision log is authoritative. Also, by reading, output records inherit the extracted timestamp (0 or 1 for controls and resolver captures), so Kafka timestamps are useless for tracing or time retention. ADAPT: one input log per ledger partition (all producers append to it), then input order is decision order.

**Q3. Lane = instrument group**, aligned with the engine's (run, session, instrument) partitioning. A hot instrument is limited to one thread. ADAPT: choose partitions for the lesson; with one cash book this becomes one ledger partition at first.

Scarce funds are first come, first served. There is no priority or gridlock resolution.

## State commitment and verifier chain

**C1. Decision chain.** `checksum = SHA-256(label, priorChain, sequence, stateDigest, action, inputDigest, disposition, legs)`; genesis from the config digest. Verified by: the projector (link, checksum, input digest), restore (head checksum), launcher (restored head equals log head), tests. KEEP.

**C2. State commitment.** `stateDigest` covers positions, executions, obligations, attempts and actions via an incremental path-compressed trie (`FlatStateTrie`).
- Why: the first design hashed the whole state per decision (25 ms at 10k entities, 344 ms at 100k, per the design doc).
- Status: running, while its design document is still marked draft, not accepted (reviews returned "Ready with follow-ups" for the trie, "Not ready" for other parts).
- Problems: about 40% of lane CPU; about 350 B of heap per trade; entities are never deleted.
- Verdict KEEP: the cost does not matter at simulator rates, it is self-contained and well cross-tested, and it gives leader, follower and checker an equality test at every sequence number.

**C3. What it does not prove.** The digests are unkeyed (design 3.5): anyone who can write the log or store can forge them, and a truncated or rolled-back log is still internally valid. The projector does not check `stateDigest` or re-decide. Nothing at capacity start-up verifies the whole log from genesis. ADAPT: the checker (on another machine) should remember the highest (sequence, checksum) it has seen and replay the log itself. Sign the head only if forgery is part of the lesson.

**C4. Variants not built:** lagged commitment (design 5.6, last review "Not ready"), hybrid creation-chain commitment (needs owner), rotating sealed slices, commitment v2. DROP all. Rotation is replaced by "one run, one ledger".

**C5. Cross-checks.** A naive reference (`StateCommitment`, `StateTrie`) and an independent Python encoder reproduce committed golden vectors. KEEP. Note the Python script checks goldens only; **there is no independent tool that verifies a real decision log**.

## State stores and recovery

**S1. Exactly-once Streams.** Input offset, state writes, changelog and decision output commit in one Kafka transaction; RocksDB is rebuilt from the changelog. KEEP the atomicity pattern (or an equivalent replicated log). lz4 compression is on. A proposed cut in store writes was prototyped but not merged.

**S2. Single-server settings.** `replication.factor = 1` is hard-coded in `FinanceTopology.streamsProperties` (inherited by capacity, so the changelog has one copy) and `num.standby.replicas = 0` is required by `verifyPinned`. Session timeout 6 s. DROP: killing the broker machine would lose the ledger's durable state. Use 3 brokers, replication factor 3, `min.insync.replicas` 2.

**S3. Restore.** On every task activation the store is scanned, the trie rebuilt and the result must hash to the stored head's `stateDigest`; about 11 s per million trades (after a clean stop, the snapshot path takes about 0.9 s per million). Standby replicas would copy RocksDB but would **not** avoid this in-memory rebuild. ADAPT: a warm follower that applies the decision log to its own in-memory `CapacityLedger` and compares checksums; it gives fast failover and is half of the checker.

**S4. Startup head check.** `CapacityLauncher.start` reads each lane's log head once; every later `CapacityProcessor.init` compares against that old value. By reading: after any task re-initialisation or migration once the lane has advanced (failover, scale-out, transaction recovery), the check fails and the Streams client shuts down; only a process restart clears it. It fails closed (no corruption) but defeats failover. ADAPT: read the head at each `init`, under fencing, or check against the committed changelog position.

**S5. Eviction.** Settled trades leave memory and are read back from the store, with a bloom filter; on by default; differential tests show identical decisions. ADAPT: construct the ledger without a backing store first; enable only if sessions reach millions of trades (6 to 8 GB of heap per million without it).

**S6. Lane snapshot.** Written on clean close, used once. The project documents that it is not authentication: a rewritten snapshot can omit a pending obligation or clear filter bits (double booking). DROP: a warm follower is better, and a killed machine leaves no snapshot anyway.

## Projection to SQL

**P1. Read model from the log.** One Postgres transaction per batch: lock the checkpoint row, fence the owner epoch, verify chain and input digest, write set-based rows, advance the checkpoint. Redelivery is harmless. KEEP the pattern.

**P2. Ownership and placement.** The launcher runs the projector for **all** lanes inside the ledger process and each start claims a new epoch for all of them. By reading: a second instance fences the first, whose projection failure is fatal, so it exits; restarted, it fences the second. ADAPT: separate projector process, one owner per partition.

**P3. Schema** (`scripts/dev/db/migrations/boundary/0014, 0016, 0017`): tables for checkpoint, decision, position, obligation, attempt. Decision rows have **no legs and no time**, positions are current values only, and decisions carry no timestamp. ADAPT: add a journal (legs) table and trace timestamps outside the hashed content. Without it a visitor cannot follow a trade's money movement in SQL.

Also: after a restart the capacity projector re-reads the whole decision log from offset 0; read queries are unpaginated; the projector, not the ledger, was the slower side in one full run (7.5k against 9.5k trades/s); the documents put Postgres at about 3.1 KB written per decision.

## What the tests actually prove

Established by test code that I read (not re-run):

| Claim | Evidence | In CI |
| --- | --- | --- |
| Finite ledger rules match a naive BigInteger oracle | `FinanceOracleDifferentialTest` | yes |
| Capacity ledger matches finite ledger on random inputs, refusals and budgets | `CapacityLedgerTest` | yes (untagged) |
| Incremental commitment equals the reference and Python goldens | trie and commitment tests, CI script | yes |
| Finite pipeline on a real broker, ACLs, three SIGKILLs | broker suites named in `ci.yml` | yes |
| Capacity pipeline, 3 lanes, real Redpanda and Postgres 16, clean and wiped restart, SQL matches | `CapacityEndToEndTest` | **no** |
| Capacity process killed (SIGKILL, SIGKILL + wiped state, SIGTERM, SIGKILL), 2 lanes, 2,400 trades, chain contiguous and equal to replay | `CapacityLauncherCrashTest` | **no** |
| 10k trades/s for 15 min with integrity checks (laptop, one EPYC droplet) | `CapacitySoakTest`, reported results | no (manual) |

CI's Calcify job runs the untagged tests, then broker-tagged tests for the finite suites only.

Not proven:

- Machine loss. Kills are of one process on one host with one broker and replication factor 1.
- Broker failover, network partition, disk loss.
- Two ledger instances, rebalance, standby takeover: no test found.
- Correctness independent of the implementation: the capacity end-to-end "oracle" is the same `CapacityLedger` class, so it shows nothing was lost or reordered in transit, not that the rules are right (that rests on the differential tests above).
- Completeness from the source: soak inputs are synthetic records; the matching engine and front door are not in the loop; no failures are injected.
- The mutation check script covers the finite ledger, not `CapacityLedger`.

## Code that could be lifted

| Piece | Files | Depends on | Advice |
| --- | --- | --- | --- |
| Pure ledger core | `finance/FinanceModel.kt`, `CapacityLedger.kt`, `FlatStateTrie.kt`, `EntityFilter.kt`, `StateCommitment.kt`, `DecisionChain.kt` (about 1,300 lines) | JDK only, except that `CapacityLedger` calls entity key/value helpers in `CapacityStore` and `DecisionChain.kt` also names `FinanceLedger` | Lift. Move the codec helpers into the core and delete `FiniteChain`. `internal` visibility and package names need changing. |
| Wire format | `contracts/proto/calcify_finance.proto`, `finance/FinanceWire.kt` | protobuf-java | Lift and extend (rejections, transfers, trace metadata). Unknown dispositions fail loudly, so upgrade consumers first. |
| Store mapping and restore | `finance/CapacityStore.kt` | `LifecycleKv` (small interface in `calcify/IncrementalLifecycleReducer.kt`), `FinanceWire` | Lift if state is kept in a key-value store. |
| Streams adapter | `finance/CapacityProcessor.kt`; settings in `FinanceProcessor.kt` (`FinanceTopology`) | kafka-streams, the above | Use as a template; fix S2, Q2, O4. |
| Capture decoders | `CapacityCaptureMapping.kt`, `CapacityResolvedContextDecoder.kt` | upstream Calcify lifecycle and match-context contracts | Rewrite against the new venue's trade event. |
| Projector and reads | `FinanceProjector.kt`, `FinanceProjectionRunner.kt`, `FinanceReadStore.kt`, `FinanceEvidenceReader.kt`, migrations 0014, 0016, 0017 | JDBC, Postgres, Kafka client | Lift and add the legs table. |
| Launcher and runtime | `CapacityLauncher.kt`, `CapacityRuntime.kt`, `CapacityPlan.kt` | finite launcher and runtime helpers | Do not lift. |
| Tests | ledger, trie, commitment, eviction tests; `FinanceLedger` + `FinanceOracleDifferentialTest` as a second implementation; crash-test harness | Docker for broker tests | Lift with the core. |

A checker can be assembled cheaply: replay each decision log into a second ledger, compare checksum and `stateDigest` at every sequence, check per-asset conservation across all partitions, reconcile the matcher's execution ids against captured, rejected and suspended ones (exactly once), and compare SQL. The last two are new work. For real independence, write the checker's rules separately (the naive-oracle idea).

## Biggest open problems, in order

1. **Multi-instance operation does not work** (S4, P2; by reading). Reproduce first: start two instances under load, then kill one.
2. **No redundancy** (S2). Replication factor 1 and no standby; restore grows with history (S3).
3. **No independent checker**, and nothing reconciles the ledger against the venue's trades (C3, C5).
4. **The domain is thin for institutional post-trade**: no participant hierarchy, settlement date, instruction matching, netting, fails handling, cancels, fees or multiple currencies.
5. **Refusals are invisible and one bad trade halts a lane** (O3, O4).
6. **Cash**: split per lane with no way to move it, and about $9.2 billion issuance per lane ledger (A4, A2).
7. **End-to-end trace is missing data**: no legs or times in SQL or decisions (P3, Q2).
8. **Capacity behaviour is unguarded in CI**.
9. Unanswered by me: whether a plain single-process ledger with a replicated log would be simpler for the simulator than Kafka Streams. Worth a short spike, since the pure core does not depend on Streams.

## Not covered

- Upstream capture chain (source reader, verifier, receipts, resolver, lifecycle reducer) was only read at contract level.
- Not read in full: finite launcher, processor, restore-cut and control code; most `CALCIFY_FINITE_P3_*` documents (binding v2, DB roles, runtime, recording, replay prep, role sign-off, source contract); most of the re-encoding investigation; most test files.
