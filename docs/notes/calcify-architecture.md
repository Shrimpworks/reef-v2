# Calcify architecture: decision inventory for reuse

> Working note by an AI agent, 31 December 2026. Code claims come from reading; nothing was run.
> `reef:` is dills122/reef and `reef-records:` is dills122/reef-records.

Question being answered: which Calcify decisions should carry into a new multi-machine institutional trading and post-trade simulator (follow one trade end to end, watch it under load, kill a machine, then a checker finds nothing lost, duplicated or unbalanced).

## 0. How to read this

- Code checked at `reef` commit `a093599` (read only). Research records: `reef-records:records/reef/docs/research/` (records repo `de9c705`). Nothing was built or run; "running" means "production source wired to `Main.kt` or the server, opt-in by environment variable", not that I executed it.
- Status: **RUNNING** (production code), **TEST** (tests or research scripts only), **DESIGN** (documents only).
- Backing: **EXT** external source, **MEAS** measurement, **REASON** argument, **OWNER** owner choice.
- "Why here": whether the decision exists because of the **single-server** limit, the **arena** game workload, or neither.
- Ledger kernel and state-commitment internals are reviewed elsewhere and only appear where the architecture depends on them.
- Lines marked "My view" are my reasoning, not something the documents say.

## 1. Bottom line

1. "Calcify" is four different things, and they do not fully agree:
   - Phase 1 and 2 (extract a pointer, stub-verify, resolve full match context). RUNNING.
   - Finite P3 (a toy-size financial path: one partition, two accounts, hard budgets). RUNNING.
   - Capacity path (instrument-split finance lanes, cash per lane, Postgres projection). RUNNING, built Oct 12-16.
   - The system RFC (full post-trade lifecycle, clearing, netting, gates, archive). Mostly DESIGN.
2. "Well vetted" needs qualifying. The RFC had three document reviews (Oct 2; verdict "ready with non-blocking follow-ups" as a proposal, no runtime or experiments reviewed). Phase 1/2 and a single-server review (Oct 11) exist. The capacity path, which holds the most reusable code, was built after those, and I found no whole-system review of it in the research folder.
3. The best things to reuse are rules (ordering, identity, atomic commit, fail-closed, completion words, proof discipline). The money path's deployment shape, as coded, would not survive killing a machine: replication 1, no standbys, one process.
4. My view: much of the pipeline exists only because the old engine's trade event carries no account ids. A new engine that stamps buyer and seller on the trade removes the pointer, verifier and resolver stages.

## 2. Summary table

| # | Decision | Status | Verdict |
| --- | --- | --- | --- |
| A1 | Matching log is the source; post-trade never rewrites it | RUNNING | KEEP |
| A2 | Partition = lane; run-scoped book and routing key | RUNNING | KEEP |
| A3 | Scope of one financial domain (how money is split) | RUNNING (lanes) / DESIGN (run domain) | ADAPT (decide again) |
| A4 | Hot instrument: accept skew within a budget | RUNNING (no mechanism) | DROP |
| B1 | 21-byte commitment pointer instead of the trade | RUNNING | DROP |
| B2 | Stub verifier stage and receipt worker | RUNNING | DROP |
| B3 | Managed resolver producing full match context | RUNNING | ADAPT (keep the record, not the stage) |
| B4 | Fail-closed offsets and topic identity | RUNNING in B1-B3 only | KEEP and extend |
| B5 | Lifecycle coverage gate for non-trade events | RUNNING finite; general gate TEST/DESIGN | DROP the gate |
| C1 | Single writer, pure decide/evolve, atomic state+output+offset | RUNNING | KEEP |
| C2 | Recorded admission order is authoritative | RUNNING (decision log) | KEEP |
| C3 | Decision log is financial authority, SQL is projection | mechanism RUNNING, authority DESIGN | ADAPT (decide on day one) |
| C4 | Three identity kinds and idempotency | RUNNING | KEEP |
| C5 | Hash chain and state commitment per decision | RUNNING | ADAPT |
| C6 | Idempotent projector with checkpoint and epoch fence | RUNNING | KEEP (move the claim) |
| C7 | Completion vocabulary | DESIGN, partly in code | KEEP |
| D1 | Stop the lane rather than lose a trade | RUNNING | KEEP (add operator tooling) |
| D2 | Restore from changelog, snapshot, eviction | RUNNING | ADAPT |
| D3 | Replication 1, zero standbys, earliest reset, one process | RUNNING | DROP |
| D4 | Full history, no pruning, run retirement later | RUNNING / DESIGN | ADAPT |
| D5 | Registered binding, digests, role matrix, finite budgets | RUNNING (finite) | DROP (keep least privilege) |
| E1 | Unreserved gross DvP, typed fail, numbered repair | RUNNING | KEEP |
| E2 | Exact integers, balanced legs, funding from an opening account | RUNNING | KEEP |
| E3 | Auto-settle and one-decision capture-settle | RUNNING | ADAPT / DROP combined mode |
| E4 | No reservations or credit | RUNNING (absence); credit DESIGN+TEST | ADAPT; DROP arena credit |
| E5 | No clearing house, netting, allocation, affirmation | DESIGN | ADAPT (build new) |
| E6 | External effects only from committed intents | DESIGN | KEEP the rule |
| F1 | Independent oracle, exact reconciliation, correctness before rate | TEST | KEEP |
| F2 | Money-path crash proof = app process kill on one broker | TEST | ADAPT |
| F3 | 10k booked trades/s goal and single-host measurement program | OWNER/MEAS | DROP numbers, keep method |

## 3. Decisions

### A. How work is split

**A1. The venue event log is the source; post-trade is a downstream consumer.**
- What: matching commits outcomes to a durable log; post-trade reads it and never un-matches or queries the matcher or SQL to decide.
- Why: an executed trade stays executed; no database on the hot path.
- Backing: REASON (RFC sections 1-2), OWNER (direct-stream ADRs D-040, D-043). Why here: neither.
- Status: RUNNING.
- Open: the source must be retained longer than the slowest consumer and any rebuild; no one has sized this.
- **KEEP.**

**A2. Partition = lane; book and routing key include the run.**
- What: hash of (run, session, instrument) picks the command partition, engine lane, event partition and finance lane (`stream-command-partition-v1`).
- Why: both orders of a trade are then in one partition, so no cross-partition join.
- Backing: OWNER (D-042), REASON. Why here: neither.
- Status: RUNNING (`CapacityPlan.requireEngineAligned`, `book_scope.go`).
- Reviews: Sep 29 research showed the Go book key omitted the run, so cross-run trades could split partitions. Fixed (key now includes run).
- Open: no live repartitioning; routing epochs and handoff are deferred.
- **KEEP.** Fix a partition count well above the node count at the start so lanes can move between machines.

**A3. What one financial domain contains.** The most important unresolved design choice.
- RFC (Oct 2): one isolated run = one domain = all its accounts and assets, one ordered owner.
- Finite P3: one partition, two accounts.
- Capacity path (latest, D-058): lanes = sets of instruments; each lane has its own ledger, log, chain and projection; a participant's **cash is split per lane** by funding controls.
- Why: RFC says cash is shared across instruments, so instrument lanes could overspend it. Capacity path split anyway so lanes add throughput with no coordination.
- Backing: REASON (RFC section 4); OWNER (capacity profile decision 6); MEAS (one lane about 8.2k trades/s with small state on a laptop; 9.9-10.0k two-step on EPYC, CAL-FIN-P26).
- Why here: **arena/10k target** forced the split.
- Status: instrument lanes RUNNING; run-sized domain only as the finite toy.
- Reviews: the RFC addendum says closed domains need a capacity escape; the single-server review says whole-state reducers are not a scaling template and hot-domain capacity is unproven.
- Open: a participant rich in one lane can fail in another; the rebalance control is not built; no cross-lane atomic move exists.
- **ADAPT.** Per-lane cash is visibly odd in an institutional simulator. My view: (a) simplest and most faithful: one domain per market or run, scaled only if load proves it necessary; (b) if sharding is needed with a clearing house, novation turns each trade into two member-versus-CCP obligations that can be booked in the member's partition, which makes account sharding natural (CCP account split per partition and summed). Option (b) is untested and appears in no Calcify document.

**A4. Accept hot-instrument skew.**
- What: no splitting; the hottest lane may carry about 65-80 percent of 10k trades/s. Account-hash sub-lanes and two-phase moves were designed, not built.
- Backing: MEAS (CAL-FIN-P20, P21), OWNER. Why here: arena load target.
- **DROP** as a concern until a simulator load test shows it.

### B. Source and verification chain

As built: venue events -> extractor -> 21-byte commitment -> stub verifier -> 23-byte "passed" -> receipt worker (Postgres) and resolver -> `MatchContextResolvedV1` -> capacity lanes -> `FinanceDecisionV1` -> projector.

**B1. Compact commitment pointer.**
- What: publish (generation, partition, offset, trade ordinal) rather than the trade.
- Why: cheap at high rate, source stays the single copy. Backing: REASON, OWNER (discovery). Why here: **arena rate**.
- Status: RUNNING. Cost: every later reader depends on source retention and must re-read the source.
- **DROP** (see point 4 in section 1).

**B2. Stub verifier and temporary receipt worker.**
- What: verifier checks only that the link is well formed (`STUB_POLICY_VERSION`); the receipt means "verified commitment recorded", nothing financial.
- Why: placeholder for later business verification. Backing: OWNER.
- Status: RUNNING. **DROP.**

**B3. Managed resolver (Kafka Streams + RocksDB).**
- What: looks up both accepted-order facts and emits the trade with accounts and provenance; no TTL; contradictions stop the lane.
- Why: downstream never has to look anything up. The engine's trade event has order ids but no accounts.
- Backing: REASON; MEAS (10,440.92 resolved/s for 300 s, local, replication 1, no settlement; 1M-row cold recovery 19.97 s diagnostic).
- Why here: because matching was left unchanged, not the single server.
- Status: RUNNING. Best cluster-ready component: replication default 3, standbys default 1, fail-closed offsets.
- Reviews: Oct 1 review found two P1 defects (silent earliest reset, unbound topic identity); both fixed in current code. An earlier candidate (Sep 30) passed nine replication-3 fault cases, including broker loss, state disk loss, stale owner and standby promotion, on a 260-record synthetic fixture. Open: index grows without bound; that fault run predates the final code; a 3.15M-record run missed its delivery-duration gate.
- **ADAPT.** Keep the idea "one complete record per trade, resolved once". Have the new engine emit it. Reuse the resolver only if the engine cannot.

**B4. Fail closed on lost history or a recreated topic.**
- What: `auto.offset.reset=none`; source, verified and output topic UUIDs registered per generation.
- Backing: REASON and review finding. Why here: neither.
- Status: RUNNING in extractor/verifier/receipt and resolver. **Not in the finance or capacity apps**: they pin `auto.offset.reset=earliest` and never check topic retention, replication or durability settings (`FinanceProcessor.kt:162-179`, `CapacityLauncher.kt:22`). With truncated input this can skip trades silently; the log-head check catches a lost store, not truncated input. Safe only while retention stays unlimited, which the code does not verify.
- **KEEP, and apply it to the money path.**

**B5. Coverage gate for non-trade events.**
- What: cancels, rejects and amendments must be seen before a delayed fill is finalized, so holds are not released early. RFC describes slice or credit-window protocols; finite profile captures whole source batches with typed lifecycle facts (engine flag, batch size 1).
- Why: only matters once resources are held. Backing: REASON; TEST model `gate-model.mjs`.
- Status: finite capture RUNNING; general gate DESIGN/TEST. The capacity path ignores non-trade events, which is consistent because it holds nothing.
- **DROP the gate and credit windows.** If the new simulator reserves resources, send every engine outcome in partition order on the same stream; no gate is needed.

### C. Authority, commit and completion

**C1. One writer per lane; pure `decide`/`evolve`; complete decision records; state, output and input offset committed atomically.**
- What: Kafka Streams exactly-once (EOS v2); each decision carries its input, legs, disposition and chain link.
- Why: deterministic order, replayable, no distributed transaction.
- Backing: EXT (Kafka Streams docs), REASON; MEAS (lane stand-in 11,111 inputs/s at ten store writes each, S0). Why here: neither.
- Status: RUNNING (`FinanceProcessor`, `CapacityProcessor`).
- Reviews: RFC reviews fixed staging identity and required business atomicity before broker commit.
- Open: exactly-once covers Kafka only, not SQL or external systems; an open transaction can hold back other domains on a shared partition (single-server review, finding D); the money path was never tested through a broker failure.
- **KEEP.** This is the core of the "nothing duplicated" claim.

**C2. Order is what was recorded, not what a seed would regenerate.**
- What: capture and control inputs are merged per lane; controls are stamped to win when both are buffered; the interleaving is recorded in the decision log. RFC proposes a single admission stream.
- Why: recovery must reproduce the same winners.
- Backing: REASON (RFC CAL-ARCH-03, review addendum). Why here: neither.
- Status: RUNNING as decision log; single admission stream DESIGN.
- Open: merge timing depends on buffering, so rerunning the same inputs is not guaranteed to give the same order.
- **KEEP.** If visitors should be able to rerun a scenario identically, sequence controls and trades into one input topic per lane.

**C3. Who is the authority for money.**
- What: RFC proposes the committed result log plus managed state; SQL is a projection. The accepted decision D-009 still says relational ledger. D-058 makes no financial-authority claim.
- Alternatives examined: Postgres journal + outbox; TigerBeetle; Aeron, Flink, Temporal.
- Backing: REASON + EXT. Why here: partly **single server**: TigerBeetle was set aside partly because its recommended cluster is six replicas on separate machines, an objection that weakens in a multi-machine project.
- Status: mechanism RUNNING; authority never adopted by ADR.
- **ADAPT.** Choose one authority before writing code and never run two. My view: log-authoritative fits the demo (the visitor trace follows offsets, and kill/replay is the thing shown) and there is code; a short TigerBeetle or replicated-Postgres comparison is reasonable.

**C4. Identities.**
- What: source locator (physical position), execution identity (run, session, instrument, execution id), action identity (namespace, domain, action id). Same key and content = `PRIOR_RESULT`; same key, different content = conflict.
- Backing: REASON; reviews found execution-id collisions in the source. Why here: neither.
- Status: RUNNING. Engine ids are now `exec-v2-<SHA-256 of run, session, instrument, both orders, sequence, ordinal>`.
- **KEEP.** Essential for "nothing duplicated".

**C5. Hash chain and state commitment in every decision.**
- What: restore accepts a store only if it hashes to the head decision's commitment and equals the head of the published log.
- Why: detects lost, rolled-back or altered state. Why here: neither (cost was tuned for the rate target).
- Status: RUNNING. Unkeyed, so integrity, not authenticity. It is a large share of per-decision CPU and memory (about 350 bytes per trade).
- **ADAPT.** Keep a per-lane chain the visitor-facing checker can verify; decide separately whether the full state trie is worth it.

**C6. SQL projector: batch, checkpoint and rows in one transaction, owner epoch claimed at start.**
- Why: replays must not double-apply; a stale projector must not write.
- Backing: REASON, OWNER (epoch option B, Oct 13); MEAS (106 decisions/s one at a time, 740/s batched early; later keeps pace with one lane). Why here: neither.
- Status: RUNNING, including read routes (`CalcifyFinanceReadGateway`). Visibility latency never measured.
- Open: restart re-reads each decision log from offset 0; about 4.3 KB per trade in Postgres at load (design note), which prompted an "arena-lite" profile (DESIGN).
- **KEEP**, but claim the epoch when a lane is assigned, not for all lanes at process start (see D3). **DROP** arena-lite; an institutional simulator needs the rows.

**C7. Completion vocabulary.**
- What: keep accepted, executed, context ready, booked, visible, settled, settlement visible distinct; "captured" or a receipt is not "complete".
- Backing: REASON (RFC section 3, arena contract). Why here: neither.
- Status: DESIGN vocabulary; dispositions in code.
- **KEEP.** It is the spine of the follow-one-trade view.

### D. Recovery and fencing

**D1. Never drop an executed trade; stop the lane.**
- What: an unreadable or refused captured trade stops the lane with the source retained; only true redeliveries are ignored. Resolver faults persist across restarts.
- Backing: REASON, OWNER. Status: RUNNING. Why here: neither.
- Open: no unsafe clear-fault command (good), but no operator repair tool either; one bad record stalls every instrument in the lane, and the process restarts into the same record.
- **KEEP**, and add a visible exception state plus audited repair.

**D2. Restore from the changelog; snapshot on clean close; evict settled trades.**
- Backing: MEAS (crash restore about 11 s per million trades; snapshot 13x faster; 9M-trade 15 minute soak, finance lane and projection only; SIGKILL restart 44.1 s with the default session timeout, 6.1 s at 6 s). OWNER (D-059). Why here: memory limits of one host and 15-30 minute sessions.
- Status: RUNNING.
- Open: crash restore grows with history; trie memory never evicted; snapshot unauthenticated.
- **ADAPT.** Add warm standbys on other machines. A demo with short runs does not need eviction first.

**D3. Deployment shape of the money path as coded.**
- Pinned: `replication.factor=1`, `num.standby.replicas=0`, `auto.offset.reset=earliest` (the launcher refuses other values for the last two).
- The capacity service is effectively one process: at start it claims the projection epoch of **every** lane, so a second instance fences the first; and it reads each lane's log head once and checks every later task initialization against it, so by reading the code a task that moves after progress would fail the check. I did not run this.
- Why here: **single server**, directly.
- Reviews: single-server review says honestly that three replicas on one host do not survive host loss.
- Status: RUNNING.
- **DROP.** New design: replication 3 for every topic including changelogs, standbys at least 1, one instance per node, epoch and head check taken per lane on assignment. This is the main rework for "kill a machine".

**D4. Keep all history; no pruning.**
- What: topics retained without limit; slice rotation and sealed-run retirement are DESIGN. About 1.8-1.9 KB broker and 1.7 KB Postgres per trade.
- Why here: rotation was motivated by single-host memory and sessions.
- **ADAPT.** For a simulator: keep everything per run, delete a run as a unit, and check retention at startup.

**D5. Proof-of-authority ceremony (finite profile).**
- What: registered binding and digest, registrar, per-role credentials, ACL isolation matrix, hard budgets (32 attempts, 16 publications, 8 controls), one approved live attempt.
- Why: to make a narrow financial claim safely. Backing: REASON, OWNER. Status: RUNNING.
- **DROP** the ceremony and budgets. Keep least-privilege topic and database roles and "only the financial owner writes results".

### E. Business model

**E1. Unreserved gross delivery-versus-payment.**
- What: capture creates a pending obligation; a settle attempt moves cash and securities together or not at all; a shortfall records a typed failure and leaves it pending; a repair is a new numbered attempt.
- Backing: EXT (BIS/CPMI-IOSCO exchange-of-value settlement), REASON, OWNER (finite D1-D7). Why here: neither.
- Status: RUNNING. Partial settlement, fees, corrections: DESIGN.
- **KEEP.** Fails and repairs are good teaching material.

**E2. Exact integer units with overflow checks; legs balance per asset; money enters by operator funding from an opening account.**
- Backing: REASON. Status: RUNNING.
- **KEEP.** This gives the checker its conservation rule: per asset, all positions including the opening account sum to zero.

**E3. Instant settlement.**
- What: capacity path auto-makes attempt 1; optional `capture-settle-v1` folds capture and settlement into one decision (two-step remains default). Finite path: every attempt is an operator command.
- Backing: OWNER (D-050, D-058), MEAS (16.5k vs 10k trades/s). Why here: **arena/throughput**.
- **ADAPT** two-step with a selectable delay or settlement date so stages are visible; **DROP** the combined mode.

**E4. No reservations, buying power or credit.**
- What: an unfunded order can match and then fail settlement. The RFC says post-trade cannot guarantee otherwise retroactively.
- Arena credit (reuse unsettled proceeds, 25 percent account cap, 10 percent pool) is DESIGN with a research model (TEST); it is a game mechanic. A small hold model is also TEST only.
- Backing: OWNER. Why here: arena for credit.
- **ADAPT**: show the fail-to-settle path deliberately and add simple pre-trade limits at the gateway if wanted. **DROP** arena credit.

**E5. No clearing house, novation, netting, allocation or affirmation in Calcify.**
- What: D-004 and D-050 set these as the baseline (compare/affirm, clearing and novation, netting, settlement, exceptions). The RFC designs them; no Calcify code implements them. (Legacy settlement code outside Calcify mentions some of these words; I did not review it.)
- Useful design rules to carry: batching is not netting (EXT, DTCC CNS); seal the net set with a recorded cutoff; keep gross lineage; retire gross obligations atomically with activating net ones; a clearing rejection does not undo a match.
- Why here: deferred to prove ownership and capacity first.
- **ADAPT / build new.** An institutional post-trade learning tool is thin without allocation, affirmation and a CCP step. Decide CCP or bilateral early because it changes A3.

**E6. External instructions only from committed intent; timeout means unknown, not failed.**
- Backing: REASON, EXT. Status: DESIGN. **KEEP** the rule if adapters are simulated.

### F. Proof plan

**F1. Independent oracle and exact reconciliation; a correctness failure stops rate tuning; "process is RUNNING" is not recovery evidence; failed attempts are preserved.**
- Status: TEST (oracle, differential and replay tests; the full-chain soak checks decision counts only). There is **no standalone checker** an operator or visitor can run.
- **KEEP**, and build the checker as a product feature: compare venue log, decision log and projection; verify identities once each, chain continuity and per-asset conservation.

**F2. Failure testing so far.**
- Done (TEST): SIGKILL, local state wipe and SIGTERM of the app against real Redpanda and Postgres (`CapacityLauncherCrashTest`, `FiniteFinanceLauncherCrashTest`). Only the finite one runs in CI; the capacity broker tests do not.
- Done earlier for the resolver only: replication-3 fault cases including broker loss (small synthetic fixture, Sep 30, before final changes).
- Not done for the money path: broker kill, multi-broker, node loss, network partition, kill during a soak. Multi-node fault under load is listed in the RFC proof plan and capacity sketch and was never run.
- **ADAPT**: make "kill a broker node and an app node under load, then run the checker" the first acceptance test, and put it in CI.

**F3. 10,000 booked trades/s for 15-30 minutes.**
- Backing: OWNER (D-058); MEAS: 9M trades at 9,983-9,996/s (finance lane and projection, one lane, synthetic); engine hot instrument about 8-9k pairs/s on a laptop after a checksum fix; a cold resolver restart on aged state held one run's resolution to 8,107-8,145/s against 10,321-10,350 without it.
- Why here: **arena**.
- **DROP** the target and the droplet program. **KEEP** the method: name hardware class, separate intake, booked, settled and visible rates, report failures.

## 4. Contradictions between documents

| Topic | Says one thing | Says another | Latest / true |
| --- | --- | --- | --- |
| Financial domain | RFC and single-server review (Oct 2-11): one closed domain per run | Capacity profile and D-058 (Oct 14-16): instrument lanes, cash per lane | D-058 and the code |
| Automatic attempt 1 (finite) | Status plan section 7: processor derives it | Same plan S2-A2: owner decided Oct 12 it is not implemented | Not implemented in finite code; capacity path does auto-settle |
| Capacity launcher in `Main` | Capacity profile (Oct 14): not built | Capacity runtime doc and `Main.kt`: built | Built |
| Full chain at 10k | Status plan and ledger (Oct 16): 15 minute run not done; budget says full chain unmeasured | Arena projection profile (Oct 16): droplet full chain 10k for 60 s exact and 5 min at 99.5 percent | Claimed only in the design note; no ledger entry, so treat as unverified |
| Credit | RFC, finite and capacity: gross, no credit | Arena contract/credit policy (Oct 11): owner chose immediate reuse of booked proceeds | Not built; D-058 makes no credit claim |
| What "10k" counts | Single-server review: capture/context first | Arena contract: booked and API-visible | D-058: booked trades/s; only components measured |
| Session length | Arena contract body: 5 to 60 minutes | Same doc header and D-058 (Oct 16): 15-30 | 15-30 |
| Money authority | RFC: result log | D-009 accepted: relational | D-009 still in force; no ADR changed it |
| Offset reset policy | Resolver and Phase 1: `none` (review fix) | Finance and capacity: `earliest`, pinned | Both are in current code |
| O3a review state | RFC status table: unreviewed | Status plan: review 1 of 3 passed with follow-ups | Status plan |
| Discovery register | `CALCIFY_DISCOVERY.md`: ten open decisions | Marked superseded (Oct 11) | Do not use as current |

Latest documents overall: D-058, D-059, status plan section 0, capacity runtime and bounded-memory docs (Oct 16-17). Where a document and code differ, the code was taken as true.

## 5. Biggest open problems

1. **Survives no machine loss as coded** (D3): replication 1, no standbys, single process, per-process lane claim and head check.
2. **No answer for money across partitions** (A3): per-lane cash, no rebalance, no atomic cross-lane move.
3. **No end-to-end proof under failure** (F2): the money path has never met a broker or node kill (only the resolver has, at toy size); the full chain at load ran only briefly and is not in the ledger.
4. **No checker** (F1): the product's main promise has test pieces but no tool.
5. **Money path is not fail-closed on truncated input** (B4).
6. **Institutional lifecycle is missing** (E5): no allocation, affirmation, clearing, netting.
7. **Authority never decided** (C3).
8. **Restore and memory grow with history** (D2, C5).

## 6. If distilling: a minimum carry-over set

My view, in order:
1. Engine emits a complete trade fact (ids, accounts, economics) on a partitioned, replicated log (A1, A2, B3).
2. One owner per lane with pure decide/evolve and atomic state+output+offset commit (C1, C2).
3. Stable identities and idempotent actions (C4).
4. Gross DvP with typed failure and numbered repair, exact integers, conservation (E1, E2).
5. Idempotent, fenced SQL projector and honest status words (C6, C7).
6. Fail-closed start and never-drop-a-trade (B4, D1).
7. A real checker plus multi-node kill tests from the first week (F1, F2).

Then add allocation, affirmation and CCP/netting as new work, choosing the domain split with them in mind.
