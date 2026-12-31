# Source check, batch B1: databases, ledgers, messaging stores, tooling

> Working note by an AI agent, 31 December 2026. Code claims come from reading; nothing was run.
> `reef:` is dills122/reef and `reef-records:` is dills122/reef-records.

Checked 2026-12-31 (UTC). Input: 41 URLs.

Path prefixes: `reef:` = `reef:`, `records:` = `reef-records:records/reef/`.

Verdicts: SUPPORTED 30, PARTLY 8, UNREACHABLE 3, NOT SUPPORTED 0, CONTRADICTED 0, STALE 0.

Where one source backs several citing lines, the verdict is that of the weakest one. Weight: HIGH = a design choice rests on it, MEDIUM = shapes a next step or a reused idea, LOW = background.

## Table

| # | Source | Cited at | Verdict | What the source says, against the claim | Weight |
| --- | --- | --- | --- | --- | --- |
| 1 | bugs.openjdk.org JDK-8154495 | records:docs/work/CALCIFY_STATE_COMMITMENT_INVESTIGATION.md:50 | UNREACHABLE | HTTP 403, "The site is experiencing technical difficulty." The claim itself (SHA-256 intrinsic on x86 with AVX2 and BMI2) agrees with current JDK `vm_version_x86.cpp` on GitHub (master, not the JDK version Reef runs): `supports_sha() \|\| (supports_avx2() && supports_bmi2())`. | LOW |
| 2 | bugs.openjdk.org JDK-8165381 | same file :50, :101 | UNREACHABLE | Same 403. JDK source enables SHA-512 intrinsic on AVX2 plus BMI2 or SHA512. The "2x over the plain code" figure at :101 could not be checked. | LOW (hypothesis, flagged unmeasured by the doc) |
| 3 | AWS S3 Object Lock | reef:docs/work/CALCIFY_SYSTEM_ARCHITECTURE_RFC.md:670; records:docs/research/CALCIFY_SYSTEM_ARCHITECTURE_RESEARCH_2026-10-02.md:191 | SUPPORTED | WORM retention per object version. "S3 compatibility alone is not proof" is the author's inference, which the page does not address. Design does not say compliance or governance mode; governance mode can be bypassed with a permission. | LOW |
| 4 | NATS consumers | reef:docs/DECISIONS.md:571 | SUPPORTED | Bare reference under D-037. URL now redirects to "Pull consumers in depth" (explicit ack, pull). | LOW |
| 5 | NATS streams | reef:docs/DECISIONS.md:570 | SUPPORTED | Bare reference. Redirects to "Your first stream". See omission N1 on fsync. | LOW |
| 6 | NATS subject mapping | reef:docs/DECISIONS.md:572 | SUPPORTED | Bare reference. Deterministic `partition(n, ...)`; page warns that changing n moves keys. | LOW |
| 7 | Stripe idempotent requests | records:docs/work/CALCIFY_COMBINED_DECISION_INVESTIGATION.md:101 | SUPPORTED | First status and body saved and replayed; differing parameters error. Unstated: v1 keys are removed after at least 24 h, so Stripe is not a model for permanent dedup. | LOW |
| 8 | docs.tigerbeetle.com/about/architecture | records:docs/work/CALCIFY_COMMITMENT_PRACTICE_RESEARCH_2026-10-14.md:79; CALCIFY_STATE_COMMITMENT_INVESTIGATION.md:48; CALCIFY_STORE_WRITES_INVESTIGATION.md:127 | UNREACHABLE | HTTP 404, "Page not found". Dead citation used three times. Hash-chaining and deterministic replay are on the safety page and in TigerBeetle's own `docs/ARCHITECTURE.md` on GitHub. The "I did not find a Merkle tree over balances" reading is affected, see T2. | MEDIUM |
| 9 | TB data modeling | records:docs/research/CALCIFY_SYSTEM_ARCHITECTURE_RESEARCH_2026-10-02.md:152; calcify-system-architecture-inputs/original-rfc.md:579 (used at :451) | SUPPORTED | Same-ledger transfers only; cross-ledger via linked transfers; app metadata in `user_data` or an external database. | LOW |
| 10 | TB linked events | reef:docs/work/CALCIFY_ARENA_CREDIT_POLICY.md:22; records single-server review :361, independent review :74, research :151 | SUPPORTED | Chains within one request succeed or fail together; other events are independent. See T1: two later design docs (no URL there) stretch this across shards. | MEDIUM |
| 11 | TB correcting transfers | single-server review :363; original-rfc.md:579 | SUPPORTED | Transfers immutable; corrections are new transfers. | LOW |
| 12 | TB currency exchange | single-server review :361; original-rfc.md:579 | SUPPORTED | Two or more linked same-ledger transfers across four accounts. | LOW |
| 13 | TB reliable submission | single-server review :286; combined investigation :99 | SUPPORTED | Client generates and persists the id before submitting and reuses it on retry. | LOW |
| 14 | TB requests | reef:docs/work/CALCIFY_ARENA_CREDIT_POLICY.md:21 | SUPPORTED | Serial execution, at most once, retried until reply; lost reply is indistinguishable from lost request. | LOW |
| 15 | TB system architecture | research :154 | SUPPORTED | Ledger sits beside a general database holding metadata. | LOW |
| 16 | TB two-phase transfers | CREDIT_POLICY.md:20; THROUGHPUT_CONTRACT.md:68; single-server review :362; research :153; combined :99 | PARTLY | All good except CREDIT_POLICY:20 "resolution is explicit": "Pending transfers can be posted, voided, or they may time out." Expiry releases the reservation with no post or void record. The policy's own rule (timeout cannot silently release) would need `timeout = 0` on TigerBeetle. | LOW |
| 17 | TB performance concepts | STORE_WRITES_INVESTIGATION.md:127 | PARTLY | Batching: supported ("the cost of replication is paid only once per batch"). "events recorded then executed deterministically" and "LMAX lineage" are not on this page; the other cited page is the 404 (#8). | LOW |
| 18 | TB safety | COMMITMENT_PRACTICE_RESEARCH:79 (summary row :18) | PARTLY | Supports WAL replay from last checkpoint and whole-cluster simulation. "finite ring buffer" and replica state sync are not on the page (ring buffer is confirmed by TigerBeetle's `docs/internals/data_file.md`). Listed by the doc as search summaries. | LOW |
| 19 | TB change data capture | COMMITMENT_PRACTICE_RESEARCH:59, :67 | PARTLY | Single instance, at-least-once, consumer must deduplicate: supported. "keyed on transfer ID" is not in the source and is wrong for expiry: "For two_phase_expired events, it's the pending transfer that was reverted", so it carries the same transfer id as the earlier pending event. Keying on id alone would drop the expiry. | LOW for Calcify's own projector (sequence keyed); MEDIUM if TigerBeetle ideas are reused |
| 20 | TB cluster guidance | single-server review :399 | SUPPORTED | 6 replicas recommended, separate disk and machine required. | MEDIUM |
| 21 | TB transfer reference | combined investigation :99 | SUPPORTED | Pending resolves at most once; unique id. Omits that a retry after a transient refusal returns `id_already_failed`, not `exists` (T3). | MEDIUM |
| 22 | k6 dropped iterations | reef:docs/work/CALCIFY_ARENA_THROUGHPUT_CONTRACT.md:67 | SUPPORTED | Unsent iterations are counted in `dropped_iterations`. | LOW |
| 23 | k6 open vs closed | same :67 | SUPPORTED | Closed model slows arrivals when the system slows ("coordinated omission"). | LOW |
| 24 | geth pathdb package | COMMITMENT_PRACTICE_RESEARCH:75 (row and Q12, :14 and :30) | PARTLY | Disk layer, 128 diff layers, reverse diffs for deep reorg, shutdown journal: supported. That reverse diffs are written "in batches when layers merge to disk" is not on this page; "a batch of reverse diffs can be applied to rollback" is about applying them. The doc says search summary. | LOW |
| 25 | PostgreSQL 18 populate | COMMITMENT_PRACTICE_RESEARCH:67 (claim :61) | PARTLY | The advice is for one-off loads: "it might be useful to drop foreign key constraints, load data, and re-create the constraints", with "loss of error checking while the constraint is missing". It does not support removing them permanently from a live write path, nor "for no extra guarantee". Not adopted: CALCIFY_CAPACITY_PROFILE.md:26 keeps the keys. | LOW |
| 26 | Protobuf not canonical | RFC:213; single-server :353; blind :58; final :65; independent :72; research :190; original-rfc :578 | SUPPORTED | "Deterministic serialization is not canonical"; write an explicit fingerprint naming all fields. | HIGH (digest design rests on it, correctly) |
| 27 | TB performance blog 2026-09-17 | single-server :360 | SUPPORTED | Batching, data model, ordered ids; vendor benchmark. | LOW |
| 28 | PostgreSQL 16 explicit locking | single-server :366 | SUPPORTED | Consistent lock order avoids deadlock; do not hold transactions open. | LOW |
| 29 | PostgreSQL 16 populate | single-server :366 | SUPPORTED | One commit for many rows. | LOW |
| 30 | PostgreSQL 16 runtime-config-wal | records:docs/research/CALCIFY_10K_TIMEBOX_2026-10-02.md:69 | SUPPORTED | `commit_delay` trades latency for larger group flush; needs `commit_siblings` active. | LOW |
| 31 | PostgreSQL 16 transaction isolation | single-server :300 | SUPPORTED | Separate READ COMMITTED statements can see different snapshots. | MEDIUM |
| 32 | PostgreSQL 16 wal-configuration | TIMEBOX :69, :81 | SUPPORTED | "half of the average time" of one 8 kB flush is the recommended starting point; 205 us gives about 100 us. | LOW |
| 33 | PostgreSQL 16 wal-reliability | single-server :226 | SUPPORTED | Storage that ignores flushes defeats durability settings. | LOW |
| 34 | PostgreSQL 18 explicit locking | research :137 | SUPPORTED | Row locks block conflicting writers. | LOW |
| 35 | PostgreSQL partitioning | reef:docs/DECISIONS.md:574 | SUPPORTED | Bare reference. | LOW |
| 36 | PostgreSQL current populate | DECISIONS.md:573; original-rfc :577 (used :380) | SUPPORTED | COPY, deferred index build for bulk loading. | LOW |
| 37 | PostgreSQL COPY | original-rfc :577 | SUPPORTED | Command reference. | LOW |
| 38 | PostgreSQL current isolation | RFC:594; independent :73; research :136 | SUPPORTED | REPEATABLE READ gives one snapshot; serializable needs whole-transaction retry. | MEDIUM |
| 39 | PostgreSQL commit mail, FK fast path | COMMITMENT_PRACTICE_RESEARCH:67 (claim :61) | SUPPORTED | "~1.8x speedup for bulk FK inserts". Now verified beyond the doc: it is in PostgreSQL 19 (release notes, 2026-11-19). The fast path excludes partitioned referenced tables. The CAL-FIN-P1 FK cost was measured on PostgreSQL 16, so it may differ on 19. | LOW |
| 40 | Tiger Data batch ingest benchmark | COMMITMENT_PRACTICE_RESEARCH:60, :67 | PARTLY | UNNEST over text COPY at 10,000 or fewer: supported. But the doc says binary COPY wins around 100,000 and is "only worth testing if batches grow past tens of thousands". The article's results say: "With a larger batch size (anything other than 1,000) binary, COPY is substantially faster (at least 3.6x) than anything else", and it tested 1,000, 5,000, 10,000, 100,000, 1,000,000. Its summary ("Prepared INSERT...UNNEST can be surprisingly competitive" at 10,000 or fewer) is inconsistent with that sentence. So the threshold is not established; no binary COPY measurement was found in either repository. Caveat: plain COPY cannot upsert, so positions would need staging. Insert-only test table, vendor. | MEDIUM (projector was the measured bottleneck) |
| 41 | Tiger Data constraints at scale | COMMITMENT_PRACTICE_RESEARCH:61, :67 | PARTLY | Per-row lookup and FOR KEY SHARE: supported. The advice given is defer, validate in the application, drop; "keep keys but make parents rarely updated" is not in it. The article also claims deferral turns "1,000 FK lookups into one check at commit", which PostgreSQL docs do not bear out (each row queues a trigger firing); the doc's "deferring the constraint helps per-row checking" leans the same way. | LOW (keys were kept) |

## Errors and omissions about these systems

### TigerBeetle

T1. Linked transfers are not a cross-shard tool. Two documents say otherwise, without a URL:
- reef:docs/work/CALCIFY_HOT_INSTRUMENT_DESIGN.md:45, "pending then post, as in TigerBeetle's linked transfers"
- records:docs/work/CALCIFY_PROCESSOR_PATH_AND_SHARDING_OPTIONS_2026-10-14.md:31, "pending then post, or linked transfers as in TigerBeetle) between shards"

A chain links an event "with the outcome of the next one in the request", inside one request to one single-threaded state machine. It gives no atomicity across shards or clusters. Pending/post is a separate mechanism; used across independent ledgers it needs a coordinator the ledger does not provide. The fact of linkage is also not stored afterwards; correlation must go in `user_data`.

The reasons against sharding are not engaged in the sharding options: "a small number of hot accounts are often involved in a large proportion of the transactions, so the shards responsible for those accounts become bottlenecks", and more nodes "can therefore increase reliability, but not throughput" (performance page). `docs/ARCHITECTURE.md` adds that hot-account transfers "inherently sequentialize the system". S1/C1 (cash sub-accounts per shard) splits the shared balances instead, which changes semantics (the design says so).

T2. State commitment. CALCIFY_STATE_COMMITMENT_INVESTIGATION.md:48 found no Merkle tree over balances and inferred "commit the log, not a keyed tree over every record". TigerBeetle's `docs/ARCHITECTURE.md` (not cited): "Blocks refer to other blocks by their on-disk address and checksum of their content. From a root block, called the superblock, the rest of the state is reachable." Account balances live in those blocks, so there is a checksum tree over the whole state, advanced per checkpoint rather than per transfer, and agreed across replicas. It is a tree over storage blocks, not a keyed per-record commitment or an externally verifiable proof. It is prior art for a lagged, batched state commitment.

T3. Failed ids are burned. After a transient refusal such as `exceeds_credits`, a retry of the same id returns `id_already_failed`; to try again the application "must generate a new idempotency id" (create_transfers reference). This fixes the outcome of a command id forever. Calcify's retryable PENDING obligation after a shortfall needs the same explicit rule about which identity a retry uses.

T4. Expiry and time. Timeouts are relative seconds on cluster time assigned by TigerBeetle; imported transfers cannot have a timeout. A replay-deterministic design must not use them (the 10-02 research already notes the logical-time gap). Expired transfers cannot be posted or voided.

T5. Partial post releases the remainder (correctly noted in the single-server review). Left out: a residual hold can be kept by linking the partial post to a new pending transfer for the remainder in the same chain (`linked` is optional on post-pending). Inference from the documented flags, not tested.

T6. CDC publishes over AMQP 0.9.1 only, from a single-instance job. A design with a Kafka API and TigerBeetle behind it needs its own bridge to Kafka. See also row 19 on expiry events.

### NATS (Reef D-037, not the Calcify core)

N1. reef:docs/DECISIONS.md:554 defines accepted as returned after "durable JetStream publish acknowledgement". Current NATS docs (surviving-node-loss page, not cited): "A write can still sit unsynced after it gets a PubAck, long enough that an OS crash could lose it, no full restart required." A search of the repo found no `sync_interval` or sync setting, and compose.local.yml and the Hetzner stream-ack compose start `nats:2.15` with `-js` and a store directory, no config file and one server. So "durable" means process-crash durable there, not power or OS-crash durable. MEDIUM for Reef.

## Method and limits

- Pages fetched with curl through the proxy and converted to text; extra pages (TigerBeetle time, create_transfers, repo architecture and data-file docs; NATS publishing and node-loss; PostgreSQL 19 release notes and trigger docs; JDK source) were read only to test claims or omissions.
- bugs.openjdk.org answered curl with its own 403 error page; WebFetch could not resolve it.
- The Tiger Data result tables were not in the downloaded page text; row 40 rests on the article's prose.
- Nothing was written in either repository.
