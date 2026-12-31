# Calcify source check: Kafka, Redpanda, Confluent, Flink, Debezium

> Working note by an AI agent, 31 December 2026. Code claims come from reading; nothing was run.
> `reef:` is dills122/reef and `reef-records:` is dills122/reef-records.

Read on 2026-12-31. All 42 checklist URLs returned HTTP 200. Redpanda "current" pages are now v26.3; the design pins v26.2.x, and the two cloud/current-docs differences noted below matter for that reason.

Verdict counts (one per URL, worst citing location wins): SUPPORTED 35, PARTLY 4, NOT SUPPORTED 2, STALE 1, CONTRADICTED 0, UNREACHABLE 0.

Weight: HIGH = a design choice rests on it; LOW = background.

## 1. Problems that matter, most serious first

### P1. HIGH: resolver punctuator output is not fenced across instances (KAFKA-21363, not cited)

- Design claim: "at most one fenced active publisher per partition/generation" (records: CALCIFY_PHASE2_ARCHITECTURE_REVIEW_2026-09-29.md:104).
- [KAFKA-21363](https://issues.apache.org/jira/browse/KAFKA-21363), Open, reported on 4.4.0: "The two instances have different transactional ids, so they do not fence each other either." A reply on the ticket (2026-11-10) says a punctuator commit with no input offsets is a "write-only TX" which "break the EOS guarantees Kafka Streams builds on".
- Checked in the 4.3.1 sources: `sendOffsetsToTransaction` does nothing for an empty map; `StreamTask` returns offsets only for partitions consumed by that task object; punctuation alone marks the task for commit. The check is client side, so the broker (Redpanda or Kafka) does not change it.
- Reef code: `CalcifyResolverProcessor.kt:47` drains pending work from a 10 ms wall-clock punctuator, `drain()` reads the source itself and calls `context.forward`, `init` pauses the input partition while work is pending, and `CalcifyResolverRuntime.kt` uses EOS v2 with the classic protocol. So a reassigned task with pending work commits output with no offsets.
- Trigger: an instance cut off from the group coordinator that still reaches the transaction coordinator and partition leaders. Effect: duplicate output, interleaved changelog writes, possible store divergence after a clean restart.
- Status: code reading only, not reproduced. A version bump does not fix it (no fix released).

### P2. HIGH: Redpanda does not implement KIP-890; the design never mentions KIP-890 or KAFKA-17754

- [Redpanda Kafka compatibility](https://docs.redpanda.com/streaming/current/develop/kafka-clients/) (same text on 26.2 and Cloud pages): "Redpanda does not implement the server-side portion of KIP-890"; "Kafka 4.x clients detect that Transactions V2 is unsupported and fall back to the original transaction protocol".
- [KIP-890](https://cwiki.apache.org/confluence/display/KAFKA/KIP-890:+Transactions+Server-Side+Defense) says of late records on old clients: "This issue can only be avoided with the new clients through the epoch bump."
- [KAFKA-17754](https://issues.apache.org/jira/browse/KAFKA-17754): "A delayed EndTxn message can cause aborted read, lost writes, atomicity violation". Resolved; comment of 2026-08-12: "should be resolved by KIP-890 and its related followups".
- [Jepsen Bufstream 0.1.0](https://jepsen.io/analyses/bufstream-0.1.0): "The Kafka transaction protocol is fundamentally broken and must be revised".
- Redpanda claims its implementation "is not susceptible to this class of errors" (errors "specific to Kafka's replication model"). KAFKA-17754 is a request-ordering flaw in the client protocol, so that sentence does not clearly cover it. Susceptibility is unverified either way.
- Affected: every exactly-once claim for decisions, state and output (RFC, resolver, finance).

### P3. MEDIUM: wrong fencing mechanism in a decided record, and the real one is unverified on Redpanda

- reef: docs/work/CALCIFY_FINITE_P3_OWNER_EPOCH_DESIGN.md:11-12 says "EOS v2 transactional ids fence a zombie producer at the broker ... A second finance process therefore cannot fork the decision log."
- In 4.3.1 the EOS v2 id is `application.id-processId-threadIdx`, so a different instance has a different id. The cross-instance fence is the consumer-group generation check in TxnOffsetCommit ([KIP-447](https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics)).
- I found no statement in the Redpanda pages read that it enforces that check. Broker source was not available to this session.
- In the retained stale-owner logs every fencing rejection is at `send` (InvalidProducerEpoch or ProducerFenced), none at `sendOffsetsToTransaction` or commit. My inference: this shows the timed-out open transaction being fenced, not the generation check on a new transaction.

### P4. MEDIUM: Jepsen's Redpanda analysis is not cited

- [Jepsen Redpanda 21.10.1](https://jepsen.io/analyses/redpanda-21.10.1) (2022-04-29): 7 safety and 3 liveness issues, including aborted reads and lost writes; "a process pausing for a few seconds could cause data loss". Several fixed in 21.11.15 / 22.1.1; lost/stale messages were "still investigating". Transactions allow G0 and G1c (write-write) by design.
- Old versions, so it is not evidence against 26.2. It is the reason to test the stale-owner and process-pause cases. The design cites Jepsen for TigerBeetle but not for its own broker.

### P5. MEDIUM-LOW: source-log producer uses the pre-KIP-447 offset call; the stated reason is stale

- reef: docs/THROUGHPUT_SCALING_20K_50K_INVESTIGATION.md:178-180: "Pinned Sarama `v1.43.2` ... not the newer group-metadata fencing API". `services/matching-engine/go.mod` pins v1.61.1, which has `AddOffsetsToTxnWithGroupMetadata`.
- `streamdirect/kafka.go:547` calls `AddOffsetsToTxn`; Sarama then sends an undefined generation, which tells the broker "to skip that fencing". Safety rests on the fixed per-partition transactional id plus an ownership group.
- Code observation, untested: `runner.go:185-192` fetches the committed offset before creating the transactional producer, so a not-yet-fenced old owner could commit in between. Calcify's own control writer spec requires `initTransactions()` first.

### P6. LOW: citations that do not support their sentence

See rows 04, 05, 07, 13, 15, 31, 36 in the table.

## 2. Verdict table

Aliases. reef (docs/): RFC = work/CALCIFY_SYSTEM_ARCHITECTURE_RFC.md, P2IMPL = work/CALCIFY_PHASE2_IMPLEMENTATION.md, TPI = THROUGHPUT_SCALING_20K_50K_INVESTIGATION.md.
records (docs/): RES, FINAL, BLIND, INDEP = research/CALCIFY_SYSTEM_ARCHITECTURE_{RESEARCH,FINAL_REVIEW,BLIND_REVIEW,INDEPENDENT_REVIEW}_2026-10-02.md; SSR = research/CALCIFY_SINGLE_SERVER_ARCHITECTURE_REVIEW_2026-10-11.md; P2AR = research/CALCIFY_PHASE2_ARCHITECTURE_REVIEW_2026-09-29.md; P2EXP = research/CALCIFY_PHASE2_EXPERIMENTS_2026-09-30.md; SLR = research/CALCIFY_PHASE2_SOURCE_LANE_RESEARCH_2026-09-29.md; DT = research/CALCIFY_DIRECT_THROUGHPUT_2026-10-02.md; ADD, IR, ORFC = research/calcify-system-architecture-inputs/{review-addendum,initial-review,original-rfc}.md; SWI = work/CALCIFY_STORE_WRITES_INVESTIGATION.md; CPR = work/CALCIFY_COMMITMENT_PRACTICE_RESEARCH_2026-10-14.md; DISC = work/CALCIFY_PHASE2_DISCOVERY.md; EV = evidence/calcify-financial-sprint1/.

| # | Source | Cited at | Verdict | Quote from source / note | Claim and weight |
|---|---|---|---|---|---|
| 01 | [KIP-447](https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics) | ADD:174 | SUPPORTED | Per-thread producer; group-generation fencing. | Listed source only. |
| 02 | [KIP-844](https://cwiki.apache.org/confluence/display/KAFKA/KIP-844%3A+Transactional+State+Stores) | SWI:124 | SUPPORTED | KIP is "Discarded (in favor of KIP-892)". Behaviour still holds; 4.3 upgrade guide: "state stores are still wiped and fully restored". | EOS wipes store after unclean stop. LOW; cite the upgrade guide. |
| 03 | [Debezium outbox router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html) | RES:138 | SUPPORTED | Avoids database/event inconsistency; event id removes duplicates. "Same database transaction" is implied, not literal. | Outbox plus idempotent delivery. LOW. |
| 04 | [Confluent JDBC sink](https://docs.confluent.io/kafka-connectors/jdbc/current/sink-connector/overview.html) | CPR:67 | PARTLY | "records are delivered at least once"; upsert "provides idempotence". `batch.size` does not appear on this page. | Practice precedent. LOW. |
| 05 | [Redpanda Cloud transactions](https://docs.redpanda.com/cloud-data-platform/develop/transactions/) | RFC:628, RES:111, FINAL:47 | PARTLY | Has "remove the deleted partitions (and related messages) from the transaction scope". No remote-recovery warning. | RES says "Cloud/legacy sources also retain those caveats": only the deletion one for Cloud. FINAL words it correctly. LOW. |
| 06 | [Redpanda Cloud architecture](https://docs.redpanda.com/cloud-data-platform/get-started/architecture/) | P2IMPL:33 | SUPPORTED | "a majority of its replicas must have written that event". Page says nothing on ISR or fsync; those come from other pages. | Raft quorum acknowledgement. LOW. |
| 07 | [Redpanda 23.3 transactions](https://docs.redpanda.com/streaming/23.3/develop/transactions/) | RFC:629, RES:112, FINAL:49 | STALE | "This version is no longer supported. It reached its end of life on December 22, 2024." Both caveats are present. | Cited as legacy; not evidence about 26.2. LOW. |
| 08 | [Redpanda topic config](https://docs.redpanda.com/streaming/current/develop/manage-topics/config-topics/) | ORFC:576 (used at :447), ADD:175 | SUPPORTED | Write caching does not apply to transactions or consumer offsets; these are fsynced. | Durability basis. HIGH, holds. |
| 09 | [Same, #configure-write-caching](https://docs.redpanda.com/streaming/current/develop/manage-topics/config-topics/#configure-write-caching) | RES:109 | SUPPORTED | As row 08. | HIGH, holds. |
| 10 | [Redpanda producers](https://docs.redpanda.com/streaming/current/develop/produce-data/configure-producers/) | IR:396, TPI:328, EV durability-readback-correction.md:5 | SUPPORTED | "fsyncing every message to disk before acknowledgement"; write caching skips the fsync wait; JSON verbosity and batching notes present. | HIGH for durability, holds. |
| 11 | [Redpanda transactions](https://docs.redpanda.com/streaming/current/develop/transactions/) | RFC:627, TPI:176, SSR:243, BLIND:40, INDEP:71, RES:110, ADD:176, EV README:128 and two reviews | SUPPORTED | Both caveats present, incl. "Atomicity of transactions is not guaranteed when remote recovery is used". Page is now v26.3. | Recovery limits. HIGH, holds. |
| 12 | [Redpanda topic properties](https://docs.redpanda.com/streaming/current/reference/properties/topic-properties/) | P2IMPL:33, DT:86 | SUPPORTED | `write.caching` acknowledges "without waiting for it to be written to disk"; `max.message.bytes` documented. | LOW. |
| 13 | [KAFKA-12634](https://issues.apache.org/jira/browse/KAFKA-12634) | SWI:124 | NOT SUPPORTED | About writing a checkpoint after restore, "only for at-least-once processing". Fixed 3.5.0. | Cited for the EOS wipe claim. LOW (claim true per row 02). |
| 14 | [KAFKA-12766](https://issues.apache.org/jira/browse/KAFKA-12766) | SWI:123 | SUPPORTED | "Streams disables the write-ahead log (WAL)". | LOW. |
| 15 | [KAFKA-13249](https://issues.apache.org/jira/browse/KAFKA-13249) | SWI:124 | NOT SUPPORTED | "Checkpoints do not contain latest offsets on shutdown when using EOS": clean shutdown, fixed 2.8.2/3.0.0. | Same claim as row 13. LOW. |
| 16 | [KAFKA-20685](https://issues.apache.org/jira/browse/KAFKA-20685) | SSR:255 | SUPPORTED | Fixed 4.1.3, 4.2.2; design rightly says it is not evidence about 4.3.1. | LOW. |
| 17 | [Kafka 2.6 Streams architecture](https://kafka.apache.org/26/streams/architecture/) | SLR:30 | SUPPORTED | Each partition is a totally ordered sequence. Old version, claim unchanged. | Order only within a partition. HIGH, holds. |
| 18 | [Kafka 2.8 topic configs](https://kafka.apache.org/28/configuration/topic-level-configs/) | CPR:82 (used at :31) | SUPPORTED | "minimum time a message will remain uncompacted", default 0. Redpanda states it per segment. | Undo-option note. LOW. |
| 19 | [Kafka 3.4 core concepts](https://kafka.apache.org/34/streams/core-concepts/) | P2AR:32 | SUPPORTED | Offsets, state and outputs completed atomically. | HIGH, holds for Apache (see P1, P2). |
| 20 | [KafkaConsumer 4.2](https://kafka.apache.org/42/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) | P2AR:100 | SUPPORTED | Pause causes no rebalance; rebalance does not preserve it. | Backpressure design. HIGH, holds. |
| 21 | [ProducerFencedException 4.2](https://kafka.apache.org/42/javadoc/org/apache/kafka/common/errors/ProducerFencedException.html) | P2AR:91 | SUPPORTED | Same-id fencing only. It does not fence EOS v2 instances, whose ids differ. | Handoff principle. HIGH context: see P1, P3. |
| 22 | [Running app 4.2](https://kafka.apache.org/42/streams/developer-guide/running-app/) | P2AR:91 | SUPPORTED | Warmup and standby restore. | LOW. |
| 23 | [Consumer configs 4.3](https://kafka.apache.org/43/configuration/consumer-configs/) | RFC:364, EV initial-recommendation.md:49 | SUPPORTED | `max.poll.records` does not affect fetching; oversized first batch still returned. | Memory limits. HIGH, holds. |
| 24 | [Generated consumer config](https://kafka.apache.org/43/generated/consumer_config.html) | SSR:237 | SUPPORTED | As row 23. | LOW. |
| 25 | [Generated topic config](https://kafka.apache.org/43/generated/topic_config.html) | P2AR:34, P2EXP:209 | SUPPORTED | Retention ignores consumer position; compaction keeps latest per key. | Source history. HIGH, holds. |
| 26 | [ConsumerRebalanceListener](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/ConsumerRebalanceListener.html) | P2AR:91 | SUPPORTED | Lost partitions may already be owned by others. | LOW. |
| 27 | [KafkaConsumer 4.3](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) | P2IMPL:31, P2EXP:204, ADD:173 | SUPPORTED | LSO reads, offset gaps, pause not preserved. | HIGH, holds. |
| 28 | [KafkaClientSupplier](https://kafka.apache.org/43/javadoc/org/apache/kafka/streams/KafkaClientSupplier.html) | P2EXP:203 | SUPPORTED | Javadoc is now 4.3.2. | LOW. |
| 29 | [KafkaStreams](https://kafka.apache.org/43/javadoc/org/apache/kafka/streams/KafkaStreams.html) | P2EXP:207 | SUPPORTED | Paused topologies still poll and commit. | LOW. |
| 30 | [StreamsBuilder](https://kafka.apache.org/43/javadoc/org/apache/kafka/streams/StreamsBuilder.html) | P2AR:31 | SUPPORTED | No ordering guarantee across topics. | Rejects merge/join ordering. HIGH, holds. |
| 31 | [Streams architecture 4.3](https://kafka.apache.org/43/streams/architecture/) | RFC:655, SSR:120, RES:91, IR:72, ORFC:574, ADD:170 | PARTLY | "Each thread can execute one or more tasks". Nothing on tasks sharing a transactional producer (IR:72). That fact is true in 4.3.1 source but not from this page. | Other uses supported. LOW. |
| 32 | [Core concepts 4.3](https://kafka.apache.org/43/streams/core-concepts/) | RFC:517, SSR:305, BLIND:40, FINAL:64, INDEP:70, RES:87, IR:27 and :310, ORFC:573, ADD:169 | SUPPORTED | EOS covers Kafka input, state and output. Guarantee is phrased per input record. | HIGH; holds for Apache, see P1, P2. |
| 33 | [App reset tool](https://kafka.apache.org/43/streams/developer-guide/app-reset-tool/) | ADD:172 | SUPPORTED | Does not reset output topics; instances must be stopped. | LOW. |
| 34 | [Configuring Streams](https://kafka.apache.org/43/streams/developer-guide/config-streams/) | RFC:512, P2IMPL:31, P2AR:91, P2EXP:199, ORFC:574 (used at :236, :480) | SUPPORTED | Log-and-continue handlers exist; EOS defaults; a standby doubles state space. | Fail-closed handlers. HIGH, holds. |
| 35 | [DSL API](https://kafka.apache.org/43/streams/developer-guide/dsl-api/) | P2AR:31, DISC:135 | SUPPORTED | Co-partitioning; no order between inputs; local joins avoid remote lookups. | HIGH, holds. |
| 36 | [Memory management](https://kafka.apache.org/43/streams/developer-guide/memory-mgmt/) | RFC:1020, SSR:220 and :253, RES:95, IR:208 and :345, ORFC:575, two EV reports | PARTLY | "Kafka Streams runs RocksDB with the write-ahead log (WAL) disabled". SSR:251-253 says KIP-1035 disables the WAL; the page does not, KIP-1035 does not mention it, and KAFKA-12766 shows it off since 3.1. | Restart-cost point still holds. LOW. |
| 37 | [Processor API](https://kafka.apache.org/43/streams/developer-guide/processor-api/) | P2IMPL:31, P2AR:32, P2EXP:195, RES:96, ADD:171, DISC:135 | SUPPORTED | Stores backed by compacted changelogs, restorable after machine loss. | HIGH, holds. |
| 38 | [Running app 4.3](https://kafka.apache.org/43/streams/developer-guide/running-app/) | P2EXP:200 | SUPPORTED | Warmup/restore behaviour. | LOW. |
| 39 | [Testing](https://kafka.apache.org/43/streams/developer-guide/testing/) | RFC:893, EV README:122 and one review | SUPPORTED | "test driver simulates the library runtime". | LOW. |
| 40 | [Flink master fault tolerance](https://nightlies.apache.org/flink/flink-docs-master/docs/learn-flink/fault_tolerance/) | P2AR:33 | SUPPORTED | Barrier alignment; replayable sources, transactional or idempotent sinks. | Alternative. LOW. |
| 41 | [Flink stable fault tolerance](https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/fault_tolerance/) | RES:171 | SUPPORTED | As row 40. | LOW. |
| 42 | [Confluent RocksDB tuning](https://www.confluent.io/blog/how-to-tune-rocksdb-kafka-streams-state-stores-performance/) | SWI:123 | SUPPORTED | Universal compaction, WAL off, caching cuts changelog traffic. Post dated 2021. | LOW. |

## 3. Other things the design should have cited

Besides P1, P2 and P4:

- **Commit timeout wipes state (MEDIUM-LOW).** In 4.3.1 `TaskExecutor`, an EOS commit timeout marks tasks corrupted, so their stores are wiped and restored. [KAFKA-21466](https://issues.apache.org/jira/browse/KAFKA-21466) (open, targets 4.5.0) says "For large stores that restore can be very expensive." This bears on the recovery-time objective; the design only discusses unclean stops.
- **4.3.2 (LOW).** The design pins 4.3.1. The [4.3 upgrade notes](https://kafka.apache.org/43/getting-started/upgrade/) list Streams fixes in 4.3.2, including KAFKA-20805 (state directory cleaned prematurely under KIP-1035, forcing a from-scratch restore).

## 4. Citations outside the checklist that I also opened

All SUPPORTED: KafkaProducer 4.3 javadoc (commit timeout: retry or close, not abort), StreamsUncaughtExceptionHandler responses, producer `buffer.memory`, Redpanda Streaming architecture (Raft majority), Redpanda disk guidance, Kafka 4.1 design (offsets and records commit atomically).

Related code note (LOW): `CalcifyPipeline.publishAndCheckpoint` and `FiniteControlWriter.submit` call `abortTransaction` after any exception, including a commit timeout, which the javadoc says is not allowed.

Not opened: other non-checklist links (sizing, production readiness, tiered storage, 40 producer configs, archive documents, URLs inside broker logs).

## 5. Limits

- Redpanda broker source was not accessible, so Redpanda's behaviour on KAFKA-17754 and on the TxnOffsetCommit generation check is unverified.
- P1 and P5 are code readings; nothing was run against a broker.
- "SUPPORTED" means the page says what the sentence uses it for. It does not mean the behaviour was tested on the pinned Redpanda version.
