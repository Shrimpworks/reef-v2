# Evidence check: distributed design of the trading and post-trade simulator

> Working note by an AI agent, 31 December 2026. Code claims come from reading; nothing was run.
> `reef:` is dills122/reef and `reef-records:` is dills122/reef-records.

Research date: 2026-12-31 (UTC).

How sources are marked:

- **READ**: I read the text of the relevant section (not necessarily the whole document). PDFs were converted to text; code was read from a clone.
- **EXTRACT**: I saw only a fetch tool's extract of the page.
- **SUMMARY**: I saw only search-result summaries. Do not quote these.
- **Judgement**: my own reasoning. No source states it.

Partway through, more hosts were opened (jepsen.io, issues.apache.org, cwiki.apache.org, kafka.apache.org, docs.redpanda.com, martinfowler.com and others). Jepsen, KAFKA-17754, KIP-98, KIP-447, KIP-890, the Redpanda docs and the LMAX article were then read directly.

## Bottom line

The building blocks are established, published techniques. No source found validates this exact combination, so "research-backed" is fair only as "built from documented techniques", not "proven design". One guarantee the design leans on (atomic output plus offset on Redpanda) is weaker than assumed, and takeover needs rules that are not in the design.

| # | Claim | Verdict |
|---|---|---|
| 1 | Replay rebuilds state; hot standby | Supported, with conditions |
| 2 | Shared log, selective apply, no 2PC | Partly: only for effects no other shard can refuse |
| 3 | Kafka transactions give atomic output+offset and fence zombies | Partly on Apache Kafka 4.0+; atomicity in doubt on Redpanda; transactional.id alone is not enough |
| 4 | Sub-accounts for the hot account; reserve then post/cancel | Partly |
| 5 | Counter-arguments | Real ones exist (TigerBeetle, single-log limits) |
| 6 | Simulation plus fault injection | Supported as bug finding, not as proof |

## 1. Deterministic replay and hot standby

**Verdict: supported, with conditions.**

- LMAX (READ, https://martinfowler.com/articles/lmax.html): state is rebuilt by replaying input events, with nightly snapshots. "Each input event is processed by multiple processors, but all but one processor has its output ignored. Should the live processor fail, the system switches to another one." The same article says business logic cannot call external services directly.
- Scalable SMR, introduction and abstract (READ, https://github.com/longle255/cosmmus-resources/blob/master/archives/SSMR-reference/published_paper.pdf, a copy in an author group's repository): replicas executing the same order deterministically reach the same state.
- Schneider 1990, state machine approach (SUMMARY, https://www.cs.cornell.edu/fbs/publications/SMSurvey.pdf, not reachable).
- Kafka Streams standby replicas (READ, https://github.com/apache/kafka/blob/trunk/docs/streams/architecture.md) restore from a changelog of state updates, not by re-running the input. That differs from this design, which recomputes from input and so depends on determinism.

Conditions the sources imply, and gaps (judgement):

- Every input to a decision must be in the log: time, reference data, random values, external replies. Old records replayed by new code can give different state.
- LMAX does not use Kafka transactions and is one in-memory process per replica. It supports the standby idea, not the commit or fencing mechanism.
- **Gap in the design:** if the standby has applied records past the primary's last committed offset and threw those outputs away, takeover loses them. The standby must apply only up to the committed offset, or keep (or be able to regenerate) the outputs beyond it.
- Replay needs the whole log or snapshots. Redpanda's `log_retention_ms` default is 7 days (READ, https://github.com/redpanda-data/redpanda/blob/dev/src/v/config/configuration.cc).

## 2. Shared ordered log, selective consumption, no two-phase commit

**Verdict: partly. True for the narrow case; the narrow case must be stated.**

Support:

- H-Store (READ, https://www.vldb.org/conf/2007/papers/industrial/p1150-stonebraker.pdf, section 4) names the property: "A transaction class is strongly two-phase if it is two-phase and additionally has the property that phase 1 operations on all replicas result in all replica sites aborting or all continuing." Where that holds, sites need not exchange votes.
- Calvin, as described and re-implemented by an independent evaluation (READ, https://www.vldb.org/pvldb/vol10/p553-harding.pdf): deterministic order, no 2PC.

Where it stops being true:

- **Data-dependent abort.** Same paper: "If data from these local reads are needed during transaction execution at other servers (e.g., to determine whether a transaction should abort based on values in the database), then the system forwards them to the active servers." So Calvin is not "each shard looks only at itself". Adding such a condition cost Calvin 36% throughput in one setup (16 servers, medium contention).
- **Dependent transactions.** Read and write sets must be known before execution. Otherwise a reconnaissance pass runs first and the transaction restarts if the data moved (READ: same paper; also https://www.vldb.org/pvldb/vol13/p2047-lu.pdf).
- **Cross-shard reads.** Scalable SMR (READ, link above): "simply ordering commands consistently across partitions is not enough to ensure strong consistency in partitioned state machine replication." It adds signals between partitions.
- **Single partition as sequencer.** Harding describes Calvin with a distributed layer of sequencers batching in epochs, not one partition. Calvin supports "order first", not "one partition orders everything".
- Calvin original paper: SUMMARY only (cs.yale.edu not reachable). Tango (SUMMARY, https://sigops.org/s/conferences/sosp/2013/papers/p325-balakrishnan.pdf): reportedly needs extra "decision records" when a client does not host a transaction's read set.

Design consequences (judgement):

- Applying a clearing-log record must never fail on any shard. Validate before appending; a rejection is a new compensating record.
- Any rule that needs two shards' data (cash on one, securities on another; a participant's accounts split across shards) becomes logged steps.
- A cross-shard report or invariant check is valid only at one common clearing-log offset. Shards run at different speeds.

## 3. Kafka transactions, fencing, and Redpanda

**Verdict: partly. Sound mechanism with a known protocol hole that Apache Kafka closed and Redpanda has not adopted. Fencing by transactional.id is necessary, not sufficient.**

### What is supported

- Output and offsets commit in one transaction (READ, https://github.com/apache/kafka/blob/trunk/docs/design/design.md, "Using Transactions"). `transactional.id` "makes sure that a restarted application causes any in-flight transaction from the previous instance to abort."
- KIP-98 (READ, https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging): "Exactly one active producer with a given TransactionalId. This is achieved by fencing off old generations when a new instance with the same TransactionalId comes online." The same page warns that consumer-side guarantees are weaker (compaction, segment deletion).
- KIP-447 (READ, https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics): under the older model "assignments are assumed to be static". One transactional.id per partition, as here, fits that.

### The protocol hole

- KIP-890 motivation (READ, https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense): "a delayed EndTxn marker comes through an a new transaction with the same epoch has started when the request is received. This can result in incorrectly completing a transaction." The same section says late records from old clients can still land in the next transaction: "This issue can only be avoided with the new clients through the epoch bump."
- Jepsen, Bufstream 0.1.0, 2024-11-12 (READ, https://jepsen.io/analyses/bufstream-0.1.0.pdf): write loss, aborted read and torn transactions from the protocol itself. "These issues affect Kafka, Bufstream, and (presumably) other Kafka-compatible systems, and remain unresolved." Java client 3.8.0 confirmed vulnerable. A timeout plus the client's automatic retry is enough; the application need not call commit twice.
- KAFKA-17754 (READ through the JIRA REST API, https://issues.apache.org/jira/browse/KAFKA-17754): **Resolved, Fixed, 2026-08-12**; affects 3.8.0; no fixVersions recorded. Closing comment: "This issue should be resolved by KIP-890 and its related followups." An earlier comment from a Kafka developer: without KIP-890 a late EndTxn "could commit a torn transaction".

### Where it is fixed

- Apache Kafka 4.0.0 and later (commit containing the per-transaction epoch bump first appears in tag 4.0.0, READ from git history). Needs `transaction.version=2` and a 4.0+ producer (READ, https://github.com/apache/kafka/blob/trunk/docs/operations/transaction-protocol.md). EndTxn version 5 carries it (READ, https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/resources/common/message/EndTxnRequest.json).
- KIP-890 part 1 (server-side verification) does not close the delayed-EndTxn case.
- Follow-up fixes to the new path were still being merged in October 2026 (KAFKA-21181, READ commit messages; error handling, not data loss as far as the messages say).

### Redpanda

- Redpanda docs (READ, https://docs.redpanda.com/streaming/current/develop/kafka-clients/): "Redpanda does not implement the server-side portion of KIP-890, which addresses transaction errors specific to Kafka's replication model. Redpanda's implementation of transactions is not susceptible to this class of errors." Kafka 4.x clients fall back to the old protocol.
- Source confirms the absence: `end_txn_handler` supports versions 0 to 3 on `dev` (commit d994487, 2026-11-12) and on tag v26.2.2 (READ, https://github.com/redpanda-data/redpanda/blob/dev/src/v/kafka/server/handlers/end_txn.h).
- Coordinator code (READ, https://github.com/redpanda-data/redpanda/blob/dev/src/v/cluster/tx_gateway_frontend.cc and tm_stm_types.cc): a commit request is accepted when the transaction is ongoing and producer id and epoch match. The request carries no transaction number. Redpanda's internal `tx_seq` guards coordinator-to-partition messages, not client-to-coordinator ones. Redpanda does reject transactional writes when no transaction is open, which covers the late-produce hanging case.
- **Judgement:** Redpanda's statement does not address KAFKA-17754, which is not specific to Kafka replication. From the code, a late or duplicated EndTxn from transaction N arriving during N+1 would end N+1. **I found no test demonstrating it on Redpanda, and I did not run one.**
- The clients resend: Java per KAFKA-17754; franz-go today resends EndTxn "until the coordinator answers" at the same epoch against a broker without KIP-890 (READ, https://github.com/twmb/franz-go/blob/master/pkg/kgo/txn.go, commit b6f40ec, 2026-12-30). Jepsen 2024 believed franz-go re-initialised on timeouts; do not rely on that.
- Jepsen, Redpanda 21.10.1, 2022 (READ, https://jepsen.io/analyses/redpanda-21.10.1.pdf): three liveness and seven safety issues, including aborted reads, lost transactional writes, inconsistent offsets and lost or stale messages. Several fixed (21.10.2, 21.10.3, 21.11.15); lost/stale messages and one crash were still open at publication. Transactions "may ... allow G0 (write cycle) and G1c (circular information flow) by design". Jepsen's analyses index (READ) lists no later Redpanda report, so this is old evidence in both directions.
- Redpanda also says atomicity "is not guaranteed when remote recovery is used" (READ, https://docs.redpanda.com/current/develop/transactions/).

### Is transactional.id fencing enough for takeover?

No.

1. It is "latest initTransactions wins", not a leader election. KIP-447 (READ): "A zombie process may invoke InitProducerId after falling out of the consumer group. In order to distinguish zombie requests, we need to leverage group coordinator". A supervisor restarting the old primary would take the partition back (judgement).
2. It fences writes made with that transactional.id only, not reads, external side effects or other producers (judgement).
3. Order matters: fence, then read the committed offset as stable (KIP-447; Redpanda honours `require_stable`, READ in its group offset store), then write.
4. After any abort, the Kafka docs require resetting position and state: "the application's state and in particular the current position of the consumer must be reset explicitly". In-memory deterministic state must be discarded and rebuilt.
5. `read_committed` stops at the last stable offset (READ, KafkaConsumer javadoc; Redpanda transactions page). One stuck transaction on the clearing log stalls every ledger shard until timeout. Offsets have gaps (markers, aborted records).

## 4. Splitting the hot account; reserve then post or cancel

**Verdict: partly.**

- Escrow (READ, https://www.vldb.org/conf/1992/P175.PDF, which restates O'Neil 1986 and later site-escrow work): in site escrow "each site places resources in escrow" and may spend its share without consulting others; when short it asks other sites to donate. O'Neil original: SUMMARY only.
- Coordination avoidance (READ, https://www.vldb.org/pvldb/vol8/p185-bailis.pdf): "coordination can only be avoided if all local commit decisions are globally valid." A greater-than threshold is safe without coordination for counter increments "but not decrement".
- Helland, "Life beyond distributed transactions" (READ, https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf): atomicity only within one entity; between entities use tentative operations; "Every tentative operation eventually confirms or cancels"; receivers must remember processed messages.
- Sagas (SUMMARY, DOI 10.1145/38713.38742): no isolation, intermediate states are visible. Redpanda's own docs say the same about the saga pattern (READ).

Not supported or missing:

- No source found describes "one CCP sub-account per shard, netting to zero". It is an application of escrow and commutative counters (judgement).
- "Sums to zero" is not enforced by any shard. It holds by construction if both legs are applied, and can only be checked at a common offset (judgement).
- If a CCP sub-account must not go negative (it can only deliver what it received, possibly on another shard), independent application breaks. It needs logged transfers between sub-accounts, the donation step of site escrow (judgement).
- Reserve/post needs a named owner that appends post or cancel, an idempotency key per reservation, and timeouts expressed as log records, not wall-clock reads (judgement).

## 5. Counter-arguments

- TigerBeetle (READ, https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/concepts/performance.md): "sharding in financial databases is notoriously difficult, and contention issues often negate the would-be benefits. Specifically, a small number of hot accounts are often involved in a large proportion of the transactions, so the shards responsible for those accounts become bottlenecks." It runs single-threaded with one leader. ARCHITECTURE.md (READ) adds that each transfer touches two accounts. This is a design argument by a vendor, not a measurement of this design. The CCP split answers the single hot account, not other concentration.
- Single sequencing log: a peer-reviewed comparison (READ section, https://www.vldb.org/pvldb/vol18/p1522-fan.pdf) says Corfu-style logs are limited by stragglers and hotspots, and that Scalog keeps one total order at a latency cost. vCorfu reportedly finds that replaying a whole shared log limits consumers (SUMMARY, https://usenix.org/conference/nsdi17/technical-sessions/presentation/wei-michael).
- Judgement: every ledger shard reads and decodes every record, so adding shards does not reduce that cost; the single partition's leader caps total trade rate and is a shared failure point. For a simulator this may be fine. No benchmark was found or run.

## 6. Deterministic simulation and fault injection

**Verdict: supported as a way to find bugs; it proves nothing about their absence.**

- FoundationDB testing page (READ, https://apple.github.io/foundationdb/testing.html): whole-cluster deterministic simulation. The page has no limitations section.
- FoundationDB SIGMOD 2021 paper (SUMMARY; a third-party reading note seen as EXTRACT, https://github.com/arriqaaq/dlp/blob/master/topics/16-testing-correctness/reading-fdb-simulation.md): reportedly cannot test performance, third-party code, or OS contracts weaker than assumed.
- TigerBeetle simulator docs (READ, https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/vopr.md).
- Jepsen, TigerBeetle 0.16.11 (READ, https://jepsen.io/analyses/tigerbeetle-0.16.11.pdf): a query bug "went undetected by all four TigerBeetle fuzzers which perform index scans", including the simulator, because of how test data was generated; a crash was also missed because the simulator corrupted whole sectors, not single bits.
- Jepsen (READ, Bufstream report): "we can prove the presence of bugs, but not their absence."

For this design (judgement): the fake log is a model of Redpanda as you understand it. It cannot reveal broker behaviour it does not model.

## Changes the design needs

1. **Do not rest correctness on Redpanda transaction atomicity.** Either use Apache Kafka 4.0+ with `transaction.version=2` and a supporting client, or keep Redpanda and add end-to-end checks: each output carries (source partition, source offset, ordinal) plus writer epoch and contiguous sequence; consumers drop duplicates and halt on gaps; recovery replays from a snapshot to re-emit. Re-running initTransactions after a timeout does not fully close the hole, because clients resend internally.
2. **Takeover protocol:** a single authority decides who is primary; the old process must not restart straight into initTransactions; fence, fetch stable committed offset, apply to it, then write; standby keeps or regenerates outputs past that offset.
3. **On abort or unknown outcome:** discard in-memory state and rebuild.
4. **State the no-2PC rule:** clearing-log application cannot fail; cross-shard decisions are logged steps; cross-shard reads use a common offset.
5. **CCP sub-accounts:** no per-sub-account bound, or logged transfers between them.
6. **Configuration:** infinite retention or snapshots; no compaction on replay logs; write caching off. `rpk --mode dev-container` sets `unsafe-bypass-fsync` and `write_caching_default: true` and warns data can be corrupted on unclean shutdown (READ, https://github.com/redpanda-data/redpanda/blob/dev/src/go/rpk/pkg/cli/redpanda/start.go), so durability drills must not use it. Default `acks=all` otherwise fsyncs on a majority (READ, https://docs.redpanda.com/current/develop/produce-data/configure-producers/). Watch last-stable-offset lag.
7. **Tests:** against real Redpanda, commit transaction N, open N+1, send N's EndTxn again, and see whether N+1 is ended. This needs only a raw protocol client, no network faults, and settles the main open question. Add to the fake log: torn transaction, aborted read, unknown commit outcome, zombie re-init, stuck transaction, offset gaps.

## Not verified

- No test was run against any broker.
- Calvin original, Tango, Schneider, the FoundationDB paper, Sagas and O'Neil 1986 were not read.
- Whether franz-go or the Java client can be configured never to resend EndTxn.
- Redpanda behaviour after v26.2.2 releases beyond the `dev` commit listed.
