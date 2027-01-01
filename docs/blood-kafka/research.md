# Our own Kafka client in Blood: research and a proposed design

Research only. No client code was written. Dated 1 January 2027.

Marks: **[S]** read in source. **[D]** stated in docs. **[T]** tried here. **[J]** my judgment.

## Short answer

- Blood can do this job. It has TCP, CRC32C, byte handling, a simulated network, property
  tests and a model checker. [S] A hello world and a TCP round trip worked. [T]
- Our part of Kafka is small: 9 request types, one version of each. [J]
- **Two Kafka clients in Blood already exist.** Neither uses the newer transaction protocol
  (KIP-890 part 2) that we want. [S]
- Blood is pre-alpha and changes fast. Keep the client off the critical path until it passes
  the fault tests (slice 8 in section 6). [J]

## Two things to fix in the main design, in any language

1. **"Read to the end" can miss your own records.** With `read_committed`, the "end" stops
   before the oldest open transaction of *any* writer in the partition [S]. Our post-trade log
   has several writers [D].
   Reproduced on Kafka 4.4.0 [T]: writer B opened a transaction and held it. Writer A wrote and
   committed 3 records after it. A committed reader saw **0 records**. The uncommitted end was 24.
   After B was fenced, A's records appeared.
   **Rule:** fence first. Then take the high watermark (the *uncommitted* end). Then read
   committed records until your position reaches it. [J]
   This can wait until the other writer's transaction ends or times out. The default timeout is
   60 s [D]. Set it much lower. [J]
2. **Do not use Kafka's producer epoch as the "writer's epoch"** in `design.md`. With KIP-890
   it goes up at every commit. [S] Take our epoch from whatever picks the primary. [J]

## 1. What we need from Kafka

Kafka 4 in KRaft mode. Produce to a chosen partition. One writer per partition, with
transactions and fencing. Read assigned partitions with `read_committed`. No consumer groups.
Check topic settings and topic ids at start. No TLS, SASL or compression yet.

| API | Key | Version we send | Used for |
|---|---|---|---|
| ApiVersions | 18 | 4 | check versions; read the `transaction.version` feature |
| Metadata | 3 | 12 | topic ids, leaders, leader epochs |
| DescribeConfigs | 32 | 4 | start-up checks on topics |
| ListOffsets | 2 | 6 | first offset, committed end, high watermark |
| Fetch | 1 | 16 | reading; names topics by id |
| FindCoordinator | 10 | 4 | find the transaction coordinator (key type 1) |
| InitProducerId | 22 | 5 | get a producer id; fence the old writer |
| Produce | 0 | 13 | writing; joins the partition to the transaction by itself |
| EndTxn | 26 | 5 | commit or abort; returns a new epoch |

- Kafka 4.4.0 offers all of these and has `transaction.version` 2. [T]
- Produce 13 (topic ids) needs Kafka 4.1 or newer. Kafka 4.0 stops at Produce 12. [S]
- All nine are "flexible" versions: compact strings and arrays, and tagged fields. Request
  header v2, response header v1. ApiVersions replies always use header v0. [S]
- Not needed: AddPartitionsToTxn, every consumer group and offset commit API, SASL,
  CreateTopics (scripts create topics). [J]
- If `transaction.version` is below 2, stop. No fallback to the old protocol. [J]

## 2. Blood clients that already exist

Found by web search. Blood's own repo has none. [S] I read them but did not build or run them.

| | `github.com/oneslash/blood-kafka` | `github.com/amumurst/blood-kafka` |
|---|---|---|
| Its own warning | "Do not use this in production yet" | "proof of concept ... not meant for anyone to use" |
| Licence | MIT | Apache 2.0 |
| Age | 58 commits since 24 Dec | 136 commits, 28 to 30 Dec |
| Scope | producer, consumer, groups, admin, TLS, SASL, compression | the same, plus Avro and a schema registry |
| Transactions | old protocol (AddPartitionsToTxn, EndTxn 3, Produce capped at 11) | old protocol (no EndTxn 4+, no Produce 10+) |
| Topic ids in Fetch | yes | no |
| `read_committed` | yes, the default | yes, not the default |
| Tests | simulated network; real brokers 3.8.1, 4.0.0, 4.4.0 | in-memory broker, model tests; real brokers 2.8, 3.9, 4.0 |

All rows are from their READMEs, source and CI files. [S][D] Both are useful: they show that
Blood can carry a Kafka client, and they can be read for layout. Neither fits us as is. [J]

## 3. How established clients are built

### Structure

| Client | Protocol code | Concurrency | Leader changes | KIP-890 part 2 | Test doubles |
|---|---|---|---|---|---|
| Java (`apache/kafka`) | generated from the JSON files | producer has one sender thread | refresh metadata; only accept newer leader epochs | yes | `MockClient` |
| librdkafka (C) | hand-written | main thread plus one per broker | refresh on error; leader epochs | **no** | mock cluster |
| franz-go (Go) | own definitions, then generated; checked against Kafka's JSON | goroutines per broker | update metadata and move batches | yes | `kfake`, a fake cluster |
| rskafka (Rust) | hand-written | async; many requests share a connection | drop cached leader, retry | no transactions | property, fuzz, Java interop tests |
| kafka-protocol-rs | generated, codec only | none (no I/O) | none | codec only | decode and integration tests |
| KafkaJS | hand-written per version | one event loop, request queue | refresh metadata | no | tests against Docker brokers |
| kafka-python | reads Kafka's JSON at run time | one I/O thread | request a metadata update | no | scriptable mock broker |

All [S]. KafkaJS has had no commit since May 2024. [S]

### Writing: batches, sequences, transactions

- A connection answers in order. Clients match replies by a correlation id. Java closes the
  connection on a request timeout and fails everything waiting on it. [S]
- Java, librdkafka, franz-go and kafka-python collect records into batches before sending. Java
  retries until a delivery timeout (120 s by default). [S]
- Idempotent producers number records per partition. At most 5 requests may be in flight. A
  "duplicate sequence" reply means success. [S]
- Java has an explicit state table. States include ready, in transaction, committing, aborting,
  abortable error and fatal error. An illegal move makes the producer fatal. [S]
- Errors fall in three groups. **Retriable:** try again (coordinator moved, leader moved).
  **Abortable:** abort this transaction. **Fatal:** this producer is finished (fenced, not
  authorised, version not supported). [S]
- franz-go keeps sending EndTxn until it gets an answer. If the outcome is unknown, only the
  same choice (commit or abort) may be sent again. [S][D]
- With KIP-890, Produce adds the partition itself. EndTxn returns a new epoch and sequences
  restart at 0. The broker replies before the commit markers are written, so the next request
  can get `CONCURRENT_TRANSACTIONS`. Retry it. [S]
- `InitProducerId` aborts the old writer's open transaction. It answers
  `CONCURRENT_TRANSACTIONS` until that is done. The latest caller wins. [S]

### Reading committed records

- The broker returns whole batches, plus a list of aborted transactions. The client filters. [S]
- Sort that list by first offset. Mark a producer when a batch reaches its first offset.
  Unmark it at its **abort marker**. Drop its transactional batches while marked. [S]
- Never return control records. Skip offsets below the one asked for. Move the position past
  every batch, even one that was dropped. Ignore a cut-off batch at the end. [S]
- Java, franz-go, librdkafka and kafka-python use this list and these markers. KafkaJS spots
  an abort marker by the record key alone. [S]

## 4. Bugs they had, and our rule against each

| Bug | Seen in | Our rule |
|---|---|---|
| Record reported written but lost, after reusing a producer whose batch had failed | franz-go [D] | a failed batch ends the writer |
| Abort retried after an unknown EndTxn did nothing; the next commit published "failed" records | franz-go, under KIP-890 [D] | unknown outcome ends the process |
| Retried batch was rebuilt differently | librdkafka [D] | keep the encoded bytes; resend exactly those |
| Committing an empty transaction failed | Java [S] | nothing sent means no EndTxn |
| Abort could loop, or ask for yet another abort | Java [S] | no abort retry loops |
| Aborted list out of order, so aborted records were shown | franz-go [D] | sort it |
| A normal record with key `00 00 00 00` looks like an abort marker | KafkaJS [S, not tested] | check the control flag and marker type |
| Sequence number reset wrongly at its maximum | KafkaJS [S, not tested] | wrap at the i32 maximum; test it |
| Correlation ids overflowed or collided | KafkaJS [D] | one request in flight; check the id |
| A huge length in a reply caused huge allocation | rskafka, kafka-protocol-rs [D] | every length is bounded by the frame |
| Cancelling a request was not safe for the connection | rskafka [D] | any error, timeout or cancel kills the connection |
| Producer or flush stuck forever | Java [S], kafka-python [D] | every wait has a deadline |
| Retry backoff arithmetic overflowed | librdkafka [D] | saturating maths (Blood traps on overflow) |

**Borrow:** Java's explicit state table. franz-go's care with unknown outcomes and `kfake`.
rskafka's "poisoned connection". kafka-protocol-rs's habit of pinning the exact Kafka commit.
From the Blood clients: decoders with no I/O, deadlines through `std.sys.Poll`, linear types for
transactions.

**Avoid:** many versions per API. Background threads. Client-side buffering and linger.
Automatic recovery inside a live producer. Copying a mock broker's behaviour as if it were
Kafka's: librdkafka's mock never returns aborted transactions, so it cannot test our filter. [S]

## 5. Proposed design [J]

Principles: only what we use. Refuse anything unexpected. Any doubt ends the process, and a
restart rebuilds (this matches "unsure outcome" in `design.md`). Protocol logic has no I/O.
One request in flight per connection. No background threads.

### Modules

```
wire      (pure)  ints, varints, compact strings and arrays, tagged fields, crc32c
messages  (pure)  encode_<api>(request) -> bytes
                  decode_<api>(bytes) -> response, or Malformed
records   (pure)  encode_batch(records, producer_id, epoch, sequence) -> bytes
                  decode_batches(bytes) -> batches, or Malformed or BadCrc
filter    (pure)  committed(batches, aborted, from) -> (records, next_offset)
txnstate  (pure)  step(state, event) -> (state, action)
conn      (net)   open(address, deadline)
                  call(request, deadline) -> response      any failure closes it for good
cluster   (net)   open(bootstrap)                          checks versions and features
                  topic(name) -> {id, partitions: leader, epoch, replicas}
                  coordinator(transactional_id) -> address
checks    (net)   check_topic(name, expected_id, expected_partitions)
reader    (net)   assign([(topic_id, partition, offset)])
                  poll(deadline) -> records and positions
                  read_until(partition, offset, on_record)
writer    (net)   open(transactional_id, timeout) -> Writer     fences the old writer
                  Writer.recovery_end(partition) -> offset      high watermark, after fencing
                  Writer.begin() -> Txn
                  Txn.send(partition, records)
                  Txn.commit() / Txn.abort()
```

- `recovery_end` is a method of `Writer`, so nobody can read the end before fencing.
- Make `Writer` and `Txn` linear types. The compiler then rejects a forgotten commit or close.
- Messages: write these nine by hand. A test compares our field lists with Kafka's JSON files
  at a pinned commit. Generate code only if the list grows past about 15.
- Produce always sets `acks` to all. Fetch asks for no fetch session. Frames have a size cap.
- Checks: topic id unchanged, `retention.ms=-1`, `retention.bytes=-1`, `cleanup.policy=delete`,
  first offset 0, 3 replicas, `min.insync.replicas=2`, unclean leader election off.
- A changed topic id, or an offset out of range, is fatal. The log was replaced or cut.

### Writer states

| From | Event | To |
|---|---|---|
| New | InitProducerId succeeds | Ready |
| Ready | first send | InTransaction |
| InTransaction | commit, all sends confirmed | Committing |
| Committing | EndTxn succeeds (new epoch, sequences 0) | Ready |
| InTransaction | abort | Aborting, then Ready |
| Ready | commit with nothing sent | Ready (no request) |
| any | unexpected error, deadline passed, lost EndTxn reply | Dead |

Retried until a deadline: `NOT_LEADER_OR_FOLLOWER`, `LEADER_NOT_AVAILABLE`, `NOT_COORDINATOR`,
`COORDINATOR_NOT_AVAILABLE`, `COORDINATOR_LOAD_IN_PROGRESS`, `CONCURRENT_TRANSACTIONS`,
`NOT_ENOUGH_REPLICAS`. Resend the same bytes. `DUPLICATE_SEQUENCE_NUMBER` is success.
Everything else goes to Dead. Start with a lost Produce reply going to Dead too. Resending it
can come later, as it is safe only with identical bytes.

## 6. Build order [J]

Every slice runs against `apache/kafka:4.4.0` in a container.

| # | Slice | Done when |
|---|---|---|
| 0 | package, pinned toolchain, script that starts a broker | tests run in CI |
| 1 | `wire`, `conn`, ApiVersions | prints versions; refuses `transaction.version` 1 |
| 2 | Metadata, DescribeConfigs, ListOffsets, `checks` | rejects bad retention and a recreated topic |
| 3 | `records`, Fetch of everything | matches the Java console consumer record for record |
| 4 | `filter`, `read_until` | matches Java `read_committed` on mixed commits and aborts |
| 5 | InitProducerId and Produce, no transaction | Java reads the exact bytes we wrote |
| 6 | FindCoordinator, transactions, EndTxn | aborted records never appear; many commits in a row |
| 7 | fencing and `recovery_end` | old writer fails; the two-writer case above passes |
| 8 | three brokers; leader moves, broker killed, replies lost | long seeded run with no loss or repeats |

## 7. Test strategy [J]

1. **Golden bytes.** Encode the same requests with franz-go's `kmsg`. Compare byte for byte.
2. **Properties** (`std.Tape`). Encode then decode gives the same value. Random or damaged
   bytes give a typed error and never a trap. Run with `--fuzz`.
3. **Filter against a simple model.** Generate logs with several producers, commits, aborts and
   open transactions. Cut fetches anywhere. Compare with the obvious slow version.
4. **State machine.** Model the writer with `pkg/verify`. Explore it. Then use `conform` to run
   the real writer against the model.
5. **Simulated network** (`std.sim.SimNet`) with a tiny fake broker. Inject short reads,
   resets, delays and partitions from a seed. Check: nothing confirmed is lost; nothing aborted
   or fenced is visible; nothing is sent after Dead; sequences have no gaps.
6. **Keep the fake honest.** Run the same behaviour tests on the fake and on a real broker.
7. **Compare with established clients.** Java and franz-go read what we write, and we read what
   they write.
8. **`kfake` over real TCP** for injected errors. It supports KIP-890. It finishes most
   transactions at once, so timing tests need the real broker. [S]

## 8. Blood: what it offers

| Need | What is there | Where | Mark |
|---|---|---|---|
| TCP | connect with timeout, send, receive, non-blocking | `std/sys/net.blood` | [S][T] |
| DNS | `std.sys.Dns`, real and in-memory | `std/sys/dns.blood` | [S] |
| Deadlines | `std.sys.Poll` with a clock | `std/sys/poll.blood`, `pkg/redis/transport.blood` | [S] |
| Bytes | big-endian read and write, LEB128 varints | `docs/guide/bytes.md` | [D] |
| CRC32C | `std.hash.crc32c`, uses the CPU instruction on x86-64 | `std/hash.blood` | [S][T] |
| Concurrency | scopes, fork, race, timeouts, channels, cancellation | `docs/guide/concurrency.md` | [D] |
| Deterministic scheduling | `Tasks.Deterministic`; needs `blood test --engine vm` | same | [D] |
| Simulated network | short reads, resets, delay, partitions | `std/sim/net.blood` | [S] |
| Property tests | seeds, shrinking, fuzzing, replay | `docs/guide/testing.md` | [D][T] |
| Model checking | explore, liveness, conformance, linearizability | `pkg/verify/README.md` | [D] |
| FFI | call C, build C sources | `docs/guide/ffi.md` | [D] |
| Packaging | manifest, lock file, git deps by tag or commit, toolchain pin, no registry | `docs/guide/packages.md` | [D] |

Missing or risky:

- Pre-alpha, no backward compatibility before 1.0. Versions 0.0.25 to 0.0.29 came out in five
  days. [D] Both existing clients still pin 0.0.28. [S]
- The ownership checker still accepts some unsafe programs (`.github/SECURITY.md`). [D]
- Overflow and out-of-range access stop the process. Read network bytes with checked calls. [D]
- The default `Map` is not seeded. Use `std.SecureMap` for keys from outside. [D]
- No `dyn`, no associated types (`docs/guide/traps.md`). [D]
- The project does not accept outside pull requests. [D] A compiler bug means waiting.
- An uncaught failure prints little: we saw only `blood failure: std.sys.IoError`. [T]
- Our contracts use protobuf. Blood has `pkg/proto` and a generator, not tested here. [D]

### Toolchain check [T]

- Got release v0.0.29 for Linux x86-64 and its `SHA256SUMS.txt`. The checksum matched. Both
  come from the same release, so this checks the download, not who built it.
- Hello world: `blood 0.0.29`; `check`, `test`, `build` and the 96 KB binary all worked.
- TCP: the first check failed (no `std.sys.Env.args`). The second failed because the socket was
  not closed on every path. The third built, but connected to the wrong port:
  `std.sys.Env.arg(0)` is the first user argument, not the program name. Fixed. Then the client
  sent `ping` to a local listener and got `pong`.
- Also passed: the CRC32C check value, and one property test.
- The source read for this report is newer than that release (commit `de0d384`, 0.0.30).

## 9. Decisions only you can make

1. **Write our own, fork `oneslash`, or skip Blood here?** A fork is likely quicker to a working
   client, but brings much code we do not use, and its transaction path must change. My lean:
   write our own small one, and read theirs.
2. **What uses it first?** My lean: a read-only tool, such as a log checker. It needs only
   slices 1 to 4. Keep Java and franz-go in the real stages until slice 8 passes.
3. **Minimum Kafka.** 4.1 with topic ids in Produce (my lean), or 4.0 with names.
4. **Leader changes.** Retry (my lean), or exit and replay the log. With no snapshots yet, each
   exit is a full replay.
5. **Transaction timeout.** It limits how long a dead writer stalls readers. My lean: 10 s.
6. **Blood upgrades.** My lean: pin one release and upgrade only on purpose.
7. **Where it lives.** In this repo, or as its own public package.

## Not verified

- That no other Blood Kafka client exists. I searched the web, not all of GitHub's code.
- That the two existing clients build and work.
- The proposed versions with real requests from our own code. I checked the broker's ranges.
- The fix for "read to the end". I reproduced the problem, not the recovery steps.
- `pkg/verify`, `SimNet` and `--fuzz` in use. I only read about them.
- Behaviour with three brokers, and what happens to a fetch after a leader change cuts the log.

## Sources (commit studied)

`apache/kafka` 4.4.0 `1156b27` (clients, coordinator, protocol JSON and docs);
`confluentinc/librdkafka` `a0b50d3`; `twmb/franz-go` `b6f40ec`; `influxdata/rskafka` `05b54f7`;
`tychedelia/kafka-protocol-rs` `1313b16`; `tulios/kafkajs` `55b0b41`;
`dpkp/kafka-python` `81b1c79`; `anomalyco/blood` `de0d384`;
`oneslash/blood-kafka` `f4a08b8`; `amumurst/blood-kafka` `5908d2b`.
