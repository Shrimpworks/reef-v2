# Step 0: One Trade Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One order goes from intake to settled through real logs, a checker agrees the books are right, and replaying the orders log gives identical records.

**Architecture:** Kotlin intake appends commands to the orders log. A Go matching processor per orders partition writes outcomes and trades in one transaction. A Kotlin post-trade processor per market turns each trade into ledger decisions. A Go checker reads the logs and re-derives the rules on its own. One broker here; three brokers and standbys are step 1.

**Tech stack:** Apache Kafka 4.4.0, Go 1.26 with `franz-go` 1.22.5, Kotlin 2.4.21 on JDK 21 with `kafka-clients` 4.4.0, protobuf, Gradle 8.14, Docker Compose.

**Spec:** [docs/design.md](../design.md)

**v1 source:** [dills122/reef](https://github.com/dills122/reef) at `a093599`, cloned next to this repo as `../reef`.

## Choices this plan makes that the design does not

Check these first.

1. No Postgres or projector yet. The lineage view is a command-line trace read from the logs.
2. No consumer groups. A processor reads assigned partitions, and finds its input position in the source field of its own last output, so output and position commit together.
3. Order ids are unique per member, not across the venue.
4. Every post-trade input gets a ledger record, refusals included.
5. Settlement is tried right after capture, as a second decision.
6. The checker is written in Go and shares only the message types and topology with what it checks.
7. Only submit and cancel. Amending an order waits.
8. The seeded fake log (crashes, delays, unsure commits) waits for step 1, with the kill tests.

## Global Constraints

- Processors are pure: `(state, record) -> (state, records)`. No clock, randomness or outside calls inside them.
- One writer per partition. Transactional id is `reef-<stage>-<partition>`.
- Every consumer uses `read_committed`. Every producer uses `acks=all`.
- A writer calls its producer-id initialisation (fence) **before** it reads its own output.
- After an aborted or unknown commit, the process exits non-zero. It never carries on with its memory.
- Never start from a trimmed log: each input partition starts at offset 0 and its topic has `retention.ms=-1`, `cleanup.policy=delete`.
- No Kafka Streams. No consumer group offsets.
- Money is an exact integer of any size, in nanos of the currency. Quantity is `int64` units. Price is `int64` nanos.
- Securities accounts never go negative. Only `ISSUANCE/<market>` may.
- Ids match `^[A-Za-z0-9_.-]{1,64}$`. `CCP` and `ISSUANCE` are reserved member ids. An account key is `member/account`.
- MIT licence. Copied v1 files keep a one-line note of their origin.

## Review Focus

Failures a person would hit that the design implies and does not spell out. Each is pinned by a test below.

1. Two members use the same order id: both orders must be accepted (Task 3).
2. A member cancels another member's order: rejected, the order stays (Task 3).
3. The old process died inside a transaction: the new one fences it and does not hang or read its records (Task 4).
4. A trade too large for 64 bits of cash settles exactly (Task 5).
5. An operator runs the same funding command twice: money arrives once (Task 5).

## File Structure

```text
contracts/proto/reef/v1/reef.proto     every message, including the topology
contracts/go/                          Go module: reefv1/ (generated, committed), topology/
contracts/kotlin/                      Gradle :contracts (generated at build)
scenarios/topology.json                markets, instruments, members
matching/                              Go: internal/{book,domain,app} from v1, processor, runner, cmd
posttrade/                             Gradle :posttrade: core/ (ledger), wire, runner, control
intake/                                Gradle :intake
check/                                 Go: canon, rules, trace, cmd/reef-check
deploy/compose.yaml, deploy/topics.sh  one broker
scripts/e2e.sh                         the whole step
```

---

### Task 1: Contracts and topology

**Files:**
- Create: `contracts/proto/reef/v1/reef.proto`, `contracts/buf.yaml`, `contracts/buf.gen.yaml`, `contracts/go/go.mod`, `contracts/go/topology/topology.go`, `contracts/kotlin/build.gradle.kts`, `settings.gradle.kts`, `go.work`, `scenarios/topology.json`
- Test: `contracts/go/topology/topology_test.go`

**Interfaces:**
- Produces: Go package `reefv1` (module `github.com/Shrimpworks/reef-v2/contracts/go`), Java package `io.github.shrimpworks.reef.v1`, and `func topology.Load(path string) (*reefv1.Topology, error)`, `func topology.Parse(data []byte) (*reefv1.Topology, error)`, `func topology.MarketOf(t *reefv1.Topology, instrumentID string) (*reefv1.Market, *reefv1.Instrument, bool)`.
- Topics: `reef.orders` and `reef.executions` (`ordersPartitions` partitions), `reef.posttrade` and `reef.ledger` (one per market).

The messages:

```proto
syntax = "proto3";
package reef.v1;
option go_package = "github.com/Shrimpworks/reef-v2/contracts/go/reefv1;reefv1";
option java_multiple_files = true;
option java_package = "io.github.shrimpworks.reef.v1";

message SourcePosition { string topic_id = 1; int32 partition = 2; int64 offset = 3; int32 ordinal = 4; }
message Writer { string id = 1; int64 epoch = 2; int64 sequence = 3; }
message Envelope {
  string record_id = 1; string causation_id = 2; string correlation_id = 3;
  int64 occurred_at_unix_nanos = 4; SourcePosition source = 5; Writer writer = 6; string market_id = 7;
}

enum Side { SIDE_UNSPECIFIED = 0; BUY = 1; SELL = 2; }
message Submit { string order_id = 1; Side side = 2; int64 quantity = 3; int64 limit_price_nanos = 4; string currency = 5; string time_in_force = 6; }
message Cancel { string order_id = 1; string reason = 2; }
message OrderCommand {
  Envelope env = 1; string command_id = 2; string member_id = 3; string account_id = 4; string instrument_id = 5;
  oneof action { Submit submit = 6; Cancel cancel = 7; }
}

enum OutcomeStatus { OUTCOME_UNSPECIFIED = 0; ACCEPTED = 1; REJECTED = 2; DUPLICATE = 3; CONFLICT = 4; }
message Fill { string trade_id = 1; int64 quantity = 2; int64 price_nanos = 3; string resting_order_id = 4; }
message OrderOutcome {
  Envelope env = 1; string command_id = 2; string member_id = 3; string instrument_id = 4; string order_id = 5;
  OutcomeStatus status = 6; string reject_code = 7; string reason = 8; repeated Fill fills = 9; int64 cancelled_quantity = 10;
}

message Trade {
  string trade_id = 1; string instrument_id = 2; string currency = 3; int64 quantity = 4; int64 price_nanos = 5;
  string buyer_member_id = 6; string buyer_account_id = 7; string buy_order_id = 8;
  string seller_member_id = 9; string seller_account_id = 10; string sell_order_id = 11;
}
message Fund { string action_id = 1; string member_id = 2; string account_id = 3; string asset = 4; bytes amount = 5; }
message SettleRetry { string action_id = 1; string trade_id = 2; int32 attempt = 3; }
message PostTradeInput { Envelope env = 1; oneof input { Trade trade = 2; Fund fund = 3; SettleRetry settle_retry = 4; } }

enum Disposition {
  DISPOSITION_UNSPECIFIED = 0; CAPTURED = 1; SETTLED = 2; FUNDED = 3; INSUFFICIENT_CASH = 4; INSUFFICIENT_SHARES = 5;
  HELD = 6; ALREADY_SETTLED = 7; PRIOR_ATTEMPT = 8; UNKNOWN_TRADE = 9; PRIOR_RESULT = 10; ACTION_CONFLICT = 11; INVALID_INPUT = 12;
}
enum ObligationStatus { OBLIGATION_UNSPECIFIED = 0; PENDING = 1; DONE = 2; }
message Leg { string account = 1; string asset = 2; bytes amount = 3; }
message Obligation { string obligation_id = 1; string account = 2; Side side = 3; string instrument_id = 4; int64 quantity = 5; bytes cash = 6; ObligationStatus status = 7; }
message LedgerDecision {
  Envelope env = 1; int64 sequence = 2; string action_id = 3; string input_digest = 4; Disposition disposition = 5;
  repeated Leg legs = 6; repeated Obligation obligations = 7; string state_digest = 8; string prior_checksum = 9;
  string checksum = 10; string trade_id = 11;
}

message Instrument { string id = 1; int32 orders_partition = 2; }
message Market { string id = 1; string currency = 2; int32 post_trade_partition = 3; repeated Instrument instruments = 4; }
message Member { string id = 1; repeated string accounts = 2; }
message Topology { string run_id = 1; int32 orders_partitions = 2; repeated Market markets = 3; repeated Member members = 4; }
```

`amount` and `cash` are two's complement, big-endian, minimal length (Java's `BigInteger.toByteArray()`).

`scenarios/topology.json`:

```json
{"runId": "run-1", "ordersPartitions": 2,
 "markets": [{"id": "M1", "currency": "USD", "postTradePartition": 0,
   "instruments": [{"id": "ACME", "ordersPartition": 0}, {"id": "BOLT", "ordersPartition": 1}]}],
 "members": [{"id": "alpha", "accounts": ["house"]}, {"id": "beta", "accounts": ["house"]}]}
```

- [ ] **Step 1: Write the failing test**

```go
func TestLoadRejectsReservedMemberAndBadPartition(t *testing.T) {
	topo, err := Load("../../../scenarios/topology.json")
	require.NoError(t, err)
	m, i, ok := MarketOf(topo, "BOLT")
	require.True(t, ok)
	require.Equal(t, "M1", m.Id)
	require.EqualValues(t, 1, i.OrdersPartition)
	for _, bad := range []string{
		`{"runId":"r","ordersPartitions":1,"members":[{"id":"CCP","accounts":["a"]}]}`,
		`{"runId":"r","ordersPartitions":1,"markets":[{"id":"M1","currency":"USD","instruments":[{"id":"X","ordersPartition":1}]}]}`,
		`{"runId":"r","ordersPartitions":1,"members":[{"id":"a/b","accounts":["a"]}]}`,
	} {
		_, err := Parse([]byte(bad))
		require.Error(t, err, bad)
	}
}
```

- [ ] **Step 2:** Run `go test ./contracts/go/...`. Expected: FAIL, `Load` undefined.
- [ ] **Step 3:** Write the proto, generate Go with `buf generate` (install `buf` and `protoc-gen-go` with `go install`), and write `Load` and `Parse` using `protojson`. Set up the Gradle `:contracts` project with the protobuf plugin.
- [ ] **Step 4:** Run `go test ./contracts/go/...` and `./gradlew :contracts:build`. Expected: PASS.
- [ ] **Step 5:** Commit `Add message contracts and topology`.

### Task 2: Bring the matching engine across

**Files:**
- Create: `matching/go.mod` (module `github.com/Shrimpworks/reef-v2/matching`), `matching/internal/{book,domain,app}/` copied from `../reef/services/matching-engine/internal/`
- Do not copy: `app/calcify_*.go`, `domain/calcify_lifecycle.go`

**Interfaces:**
- Produces: `app.NewService(...Option)`, `SubmitOrder(domain.SubmitOrder) domain.SubmitOrderResult`, `CancelOrder(domain.CancelOrder) domain.SubmitOrderResult`, `app.WithClock`, `app.WithInstrumentQuoteCurrencies`.

- [ ] **Step 1:** Copy the files with their tests, rewrite the import paths, and remove the `calcifySource*` fields, options and calls from `service.go`.
- [ ] **Step 2:** Run `cd matching && go test ./...`. Expected: FAIL only where code still names a removed Calcify symbol.
- [ ] **Step 3:** Remove those references. Change no matching behaviour.
- [ ] **Step 4:** Run `go test ./...` and `grep -ri calcify matching/`. Expected: all pass, no matches.
- [ ] **Step 5:** Commit `Bring the matching engine over from Reef v1`.

### Task 3: Matching processor

**Files:**
- Create: `matching/internal/processor/processor.go`
- Test: `matching/internal/processor/processor_test.go`

**Interfaces:**
- Consumes: Task 1 messages, Task 2 `app.Service`.
- Produces:

```go
func New(topo *reefv1.Topology, partition int32, epoch int64, sourceTopicID string) *Processor
type Routed struct{ Partition int32; Input *reefv1.PostTradeInput }
type Result struct{ Outcome *reefv1.OrderOutcome; Trades []Routed }
func (p *Processor) Process(offset int64, cmd *reefv1.OrderCommand) Result
```

Fixed values: outcome `record_id` is `out-<partition>-<offset>`; trade `record_id` is `trd-<tradeId>`; writer id is `matching-<partition>`, with a sequence from 1 **per destination partition**; causation is the command's `record_id`; the engine's order id is `<member>/<orderId>`, stripped again in every output; the engine is built with an injected clock that panics and self-trade prevention at its default (`CANCEL_NEWEST`); a command with no time is `REJECTED` with code `MISSING_TIME`. A repeat of `(member, instrument, command_id)` with the same content (envelope ignored) is `DUPLICATE`, with other content `CONFLICT`; neither reaches the engine.

- [ ] **Step 1: Write the failing tests** (helpers `sell`, `buy`, `cancel` build a command for account `house`, instrument `ACME`, currency `USD`, time `1_000`)

```go
func TestCrossingOrdersMakeOneTradeWithBothMembers(t *testing.T) {
	p := New(testTopology(t), 0, 1, "topic-1")
	p.Process(0, sell("beta", "c1", "o1", 100, 10_000_000_000))
	r := p.Process(1, buy("alpha", "c2", "o1", 100, 10_000_000_000)) // same order id as beta's
	require.Equal(t, reefv1.OutcomeStatus_ACCEPTED, r.Outcome.Status)
	require.Len(t, r.Trades, 1)
	tr := r.Trades[0].Input.GetTrade()
	require.Equal(t, []string{"alpha", "beta", "o1", "o1"}, []string{tr.BuyerMemberId, tr.SellerMemberId, tr.BuyOrderId, tr.SellOrderId})
	require.EqualValues(t, 100, tr.Quantity)
	require.EqualValues(t, 1, r.Trades[0].Input.Env.Writer.Sequence)
	require.EqualValues(t, 1, r.Trades[0].Input.Env.Source.Offset)
}

func TestRepeatedCommandIsDuplicateOrConflict(t *testing.T) {
	p := New(testTopology(t), 0, 1, "topic-1")
	p.Process(0, sell("beta", "c1", "o1", 100, 10_000_000_000))
	require.Equal(t, reefv1.OutcomeStatus_DUPLICATE, p.Process(1, sell("beta", "c1", "o1", 100, 10_000_000_000)).Outcome.Status)
	require.Equal(t, reefv1.OutcomeStatus_CONFLICT, p.Process(2, sell("beta", "c1", "o1", 99, 10_000_000_000)).Outcome.Status)
}

func TestAMemberCannotCancelAnothersOrder(t *testing.T) {
	p := New(testTopology(t), 0, 1, "topic-1")
	p.Process(0, sell("beta", "c1", "o2", 100, 10_000_000_000))
	require.Equal(t, reefv1.OutcomeStatus_REJECTED, p.Process(1, cancel("alpha", "c2", "o2")).Outcome.Status)
	require.EqualValues(t, 100, p.Process(2, cancel("beta", "c3", "o2")).Outcome.CancelledQuantity)
}

func TestSameInputGivesTheSameOutput(t *testing.T) // 500 seeded random commands, two processors, proto.Equal on every Result
```

Also `TestCommandWithoutTimeIsRejected` (time `0`, expect `MISSING_TIME`), and `TestGoldenLog`: the commands in `testdata/golden/orders.jsonl` (beta sells 100 ACME, alpha buys 60 then 40) give exactly the records in `testdata/golden/posttrade.jsonl`, compared as messages. Commit both files.

- [ ] **Step 2:** Run `go test ./internal/processor/`. Expected: FAIL, `New` undefined.
- [ ] **Step 3:** Implement `Processor`. Convert `int64` fields to the engine's strings, and nanos to RFC 3339 with nanoseconds in UTC.
- [ ] **Step 4:** Run `go test ./...`. Expected: PASS, and no clock panic.
- [ ] **Step 5:** Commit `Add the matching processor`.

### Task 4: Matching on real logs

**Files:**
- Create: `matching/internal/runner/{runner.go,startup.go}`, `matching/cmd/matching/main.go`, `deploy/compose.yaml`, `deploy/topics.sh`
- Test: `matching/internal/runner/runner_broker_test.go` (build tag `broker`)

**Interfaces:**
- Consumes: `processor.Processor`.
- Produces: `func Run(ctx context.Context, cfg Config) error` with `Config{Brokers []string; Topology *reefv1.Topology; Partition int32; Epoch int64; VerifyOnly bool}`; binary flags `--brokers --topology --partition --verify-only`.

Order of work at start: check topics (policy, retention, log start offset 0); call `client.ProducerID(ctx)`; read own `executions` partition, and own records in `posttrade`, to the end; replay `orders` from 0, comparing each regenerated record with the committed one up to the last committed source offset, and stopping with an error on any difference or if the recorded source `topic_id` is not the current one; then produce, one transaction per polled batch, commit, continue. `VerifyOnly` stops after the comparison.

`deploy/compose.yaml` runs `apache/kafka:4.4.0` with its default single-node settings on `localhost:9092`. `deploy/topics.sh` creates the four topics with `retention.ms=-1`, `cleanup.policy=delete`.

- [ ] **Step 1: Write the failing broker tests**

```go
func TestRefusesATrimmableTopic(t *testing.T)        // reef.orders with retention.ms=1000: Run returns an error containing "retention"
func TestFencesAnOpenTransaction(t *testing.T)       // producer A with id reef-matching-0 writes an outcome and does not commit;
                                                     // Run starts, processes one command within 30s; A's commit returns an error;
                                                     // read_committed shows exactly one outcome
func TestRestartResumesWithoutRepeating(t *testing.T) // 10 commands, stop, 10 more, start: 20 outcomes, offsets 0..19 once each
func TestVerifyOnlyMatchesItsOwnOutput(t *testing.T)  // after the above, VerifyOnly returns nil
```

- [ ] **Step 2:** `docker compose -f deploy/compose.yaml up -d`, then `go test -tags broker ./internal/runner/`. Expected: FAIL.
- [ ] **Step 3:** Implement with `kgo.ConsumePartitions`, `kgo.ManualPartitioner`, `kgo.TransactionalID`, `kgo.FetchIsolationLevel(kgo.ReadCommitted())`, `BeginTransaction`/`EndTransaction`; topic settings and ids through `kadm`.
- [ ] **Step 4:** Run the broker tests, then `kafka-features.sh --bootstrap-server localhost:9092 describe` in the container. Expected: PASS, and `transaction.version` finalized at 2.
- [ ] **Step 5:** Commit `Run matching on Kafka with fenced transactions`.

### Task 5: Ledger core

**Files:**
- Create: `posttrade/build.gradle.kts`, `posttrade/src/main/kotlin/reef/posttrade/core/{Canon,FlatStateTrie,StateCommitment,Model,Ledger}.kt`
- Test: `posttrade/src/test/kotlin/reef/posttrade/core/{CanonTest,LedgerTest,NaiveLedger,LedgerDifferentialTest}.kt`

**Interfaces:**
- Consumes from v1 `calcify/finance/`: `object Canon` (out of `FinanceModel.kt`), `FlatStateTrie.kt` with only its package changed, `StateCommitment.kt` with the new labels below. `CapacityLedger.kt` is the pattern for `decide`/`record`, not a file to copy.
- Produces:

```kotlin
data class LedgerConfig(val marketId: String, val currency: String, val instruments: Set<String>, val accounts: Set<String>) { fun digest(): String }
sealed interface Input { val actionId: String }
data class TradeInput(val tradeId: String, val instrumentId: String, val buyer: String, val seller: String, val quantity: Long, val priceNanos: Long) : Input // actionId = tradeId
data class FundInput(override val actionId: String, val account: String, val asset: String, val amount: BigInteger) : Input
data class SettleInput(override val actionId: String, val tradeId: String, val attempt: Int) : Input
class Ledger(val config: LedgerConfig) {
    fun apply(input: Input): List<Decision>   // a trade: CAPTURED then the settle result; anything else: one
    fun balance(account: String, asset: String): BigInteger
}
```

`Decision` carries the fields of `LedgerDecision` without the envelope, with `Disposition` and `Obligation` as core types.

Fixed values:
- Labels: key `reef-key-v1`, state `reef-ledger-state-v1`, decision `reef-decision-v1`, genesis `reef-genesis-v1`, config `reef-ledger-config-v1`.
- Entity tags: `P` position, `T` trade, `O` obligation, `A` attempt, `K` action. State digest covers sequence and trie root.
- `Canon` gains `amount(BigInteger)`: a 4-byte length, then two's complement bytes.
- Checksum covers, in order: label, prior checksum, sequence, state digest, action id, input digest, disposition name, leg count, then account, asset, amount per leg.
- Config digest covers label, market, currency, then count and sorted values for instruments and for accounts.
- Novation: obligations `<tradeId>/buy` (buyer) and `<tradeId>/sell` (seller), both against `CCP/<market>`.
- Settlement is one decision of 8 legs: cash buyer to CCP to seller, shares seller to CCP to buyer. Cash short is checked first.
- The first settle attempt's action id is `<tradeId>/settle/1`.
- `HELD`: unknown account or instrument, buyer equals seller, quantity or price not positive.
- `INVALID_INPUT`: funding an unknown account or asset, amount not positive, attempt below 1.

- [ ] **Step 1: Write the failing tests** (`usd(n)` is `n` dollars in nanos; `funded()` gives alpha `usd(2000)` and beta 100 ACME)

```kotlin
@Test fun amountsEncodeAsTwosComplement() {
    val cases = mapOf(0L to "0000000100", -1L to "00000001ff", 128L to "000000020080", -128L to "0000000180", 255L to "0000000200ff")
    for ((n, hex) in cases) assertEquals(hex, Canon.bytes { amount(BigInteger.valueOf(n)) }.toHexString())
}
@Test fun aTradeIsNovatedAndSettled() {
    val l = funded()
    val d = l.apply(trade("t1", buyer = "alpha/house", seller = "beta/house", qty = 100, price = usd(10)))
    assertEquals(listOf(CAPTURED, SETTLED), d.map { it.disposition })
    assertEquals(usd(1000).toBigInteger(), l.balance("alpha/house", "USD"))
    assertEquals(usd(1000).toBigInteger(), l.balance("beta/house", "USD"))
    assertEquals(BigInteger.valueOf(100), l.balance("alpha/house", "ACME"))
    assertEquals(ZERO, l.balance("CCP/M1", "USD")); assertEquals(ZERO, l.balance("CCP/M1", "ACME"))
}
@Test fun aShortfallIsRecordedAndARetrySettles()
// unfunded buyer: [CAPTURED, INSUFFICIENT_CASH], balances unchanged, both obligations PENDING;
// fund, then SettleInput("r1","t1",2) -> SETTLED; SettleInput("r2","t1",3) -> ALREADY_SETTLED
@Test fun theSameFundingTwiceArrivesOnce()
// FundInput("f1", "alpha/house", "USD", 5) twice: FUNDED then PRIOR_RESULT, balance 5; "f1" with 6: ACTION_CONFLICT, balance 5
@Test fun aTradeLargerThanSixtyFourBitsSettlesExactly()
// qty 10_000_000_000 at price 10_000_000_000 = 10^20: fund alpha 10^20 and beta 10^10 ACME; SETTLED; alpha USD is 0
@Test fun aBadTradeIsHeldAndTheNextOneStillBooks()
// unknown account: [HELD]; buyer == seller: [HELD]; the following good trade: [CAPTURED, SETTLED]
```

`LedgerDifferentialTest`: for seeds 1 to 20, 2,000 random inputs; after each, `Ledger` and `NaiveLedger` (plain maps, whole-state checks, no code shared with `Ledger`) agree on disposition and balances, legs sum to zero per asset, no account other than `ISSUANCE/M1` is negative, and a second `Ledger` fed the same inputs has equal checksum and state digest.

- [ ] **Step 2:** Run `./gradlew :posttrade:test`. Expected: FAIL to compile.
- [ ] **Step 3:** Implement. All checks run before anything is written, so a decision happens whole or not at all.
- [ ] **Step 4:** Run `./gradlew :posttrade:test`. Expected: PASS.
- [ ] **Step 5:** Commit `Add the ledger core, reshaped from Calcify`.

### Task 6: Post-trade processor, runner and control

**Files:**
- Create: `posttrade/src/main/kotlin/reef/posttrade/{Processor,Wire,Runner,Control,Main}.kt`
- Test: `posttrade/src/test/kotlin/reef/posttrade/{ProcessorTest,RunnerBrokerTest}.kt`

**Interfaces:**
- Consumes: `Ledger`, the Task 1 messages.
- Produces: `class Processor(topology: Topology, marketId: String, epoch: Long, sourceTopicId: String) { fun process(offset: Long, input: PostTradeInput): List<LedgerDecision> }`; `class GapException`; commands `run --partition N [--verify-only]`, `fund --market --member --account --asset --amount --action-id`, `retry --market --trade --attempt --action-id`.

Fixed values: a sequence at or below the writer's last one yields nothing; an older epoch yields nothing and logs an error; a sequence above last + 1 throws `GapException`, and the runner exits. Decision `record_id` is `dec-<market>-<sequence>`; `source.ordinal` is 0 for the first decision of an input, 1 for the second; time and correlation are copied from the input. `fund` and `retry` use writer id `control-<partition>` and the same transactional id, read the log for their last sequence after fencing, and write one record. The runner starts and recovers in the same order as Task 4.

- [ ] **Step 1: Write the failing tests**

```kotlin
@Test fun repeatsAreDroppedAndGapsStop() {
    val p = processor()
    assertEquals(1, p.process(0, fundRecord(writer = "control-0", seq = 1)).size)
    assertEquals(0, p.process(1, fundRecord(writer = "control-0", seq = 1)).size)
    assertFailsWith<GapException> { p.process(2, fundRecord(writer = "control-0", seq = 3)) }
}
@Test fun anOlderEpochIsRefused()     // epoch 2 seq 1, then epoch 1 seq 2: nothing
@Test fun aTradeGivesTwoDecisionsWithOrdinals()  // ordinals 0 and 1, sequences consecutive
@Test fun theGoldenLogGivesTheGoldenChecksum()
// fund as in Task 5, then matching's testdata/golden/posttrade.jsonl: the last checksum equals posttrade/src/test/resources/golden-checksum.txt
```

Broker tests: `restartResumesWithoutRepeating` and `verifyOnlyMatches`, as in Task 4 on `reef.ledger`.

- [ ] **Step 2:** Run `./gradlew :posttrade:test`. Expected: FAIL.
- [ ] **Step 3:** Implement with `KafkaConsumer.assign`, `KafkaProducer` (`transactional.id`, `initTransactions` before reading), and `read_committed`. Read to the end by comparing `position` with `endOffsets`, because offsets have gaps.
- [ ] **Step 4:** Run `./gradlew :posttrade:test` with the broker up. Expected: PASS.
- [ ] **Step 5:** Commit `Run post-trade on Kafka and add funding`.

### Task 7: Intake

**Files:**
- Create: `intake/build.gradle.kts`, `intake/src/main/kotlin/reef/intake/{Validate,Server,Main}.kt`
- Test: `intake/src/test/kotlin/reef/intake/{ValidateTest,ServerTest}.kt`

**Interfaces:**
- Produces: `POST /v1/commands` on port 8080 (JDK `HttpServer`), body an `OrderCommand` in protobuf JSON without `env`; `202 {"recordId": ...}` after the broker confirms, `400 {"code": ...}` with nothing appended, `503` if the append failed or is unknown.
- `fun validate(t: Topology, c: OrderCommand): String?` returning an error code or null.

Fixed values: codes `UNKNOWN_MEMBER`, `ACCOUNT_NOT_OWNED`, `UNKNOWN_INSTRUMENT`, `BAD_ID`, `BAD_QUANTITY`, `BAD_PRICE`, `WRONG_CURRENCY`, `MISSING_ACTION`, checked in that order where they apply. Intake sets `record_id` (random UUID), `correlation_id` (the client's, else the record id), `market_id` and the time; it replaces any `env` the client sent. Partition is the instrument's `ordersPartition`. Idempotent producer, no transaction.

- [ ] **Step 1: Write the failing tests:** one case per code, each asserting the code; `aClientEnvelopeIsReplaced` (client sends time 1, stored time is the injected clock's); `aBadCommandAppendsNothing`; `aFailedAppendReturns503`.
- [ ] **Step 2:** Run `./gradlew :intake:test`. Expected: FAIL.
- [ ] **Step 3:** Implement. The clock and the producer are constructor arguments.
- [ ] **Step 4:** Run `./gradlew :intake:test`. Expected: PASS.
- [ ] **Step 5:** Commit `Add intake with permission and data checks`.

### Task 8: Checker and trace

**Files:**
- Create: `check/go.mod`, `check/internal/{canon,rules,trace,load}/`, `check/cmd/reef-check/main.go`
- Test: `check/internal/canon/canon_test.go`, `check/internal/rules/rules_test.go`

**Interfaces:**
- Consumes: Task 1 messages and `topology` only. Nothing from `matching/` or `posttrade/`.
- Produces: `reef-check verify --brokers --topology` (exit 0 clean, 1 with one line per violation, 2 cannot read); `reef-check trace --trade ID | --order member/orderId`.

Rules, each a function returning violations:
1. Every orders offset has exactly one outcome.
2. Every fill has one trade record; every trade record has a `CAPTURED`, `HELD` or `PRIOR_RESULT` decision.
3. Decision sequences run 1, 2, 3; each checksum recomputes from the fields, starting at genesis.
4. Replaying legs: each asset sums to zero; only `ISSUANCE/<market>` is negative; `CCP/<market>` is zero after every decision.
5. For every instrument, pending buy obligations equal pending sell obligations in quantity and cash.

- [ ] **Step 1: Write the failing tests:** `canon_test.go` uses the five amount cases from Task 5; `rules_test.go` builds a clean set of logs by hand and asserts no violations, then breaks one thing per test (`TestMissingOutcome`, `TestTradeWithoutDecision`, `TestEditedLegBreaksTheChain`, `TestNegativeSecurities`, `TestUnbalancedLegs`, `TestOneSidedObligation`) and asserts that rule's violation.
- [ ] **Step 2:** Run `cd check && go test ./...`. Expected: FAIL.
- [ ] **Step 3:** Implement. Re-derive the encoding from the fixed values in Task 5 without reading the Kotlin. The trace prints one line per record in causation order, with legs.
- [ ] **Step 4:** Run `go test ./...`. Expected: PASS.
- [ ] **Step 5:** Commit `Add an independent checker and a trace command`.

### Task 9: End to end and CI

**Files:**
- Create: `scripts/e2e.sh`, `.github/workflows/ci.yml`
- Modify: `README.md` (how to run), `docs/design.md` (status line)

**Interfaces:**
- Consumes: every binary above.

`scripts/e2e.sh`: start the broker (keeping any data it has) and create missing topics; start two matching partitions, one post-trade and intake; fund alpha with `2000000000000` USD (action `f1`) and beta with `100` ACME (action `f2`); post beta's sell then alpha's buy of 100 ACME at `10000000000`, both with order id `o1`; wait for a `SETTLED` decision (fail after 60 s); run `reef-check verify` and `reef-check trace --order alpha/o1`; restart nothing, and run both matching partitions and post-trade with `--verify-only`; stop everything it started.

- [ ] **Step 1:** Write the script, ending with `echo "step 0 done"`.
- [ ] **Step 2:** Run it from a clean broker. Expected: exit 0, last line `step 0 done`, and a trace showing command, outcome, trade, `CAPTURED` and `SETTLED` with 8 legs.
- [ ] **Step 3:** Run it a second time without removing the broker's data. Expected: exit 0, no second settlement, `PRIOR_RESULT` for both funding commands.
- [ ] **Step 4:** Add the workflow: Go tests, Gradle tests, broker tests and `scripts/e2e.sh`, on push.
- [ ] **Step 5:** Commit `Run one trade end to end in CI`.
