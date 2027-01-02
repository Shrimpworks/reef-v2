# Reef v2 design

**Second draft, updated 1 January 2027. The three open decisions are settled. Intake, the log and matching are
v1's, carried over and running; the rest is design.**

Reef is a simulator of an institutional trading venue and its post-trade, run across several
machines. You can follow one trade through it, watch it under load, and kill a machine without
losing anything.

It is not a bot game, a production system or an ultra-low-latency engine.

This draft follows the [Calcify review](calcify-review.md): it reuses Calcify's rules and ledger
core, and replaces its pipeline and deployment.

## Done means

A visitor can:

1. Follow one order from intake to settled, seeing every step and why it happened.
2. Watch the same thing while the system is under load.
3. Kill a machine during the run, after which a checker finds nothing lost, duplicated or unbalanced.

## Rules

- **The log is the truth.** Databases are views that can be rebuilt from it.
- **One writer per partition.** Everything that changes its state arrives on one ordered input.
- **Processors are pure.** `(state, record) -> (state, records)`. No clock, randomness or outside
  calls. Time and ids come from the record.
- **One envelope everywhere**, with trace fields and venue-assigned time, on every record.
- **Never drop an executed trade.** One that cannot be booked is held aside and shown.
- **One path.** When a new one lands, the old one is deleted in the same change.
- **A checker proves it.** A claim without a run is not a result.

## Shape

```text
 clients, scenario driver
          |
      [intake]             stateless; checks, then appends
          |  orders log        split by instrument
      [matching]           Go; one writer per partition
          |  executions log    split by instrument (every order outcome)
          |  post-trade log    one partition per market (trades and control records)
      [post-trade]         Kotlin; one writer per market, with a hot standby
          |                capture, novation, netting, settlement, ledger
          |  ledger log        one partition per market
     [projector] reads the logs -> Postgres -> API, web viewer

 [control]  writes funding, cut-offs and default records into the post-trade log
 [checker]  reads the logs and says whether the books are right
```

| Stage | Language | Split by | Holds |
|---|---|---|---|
| Intake | Kotlin | nothing (run several) | recent idempotency keys |
| Matching | Go | instrument | order books, command ids already seen |
| Post-trade | Kotlin | market | positions, obligations, ledger |
| Control | Kotlin | one writer per market | cycle schedule |
| Projector | Kotlin | log partition | how far it has read |

Matching writes each trade, with both members on it, into the market's post-trade log in the same
transaction as its other output. No later stage has to look anything up.

Retries are caught by matching, because it is the single writer for that instrument and its memory
of command ids, the last million per partition, is rebuilt by replay. A retry changes nothing and is
reported as an outcome of its own (`DUPLICATE_COMMAND`); the first outcome stays the command's. Intake
catches most retries before that, and there an id reused for something else is refused on the spot.

Each partition decides alone, from its own part of the log, because that part is all there is to rebuild
it from. So an order id counts once for each run **in each partition**: a second order with the id of an
earlier one is refused there, and in another partition it is another order. The partition is therefore part
of what tells orders apart in the views. Clients should use an id once per run.

Instruments and markets are mapped to partitions by an **explicit table**, not a hash, so a busy one
can be moved to its own.

## How it is distributed

### Two splits

Matching is split by **instrument**, because an order book is one thing. Post-trade is split by
**market**. Each market has its own clearing house, cash and books, as separate real clearing houses
do. More markets can go on more machines, and no transaction crosses markets.

### Why not split inside a market

The first draft split post-trade by clearing member and said no coordination was needed between
shards. That was wrong. A clearing house cannot pay out what it has not received. If a member on one
shard sells to a member on another, the securities arrive on one shard and the cash on the other. So
every netting cycle needs all shards to report before any of them pays out.

That can be built, but it is the most design and the most risk, and I found no published clearing
design that does it. Add it only if a load test shows one owner per market is not enough.

What one owner can do: in Calcify's own short synthetic runs, one ledger lane managed about 3,500
trades a second on an older Xeon and about 10,000 on a newer EPYC. Not re-run.

### Machines failing

- **Log:** Apache Kafka 4, three brokers, three copies, two must confirm.
- **Why not Redpanda,** as in v1: Kafka 4 changed the transaction protocol to close a flaw, and
  Redpanda has not adopted the server side of that change. It says it is not susceptible; I could not
  confirm that either way. Code speaks only the Kafka API, so this can be reversed.
- **What that costs:** by default Kafka confirms a record before forcing it to disk and relies on the
  copies. Losing one machine is safe. Losing power to all three at once can lose confirmed records.
  The local setup has one broker and no copies: a Kafka crash loses nothing, a power cut can.
- **What the swap has not bought yet:** the newer transaction protocol needs a client that speaks it, and
  the Go library matching uses (sarama) does not. Sent the same four late writes and commits, Kafka 4.4
  and Redpanda 26.2 gave the same answers: two refused, two let in. Closing that takes another Go library.
- **Known gap, from v1:** when the broker dies, matching stops and stays stopped after the broker is back,
  until someone restarts it. Orders are still accepted and wait in the log. Same on Redpanda.
- **Do not rest on the transaction alone.** Each output carries its source position, a per-writer
  sequence number and the writer's epoch. A reader drops repeats, refuses an older epoch and stops on
  a gap. The epoch comes from whatever picks the primary, not from Kafka's producer epoch, which can
  go up at every commit.
- **Standby:** each partition has a primary and a hot standby that reads the same input and builds
  the same state without writing. After every decision the two can compare state fingerprints.
- **Takeover:** one authority picks the primary. The new one fences the old, then takes the log's
  high watermark and reads committed records up to it (a committed reader's own "end" can stop short
  while another writer has a transaction open). It applies up to the last committed input position,
  then writes. The standby keeps any output past that position. A
  restarted old primary must not claim the partition again by itself.
- **Unsure outcome:** after an aborted or unknown commit, throw away memory and rebuild.
- **Cold start:** replay from the log. Snapshots come when runs get long enough to need them.
- **Fail closed:** never start from a log that has been cut short. Record topic identities, keep
  logs without limit, and check these settings at start-up.
- **No Kafka Streams.** Plain consumers and transactional producers around a pure core.

### Order, time and duplicates

- Each stage commits its output and input position in one Kafka transaction.
- A netting cycle closes on a **record in the post-trade log**, never on a clock.
- Replaying a recorded orders log with the same code gives the same records downstream. Running a
  scenario live twice does not, because arrival times differ.

## Post-trade

- **Novation:** the clearing house turns one trade into two obligations, buyer with the clearing
  house and clearing house with seller.
- **First, gross settlement:** trade by trade, cash and securities move together or not at all. A
  shortfall is recorded, and retried as a numbered attempt.
- **Then netting:** each cycle nets every member's obligations, collects what members owe, and pays
  out. Buyers get securities as sellers deliver them. A short delivery is a partial one, and the rest
  carries forward as a fail, as
  [the US netting system does](https://www.sec.gov/files/rules/sro/nscc/2018/34-84256-ex5.pdf).
- **A member who cannot pay:** its side is held, and others are paid from a modelled cash reserve.
- **Securities accounts never go negative.**
- **Money** is an exact integer, wider than v1's 64 bits.

## Following a trade

Every record carries its own id, the id of what caused it, a correlation id, and the input position
it came from. The projector builds a lineage table from that, and stores every cash and securities
movement with its time. This is a graph and not a single trace, because netting turns many trades
into one obligation. OpenTelemetry can be added later for timing.

## Proving it works

| Layer | What it does |
|---|---|
| Processor tests | Property tests on the pure core, plus a naive second ledger to compare with |
| Fake log | Duplicates, delays, crashes, unsure commits and restarts, from a seed |
| Golden logs | Same input gives the same output hash, in Go and Kotlin |
| Real stack | Kill a broker machine and a process under load, then run the checker |

The real-stack test starts at build step 1 and runs in CI in a small form.

The checker requires:

- cash and securities are conserved, and no securities account is negative
- for every instrument, what the clearing house owes equals what it is owed
- every accepted command has one outcome, and every trade has two sides
- primary and standby agree after every decision
- a rebuild on another machine gives the same books

## Build order

Bring v1's working parts over as they are, put tests round each, then prune. Nothing is rewritten
unless it has to be, and no cut ships if it costs [throughput](throughput.md). Modules talk only
through a written contract, so any one can be replaced.

| Step | Builds | State |
|---|---|---|
| Matching | v1's engine and contract, with model-based and fuzz tests, called directly and through the log | Done |
| Intake and the log | v1's streaming intake and its Kafka-protocol log, with black-box tests any intake must pass | Done |
| Prune | Calcify, the unused run modes, the bot code, v1's settlement code, NATS, the old worker and the old migrations are out | Done |
| Checks on the fast path | Roles, and whether the participant, account and instrument exist | Done |
| Kafka 4 | Apache Kafka in place of v1's Redpanda; same protocol | Done, one broker |
| Post-trade | Calcify's ledger core as its own module, then netting, fails and a checker | |
| Kill it | Three brokers, standby, takeover | |
| Visitor | Follow a trade, watch load, kill button | |

Intake can also call matching directly over gRPC. That path makes the same checks and answers with the
result, but is slower, and a matching restart loses its books. The fast path answers once the log has
the command, and matching rebuilds its books from the log.

Later, one at a time: allocation and affirmation, pre-trade credit, margin and default, settlement
calendars, splitting inside a market.

## Running it

- **Day to day:** Docker Compose on one machine.
- **Multi-machine runs:** short-lived cloud servers with local disks.
- **Public demo:** "kill a machine" is only literal with three.

Prices are unchecked search results: five small Hetzner servers under 1 euro an hour, three small
ones about 27 euros a month.

## Repo layout

```text
contracts/   protobuf: the only thing the languages share
services/    v1's layout, kept so its scripts work unchanged
  platform-runtime/   Kotlin: intake
  matching-engine/    Go
  simulator/          Go: traffic
scripts/     migrations, load runs, benchmark checks
packages/    scenario definitions
tests/       black-box tests across services

still to come:
posttrade/   Kotlin: ledger core, post-trade processor, control, projector
check/       the checker, written apart from what it checks
deploy/      compose, multi-machine scripts
web/         the viewer
docs/
```

## Decided

Accepted on 31 December 2026.

1. **One post-trade owner per market.** Replaces both member shards and Calcify's instrument lanes.
   The cost: a member in two markets holds cash in each, as with two real clearing houses.
2. **Apache Kafka 4 instead of Redpanda,** giving up the Redpanda setup from v1.
3. **No 10,000 trades a second goal.** Measure and publish instead.

## My calls, change any

- Go for matching and Kotlin for the rest, because both halves already work.
- Lift Calcify's ledger core, including its per-decision state fingerprint. The first draft dropped
  the fingerprint; it is worth its cost, because it lets primary, standby and checker compare exactly.
- Partial delivery with carried fails, not all-or-nothing, so one short member does not freeze a
  market.
- Capture, novation, netting and settlement first; allocation and affirmation later.
- Postgres only for views.
- MIT licence, as v1.

## Risks and unknowns

- **Nothing after the trade has run,** and no source validates this combination. The parts are established; the whole
  is our design.
- **One market is one thread** in post-trade, and one busy instrument is one thread in matching.
- **The fingerprint** took about 40% of ledger CPU and 350 bytes of memory a trade in Calcify.
- **The Go client** (`franz-go`) supports the newer protocol, but fixed a serious bug in it in 1.21.6.
  Pin a current version and test unsure commits.
- **Standbys** double processor memory and CPU.
- **Two languages** means no single simulator of the whole pipeline; golden logs cover the seam.
- **Restart time:** v1's engine rebuilds its books from the start of the log. Long runs need its
  snapshot code wired in.

## Sources

Read during the 31 December check. Notes: [distributed](notes/evidence-distributed.md),
[clearing](notes/evidence-clearing.md).

- [The LMAX architecture](https://martinfowler.com/articles/lmax.html): single writer, replay,
  standby
- [Principles for financial market infrastructures](https://www.bis.org/publications/cpmi-paper/d101a.pdf):
  clearing houses and novation
- [Delivery versus payment](https://www.bis.org/publications/delivery-versus-payment-securities-settlement-systems.pdf):
  gross and net settlement
- [NSCC netting procedure](https://www.sec.gov/files/rules/sro/nscc/2018/34-84256-ex5.pdf), an older
  filing of the rules; the current rulebook was not read
- [KIP-890](https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense)
  and [Jepsen on the transaction protocol](https://jepsen.io/analyses/bufstream-0.1.0)
- [Redpanda's Kafka compatibility](https://docs.redpanda.com/streaming/current/develop/kafka-clients/)
- [Kafka disk flush settings](https://kafka.apache.org/43/operations/hardware-and-os/)
