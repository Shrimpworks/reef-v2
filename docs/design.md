# Reef v2 design

**Draft for review, 31 December 2026. Nothing is built.**

Reef is a simulator of an institutional trading venue and its post-trade, run across several
machines. You can follow one trade through it, watch it under load, and kill a machine without
losing anything.

It is not a bot game, a production system or an ultra-low-latency engine.

## Done means

A visitor can:

1. Follow one order from intake to settled, seeing every step and why it happened.
2. Watch the same thing while the system is under load.
3. Kill a machine during the run, after which a checker finds nothing lost, duplicated or unbalanced.

## Rules

- **The log is the truth.** Databases are views that can be rebuilt from it.
- **One writer per partition.** Everything that changes its state arrives on one ordered input.
- **Processors are pure.** `(state, record) -> (state, records)`. No clock, randomness or outside
  calls. Time and ids come from the record; intake stamps arrival time and nothing after it reads a
  clock.
- **One envelope everywhere**, with trace fields and venue-assigned time, on every record.
- **One path.** When a new one lands, the old one is deleted in the same change.
- **A checker proves it.** A claim without a run is not a result.

## Shape

```text
 clients, scenario driver
          |
      [intake]                 stateless; checks, then appends
          |  orders log        split by instrument
      [matching]               Go; one writer per partition
          |  executions log    split by instrument
    [trade processing]         capture, then novation
          |  clearing log      ONE ordered partition (trades and control records)
   +------+------+
 [member     [member     ...   netting, settlement, ledger
  shard 1]    shard 2]         each reads everything, applies only its own members
   +------+------+
          |  ledger log        split by shard
     [projector] reads every log -> Postgres -> API, web viewer

 [ccp control] writes cut-offs, funding and default records into the clearing log
 [checker]     reads the logs and says whether the books are right
```

| Stage | Language | Split by | Holds |
|---|---|---|---|
| Intake | Kotlin | nothing (run several) | no lasting state |
| Matching | Go | instrument | order books, command ids already seen |
| Trade processing | Kotlin | instrument | trades waiting on a step |
| Member shard | Kotlin | clearing member | positions, obligations, ledger |
| CCP control | Kotlin | one writer | cycle and default state |
| Projector | Kotlin | log partition | how far it has read |

Instruments and members are mapped to partitions and shards by an **explicit table**, not a hash,
so a busy instrument or a large member can be moved to its own.

Retries are caught by matching, because it is the single writer for that instrument and its memory
of command ids is rebuilt by replay. v1's fastest path remembered them in intake, for about ten
seconds at full rate, and forgot them on restart. Two things change: a command id is unique per
member per instrument, and a retry that reuses an id with different content is reported as an
outcome, not refused on the spot as v1's API promised.

## How it is distributed

### Two splits, not one

Matching is split by **instrument**, because an order book is one thing. Post-trade is split by
**clearing member**, because money and securities belong to members.

v1 split post-trade by instrument too, and gave each partition its own cash. That left a member who
was rich overall but short in one partition, with no built way to move money across.

### Why splitting by member works

A clearing house (CCP) replaces one trade between two parties with two obligations: buyer with the
CCP, and CCP with seller. This is called novation. Each obligation touches **one member**, so its
cash and securities sit in one shard and settle there. No transaction spans shards on the normal
path.

The one thing all shards must agree on is that the trade exists and when. One record in the
clearing log says both.

I found no public statement that a real CCP shards this way. It is our design, built on how
novation works.

### Where it breaks

| Case | Why one shard is not enough | Handling |
|---|---|---|
| A seller fails to deliver | What the CCP can pass on is shared across all buyers | CCP control allocates; shards report in and are told out |
| A member cannot pay | A net cycle involves every member | The CCP settles the others and holds the failed member's side |
| Default, default fund | Needs a view of everyone at one point | A step-by-step process over the same log position |
| Member-to-member transfers | No CCP in the middle | Reserve, then post or cancel, as records |
| The CCP's own books | It is on every trade | A CCP sub-account per shard; they must sum to zero at any log position |

Each is a multi-step flow and not a distributed transaction. Each is also something a simulator is
worth showing.

### Machines failing

- **Log:** Redpanda through the Kafka API only. Three brokers, three copies, two must confirm.
  Consensus stays inside the broker.
- **Processors:** each partition has a primary and a **hot standby** that reads the same input and
  builds the same state without writing. To take over, fence the old writer, finish reading, start
  writing. Manual first, automatic later.
- **Bonus:** primary and standby compare state hashes, so hidden nondeterminism shows up early.
- **Cold start:** replay from the log. Snapshots (state, input position, version, checksum) come
  when runs get long enough to need them.

No Kafka Streams. v1's finance service assumes it is the only process, and reading the code, a
second copy would fight the first for the projections.

### Order, time and duplicates

- Each stage commits its output and input position in one Kafka transaction.
- Output ids come from the input (`partition, offset, ordinal`), so a duplicate can be recognised
  without trusting the transaction.
- A netting cycle closes on a **record in the clearing log**, never on a clock, so every shard
  agrees which trades are in it.
- Replaying a recorded orders log with the same code gives the same records downstream. Running a
  scenario live twice does not, because arrival times differ.

## Following a trade

Every record carries its own id, the id of what caused it, a correlation id, and the input position
it came from. The projector builds a lineage table from that. This is a graph and not a single
trace, because netting turns many trades into one obligation.

OpenTelemetry can be added later for timing. v1 had it configured but emitted no spans, and dropped
trace fields at the engine's published results.

## Proving it works

| Layer | What it does |
|---|---|
| Processor tests | Property tests on the pure core |
| Fake log | Duplicates, delays, crashes and restarts, from a seed |
| Golden logs | Same input gives the same output hash, in Go and Kotlin |
| Real stack | Kill containers, break the network, then run the checker |

The checker requires:

- cash and securities are conserved
- the CCP sums to zero for every instrument
- every accepted command has one outcome, and every trade has two sides
- rebuilt state equals live state
- **one member shard and four give the same final books** for the same input

## Build order

Each step ends in something you can watch.

| Step | Builds | Done when |
|---|---|---|
| 0. One trade | Envelope, intake, matching, novation, one shard, a plain lineage view | Replaying the orders log gives identical records |
| 1. Real post-trade | Netting cycles, settlement, fails and repair | The checker passes a day that includes a fail |
| 2. Split | Several matching partitions and member shards | One shard and four agree |
| 3. Machines | Three hosts, standbys | Any one machine can be killed mid-run |
| 4. Speed | Measure disks, then tune | 10,000 trades a second for 15 minutes on named hardware |
| 5. Visitor | Follow a trade, watch load, kill button | The three "done means" points |

Later, one at a time: allocation and affirmation, pre-trade credit, margin and default, settlement
calendars.

## Running it

- **Day to day:** Docker Compose on one machine, every partition in few processes.
- **Multi-machine runs:** short-lived cloud servers with local disks. Search results put five small
  Hetzner servers at under 1 euro an hour; not checked against the price page.
- **Public demo:** one box (roughly 37 to 59 euros a month) or three small ones (about 27). Same
  caveat. "Kill a machine" is only literal with three.

## Repo layout

```text
contracts/   protobuf: the only thing the languages share
matching/    Go
intake/      Kotlin
posttrade/   Kotlin: trade processing, member shards, CCP control, projector
scenarios/   traffic and market scripts
check/       the checker, written apart from what it checks
deploy/      compose, multi-machine scripts
web/         the viewer
docs/
```

## Decisions for you

1. **Split post-trade by clearing member, with a CCP.** This replaces Calcify's instrument lanes.
   Recommended.
2. **Start with the short chain** (capture, novation, netting, settlement) and add allocation and
   affirmation later. Recommended.
3. **Keep 10,000 trades a second** as step 4's target, and do not chase it before then. It was v1's
   goal; change it if a different number teaches better.

## My calls, change any

- Go for matching and Kotlin for the rest, because both halves already work.
- Drop v1's per-decision state commitment at first; compare periodic state hashes instead. It took a
  large share of the ledger's time.
- Postgres only for views.
- MIT licence, as v1.

## Risks and unknowns

- **One clearing-log partition** should carry about 3 MB/s at full rate (estimate, 300-byte
  records). Not load-tested.
- **Disk sync speed** limited v1's runs on rented hosts. More machines spread it but do not remove
  it. Measure disks before picking hosts.
- **A very busy instrument** is still one thread. More machines do not help.
- **Standbys** double processor memory and CPU.
- **Two languages** means no single simulator of the whole pipeline; golden logs cover the seam.
- **Restart time:** v1's engine rebuilds its books from the start of the log. Long runs need its
  snapshot code wired in.

## Sources

Found by search and mostly not read in full; check before quoting.

- [The LMAX architecture](https://www.martinfowler.com/articles/lmax.html): single-writer processors and replay
- [Jane Street, How to Build an Exchange](https://www.janestreet.com/tech-talks/building-an-exchange/): standby follows the primary
- [CPMI glossary](https://www.bis.org/cpmi/glossary.pdf): novation and netting
- [NSCC netting](https://www.dtcc.com/clearing-and-settlement-services/equities-clearing-services/cns) and [allocation procedure](https://www.sec.gov/files/rules/sro/nscc/2025/34-102077-ex5.pdf)
- [Life beyond distributed transactions](https://queue.acm.org/detail.cfm?id=3025012)
- [Redpanda producer durability](https://docs.redpanda.com/current/develop/produce-data/configure-producers/)
- [Fencing tokens](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)
