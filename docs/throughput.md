# Throughput of intake and matching

What is counted: an order command accepted over HTTP, written to the log, matched, and its result
stored in Postgres. All three counts must agree. Order views and post-trade are not included.

**The orders a second on this page are orders accepted.** At full load storing is slower, falls behind, and
catches up after the last order. Four of the runs below, 30 seconds of load each on the 4-CPU machine:

| Accepted a second | Last result stored after the last order | So stored a second |
|---|---|---|
| 8,234 | 8.6 s | about 6,400 |
| 7,931 | 7.9 s | about 6,300 |
| 5,312 | 5.1 s | about 4,500 |
| 3,762 | 1.5 s | about 3,600 |

At worst a result waited 15.9 seconds to be stored. Under a load that never stops, the log would grow until
orders come in no faster than results are stored.

## Results

**v1, on a 16-CPU server:** 9,999 a second for 5 minutes, twice, with nothing lost (v1's runs C5 and
H1, in its `THROUGHPUT_BASELINES.md`). That has **not** been repeated for v2.

**v2 against v1, on a 4-CPU, 15 GB cloud container** (1 January 2027). The load generator, broker and
databases share those four CPUs, so the limit here is the machine. Six fresh runs, alternating, 10,000 a
second offered for 30 seconds after a 30 second warm-up, 256 workers:

| | Run 1 | Run 2 | Run 3 | Average |
|---|---|---|---|---|
| v1, unchanged | 6,665 | 6,961 | 7,134 | 6,920 |
| v2, Calcify removed and bugs fixed | 7,176 | 7,039 | 6,975 | 7,063 |

The gap is inside the spread between runs, so read it as no change. Every run matched and stored the
same number of commands, with no failures. The slowest 1% took 102 to 110 ms.

**Removing the unused run modes** (same machine, same method, later the same day):

| | Run 1 | Run 2 | Run 3 | Average |
|---|---|---|---|---|
| Before | 7,132 | 6,011 | 6,546 | 6,563 |
| After | 7,140 | 6,290 | 7,199 | 6,876 |

Again inside the spread, so no change. Nothing failed or went missing. The slowest 1% took 98 to 118 ms
before and 100 to 112 ms after.

**Refusing orders the engine would misread** (same machine, same method, same day):

| | Run 1 | Run 2 | Run 3 | Average |
|---|---|---|---|---|
| Before | 6,443 | 7,256 | 7,271 | 6,990 |
| After | 7,791 | 7,838 | 7,769 | 7,799 |

No slower. The change only adds a few checks per order, so it does not explain the higher figures; do
not read them as a speed-up. Nothing failed or went missing.

**Storing repeated commands** (same machine, same method, same day):

| | Run 1 | Run 2 | Run 3 | Average |
|---|---|---|---|---|
| Before | 7,713 | 6,664 | 7,400 | 7,259 |
| After | 6,758 | 7,309 | 8,080 | 7,382 |

Inside the spread, so no change. Nothing failed or went missing. The extra work only happens in a batch
that holds a repeat, and these runs hold none.

**Naming the run and the new terms in cancel and change results** (same machine, same method):

| | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 | Run 6 | Average |
|---|---|---|---|---|---|---|---|
| Before | 7,864 | 8,234 | 7,635 | 7,334 | 7,931 | 7,767 | 7,794 |
| After | 7,927 | 7,691 | 7,228 | 7,423 | 7,712 | 7,750 | 7,622 |

Three runs each left room for doubt, so there are six, half of them with the order swapped. The
averages are 2% apart, inside the spread. The engine alone (`BenchmarkLaneProcessOnce`, median of
five) does 31,993 order pairs a second before and 32,219 after. Nothing failed or went missing.

**Checking roles and reference data on the fast path** (same method, later the same day). The machine had
become slower: this morning's version, run again as it was, reached 4,288 where it had reached 7,228. So
compare these only with each other. The order was before, after, after, before, before, after.

| | Run 1 | Run 2 | Run 3 | Average |
|---|---|---|---|---|
| Before, roles and accounts in memory | 4,096 | 3,572 | 4,050 | 3,906 |
| After, roles and accounts in memory | 3,872 | 3,817 | 3,877 | 3,855 |
| Before, roles and accounts in Postgres | 4,463 | 4,526 | 3,700 | 4,230 |
| After, roles and accounts in Postgres | 4,655 | 3,988 | 3,798 | 4,147 |

The averages are 1% and 2% apart, inside the spread, so no change. Nothing failed or went missing. In memory
is how the other runs here work; Postgres is the default in normal use. Inside intake alone, one order takes
63 to 68 microseconds of processor time after and 67 to 72 before (four runs each, at the same moment). The
new checks cost a little, and no longer looking at the currency twice saves it again. What was looked up is
remembered for a second, so the cost grows with the number of traders, not orders; these runs have five.

**Removing the bot code** (same method, later the same day; compare only within the table):

| | Run 1 | Run 2 | Run 3 | Average |
|---|---|---|---|---|
| Before | 5,124 | 4,965 | 4,945 | 5,012 |
| After | 5,312 | 4,780 | 5,109 | 5,067 |

Inside the spread, so no change. Nothing failed or went missing. Inside intake alone, one order takes 51 to
58 microseconds of processor time after and 53 to 60 before (four runs each, with the same orders).

**Apache Kafka 4.4 in place of Redpanda** (same machine, a slower day). Separate runs could not settle
this: the machine's own speed moved more than the difference, and the same Redpanda setup gave 4,394 and
2,630 in one afternoon. So both stacks ran at once and the load switched between them, 20 seconds at a
time in mixed order, 8 turns each, after two minutes of warm-up each:

| | Orders a second | Lowest to highest | Slowest 1% | Broker processor time per order |
|---|---|---|---|---|
| Redpanda, every write forced to disk (as before) | 3,053 | 2,505 to 3,348 | 242 ms | 169 µs |
| Redpanda, not forced | 3,102 | 2,585 to 3,513 | 247 ms | 150 µs |
| Kafka, not forced | 3,181 | 2,601 to 3,773 | 246 ms | 152 µs |

No slower. All 844,080 orders accepted on Kafka and all 1,359,523 on Redpanda were stored, once each.
Two things to know:

- **Kafka starts slow.** It is Java and compiles itself while it runs, so for the first minute or two it
  uses up to three times the processor time. A short run from cold makes it look slower than it is.
- **Forced disk writes are off.** v1 forced them for its benchmark topics only. On Kafka that costs about
  a third of the throughput (2,231 a second against 3,735 in neighbouring runs), and its design relies on
  copies instead. See [what that costs](design.md#machines-failing).

Killing the broker and then matching in the middle of a load: 52,970 orders accepted, all stored, none
twice. Nothing was accepted for 19 seconds on Kafka and 7 on Redpanda; with one broker, Kafka waits for the
dead one's registration to run out before it takes the new one.

**Keeping orders safe, and safe defaults** (the changes after the switch to Kafka, same evening; compare only
within a pair). Again with both versions up at once and the load switching between them, in mixed order:

| | Orders a second | Lowest to highest | Slowest 1% | Processor time per order |
|---|---|---|---|---|
| Before both | 2,763 | 2,382 to 3,164 | 277 ms | 949 µs, whole system |
| Repeats, full databases, size limits and clear answers | 2,945 | 2,727 to 3,300 | 237 ms | 871 µs |
| | | | | |
| The same, intake only | 3,186 | 2,936 to 3,513 | 205 ms | 317 µs, intake |
| Safe defaults, intake only | 3,238 | 2,796 to 3,736 | 197 ms | 305 µs |

The first pair had 8 turns of 20 seconds each on two full stacks; the second 6 turns of 15 seconds each on two
intakes that share one stack. All inside the spread, so no change. Every order offered was accepted.

**Squashing the migrations and no longer filling two columns** (2 January 2027; both versions up at once, 5 turns
of 20 seconds each in mixed order):

| | Accepted a second | Lowest to highest | Stored when sending stopped | Last result stored after | So stored a second |
|---|---|---|---|---|---|
| Before | 6,126 | 5,894 to 6,299 | 63% | 5.2 s | 4,831 |
| After | 5,872 | 5,662 to 6,039 | 77% | 2.9 s | 5,101 |

Results are stored faster: the slowest turn after stored more a second than the fastest before, and Postgres needs
12 to 14% less processor time per order. On this machine intake pays for that, because both share the same four
processors: it lets in 4% fewer while more is being stored. Two sets of 6 turns each showed the same 4 to 5%. With
storing switched off, intake lets in as many as before (7,763 against 7,916, 4 turns each, inside the spread).

**One table of routes for both web servers** (same day). Two intakes on one stack, storing switched off, 8 turns of
15 seconds each in mixed order:

| | Orders a second | Lowest to highest | Slowest 1% | Processor time per order |
|---|---|---|---|---|
| Before | 7,514 | 7,008 to 7,853 | 90 ms | 162 µs, intake |
| After | 7,583 | 7,315 to 7,949 | 86 ms | 158 µs |

Inside the spread, so no change. Every order offered in these runs was accepted.

These are for comparing two versions on one machine. They are not a claim about capacity.

## Order views

The runs above leave the order views off. With them on, the whole stack on the same 4-CPU machine, one
view updater for all 16 partitions, 20 seconds of 1,000 orders a second to warm up and then 20 seconds
of 3,000:

| | Run 1 | Run 2 | Run 3 |
|---|---|---|---|
| Before: views complete after the last order | 49 s | 41 s | 49 s |
| After | 18 s | 18 s | 18 s |
| Before: orders a second let in | 2,991 | 2,998 | 2,998 |
| After | 2,997 | 2,998 | 2,997 |

Offered 10,000 a second instead, intake takes all it can get and the views fall behind in both versions.
Orders a second let in, alternating: 4,129, 4,060 and 3,923 before; 4,726, 4,022 and 4,251 after. So the
change costs intake nothing. Having the views on does: the runs without them reach over 7,000, because
everything shares the same four processors.

What changed, both in the database:

- **The state of an order** (`runtime_project_order_lifecycle_state`). The fills and events of a whole batch were added up again for every
  order in it. The orders stayed locked meanwhile, so whoever wanted to add results for them waited.
- **Taking the next batch** (`runtime_project_canonical_command_outcomes`) when views and results share one database. Every waiting result was
  read to take the first few, so it got slower the further the views were behind: with 120,000 waiting,
  a batch of 500 took about 410 ms. It now takes 130 ms, as it does with 3,000 waiting.

Without the rest of the stack, 88,638 results of a real run go into the views at:

| | Before | After |
|---|---|---|
| One updater, two runs each | 1,490 to 1,770 a second | 2,060 to 2,220 |
| Four updaters, three runs each | 2,930 to 5,590 | 6,320 to 6,550 |

An earlier version of this page gave 1,350 for one updater. That was measured with views and results in
one database, which is not how the stack is set up by default.

**More updaters** keep up better but need processors of their own. With the 16 partitions split over
the four updaters (`STREAM_ACK_PROJECTOR_0_PARTITIONS=0,1,2,3` and so on) the views were complete 2
seconds after the last order, but in two of three runs only about 2,400 orders a second came in instead
of 3,000. So on a machine this small the split stays off. With the usual 64 partitions all four have
work already.

## Run it

Needs Docker, Go and Node.

```bash
DEV_COMPOSE_PROFILES=venue-event-materializer DEV_STRESS_RATES=7500,10000 DEV_STRESS_DURATION=30s DEV_STRESS_SWEEP_WORKERS=256 node scripts/dev/venue-event-materializer-stress.mjs
```

For the order views add `STREAM_ACK_PROJECTOR_ENABLED=true` and `ORDER_LIFECYCLE_PROJECTOR_ENABLED=true`.
The runs above also set both updaters' batch size to 1000 and their poll time to 10 ms.

The figures above used images built beforehand (`DEV_COMPOSE_BUILD=0`, with
`REEF_PLATFORM_RUNTIME_IMAGE` and `REEF_MATCHING_ENGINE_IMAGE` naming them) and empty databases each
time.

## Rule

A change to this path, including a deletion, is compared with the version before it, at least three
runs each, alternating. A drop beyond the spread does not ship.
