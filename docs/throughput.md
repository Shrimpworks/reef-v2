# Throughput of intake and matching

What is counted: an order command accepted over HTTP, written to the log, matched, and its result
stored in Postgres. All three counts must agree. Order views and post-trade are not included.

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

The same change touches the projector, which these runs leave out. One projector with batches of 500
puts about 1,165 results a second into the order views before and 1,350 after (three runs each, within
3% of each other). Views therefore fall behind while orders arrive faster than that.

These are for comparing two versions on one machine. They are not a claim about capacity.

## Run it

Needs Docker, Go and Node.

```bash
DEV_COMPOSE_PROFILES=redpanda,venue-event-materializer DEV_STRESS_RATES=7500,10000 DEV_STRESS_DURATION=30s DEV_STRESS_SWEEP_WORKERS=256 node scripts/dev/venue-event-materializer-stress.mjs
```

The figures above used images built beforehand (`DEV_COMPOSE_BUILD=0`, with
`REEF_PLATFORM_RUNTIME_IMAGE` and `REEF_MATCHING_ENGINE_IMAGE` naming them) and empty databases each
time.

## Rule

A change to this path, including a deletion, is compared with the version before it, at least three
runs each, alternating. A drop beyond the spread does not ship.
