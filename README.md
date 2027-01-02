# Reef v2

A simulator of an institutional trading venue and its post-trade, run across several machines. Follow
one trade through it, watch it under load, and kill a machine without losing anything.

**Status: intake and matching are v1's own, carried over, fixed and tested. Everything after the trade is design.**

| Folder | What it is |
|---|---|
| [`contracts/`](contracts/README.md) | The messages and rules intake and matching share |
| [`services/platform-runtime/`](services/platform-runtime/README.md) | Intake: checks commands and publishes them, in Kotlin |
| [`services/matching-engine/`](services/matching-engine/README.md) | Matching, in Go |
| `services/simulator/` | Traffic for tests and load runs, in Go |
| `tests/blackbox/` | HTTP tests any intake must pass |
| `tests/fastpath/` | The whole fast path with its real programs, which are killed on the way |
| `scripts/` | The [database](scripts/dev/db/migrations/README.md), load runs and benchmark checks |

The fast path is HTTP, then Apache Kafka 4, then matching reading from Kafka. See
[throughput](docs/throughput.md) for what it does and how to measure it.

## Run the tests

GitHub runs all of these on every push, along with the simulator's and the scripts' own tests:
[latest runs](https://github.com/Shrimpworks/reef-v2/actions/workflows/tests.yml). It also builds
the Docker images and tests those.

Needs Go 1.26, JDK 21 and Node.

```bash
(cd services/matching-engine && go test ./...)
```

That skips the matching tests that need Kafka. To run those too (needs Docker):

```bash
docker compose -f compose.base.yml -f compose.local.yml up -d --wait kafka
```

```bash
(cd services/matching-engine && REEF_KAFKA_INTEGRATION_BOOTSTRAP=localhost:9092 go test ./internal/streamdirect)
```

```bash
(cd services/platform-runtime && ./gradlew installDist test)
```

Both services together, with the link between them broken on purpose in one test (run the line above
first):

```bash
./tests/blackbox/run.sh
```

The whole fast path: orders go in over HTTP and through Kafka, matching and Postgres to the order views,
while Kafka and every program on the way are killed and started again (needs Docker, takes one to two
minutes):

```bash
./tests/fastpath/run.sh
```

The `gradlew` line above skips the tests that need a database. This runs them all, against a
Postgres it starts and throws away (needs Docker too, takes about a minute):

```bash
./tests/database/run.sh
```

- [Design](docs/design.md)
- [Review of v1's post-trade design](docs/calcify-review.md)
- [What comes over from Reef v1](docs/port-map.md)

Reef is a learning project. It is not a real venue and handles no real money.
