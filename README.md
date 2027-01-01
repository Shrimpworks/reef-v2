# Reef v2

A simulator of an institutional trading venue and its post-trade, run across several machines. Follow
one trade through it, watch it under load, and kill a machine without losing anything.

**Status: intake and matching run and are tested. Everything after the trade is design.**

| Module | What it is |
|---|---|
| [`contracts/`](contracts/README.md) | The messages and rules intake and matching share |
| `engine/` | Matching, in Go |
| [`intake/`](intake/README.md) | Checks, records and forwards commands, in Kotlin |
| `tests/blackbox/` | HTTP tests any intake must pass |

## Run the tests

Needs Go 1.26, JDK 21 and Node.

```bash
(cd engine && go test ./...)
```

```bash
(cd intake && ./gradlew installDist test)
```

Both services together, with the link between them broken on purpose in one test:

```bash
INTAKE_CMD="env INTAKE_SETUP_ROUTES_ENABLED=true INTAKE_DATA_DIR=$(mktemp -d) $PWD/intake/build/install/intake/bin/intake" ./tests/blackbox/run.sh
```

- [Design](docs/design.md)
- [Review of v1's post-trade design](docs/calcify-review.md)
- [What comes over from Reef v1](docs/port-map.md)

Reef is a learning project. It is not a real venue and handles no real money.
