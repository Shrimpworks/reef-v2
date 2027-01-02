# The setup for 10,000 orders a second, and a check for it

Measuring with the wrong configuration gives numbers that mislead: the wrong web server, order intake over
Postgres, 64 partitions, a busy machine. [`profiles/class-c-ingestion-10k.env`](profiles/class-c-ingestion-10k.env)
records the configuration v1 reached 10,000 orders a second with. Every setting says why it has its value
(`# why:`), what it would be otherwise (`# default:`), and the `# CONFLICTS` part says where scripts disagree and
which value was chosen. `preflight.mjs` compares what is about to run with that file and refuses on a difference.

What has been measured with the code as it is now, and how to compare two versions, is in
[`docs/throughput.md`](../../docs/throughput.md).

## Run

```bash
set -a; . scripts/bench/profiles/class-c-ingestion-10k.env; set +a
scripts/bench/run-with-preflight.sh c materializer -- node scripts/dev/venue-event-materializer-stress.mjs
```

The check alone:

```bash
node scripts/bench/preflight.mjs --class c --launcher materializer
```

A number for the 10,000 needs 16 processors under Linux and nothing else running. On anything else the run is only
good for comparing one change with another: the check marks it `diagnosticOnly` and `claimable: false`.

Options: `--env-file X` (repeatable; default `.env`, `.env.local` like the dev scripts), `--json`,
`--launcher materializer|nodb|none` (which script will run; `none` = nothing is set for you),
`--target local|dedicated` (`dedicated` also refuses changes that are not committed), `--stamp-dir DIR`.

Exit codes: `0` pass, `1` configuration FAIL, `2` could not check (e.g. Docker daemon down: those checks are an
explicit `SKIPPED`, never a silent pass).

## Reading a failure

```
STATUS  CHECK                  EXPECTED  ACTUAL
FAIL    PLATFORM_HTTP_SERVER   netty     jdk
        why: JDK HttpServer tops out ~6k/s; Netty is the only front door with 10k/s support.
```

`PASS/WARN/FAIL/SKIPPED` per check, with expected vs actual and why it matters. The `source` of the actual value
(process env, env file, `compose default`, `launcher ... (forced|default when unset)`) is in the stamp. Fix the
setting (usually by sourcing the profile), re-run. `WARN` never blocks (advisory knobs, launcher overriding your
`.env`, diagnostic-only host).

What is checked: HTTP server, intake and idempotency stores, log provider, partition count, publish pipeline,
bounded intake/terminal retention, the 1 MiB producer cap without the paired 4 MiB producer + topic settings,
Docker VM size, other running Reef stacks (quiet-host rule), dirty tracked
tree, host class, and Kafka `max.message.bytes` when a broker is reachable (otherwise `SKIPPED`).

## Escape hatch

`BENCH_PREFLIGHT=skip` in front of the command runs without checking. It prints a loud banner before and
after the run, writes `PREFLIGHT SKIPPED` into `preflight.json` and a `PREFLIGHT_SKIPPED.txt` marker next to the
output. Those numbers are invalid for comparison. `BENCH_ALLOW_RUNNING_STACK=1` downgrades the running-stack
failure to a warning (you own the contamination).

## Stamp (`preflight.json`)

Written to the run's output directory: the artifact directory
(`DEV_STRESS_ARTIFACT_DIR`, default `/tmp/reef-venue-event-materializer-stress` or
`reports/bench-preflight/c-<launcher>-<ts>/`, class C), or `--stamp-dir`.

```json
{
  "schema": "reef-bench-preflight-v1",
  "status": "PASS | FAIL | COULD_NOT_CHECK | PREFLIGHT SKIPPED",
  "exitCode": 0,
  "class": "c", "profile": "class-c-ingestion-10k", "launcher": "materializer", "target": "local",
  "timestamp": "...", "git": { "sha": "...", "branch": "...", "dirtyTrackedFiles": 0 },
  "host": { "platform": "darwin", "arch": "arm64", "cpus": 10, "cpuModel": "...", "memGiB": 32 },
  "docker": { "available": true, "ncpu": 10, "memGiB": 15.6, "serverVersion": "...", "operatingSystem": "..." },
  "kafka": { "image": "apache/kafka:4.4.0", "heap": "-Xms1G -Xmx1G" },
  "diagnosticOnly": true, "claimable": false,
  "factsSource": "live | injected (fixture, not a live host)", "composeSource": "...",
  "resolvedSettings": { "env:PLATFORM_HTTP_SERVER": { "expected": "netty", "actual": "netty", "source": "...", "status": "PASS" } },
  "checks": [ { "id": "...", "status": "...", "title": "...", "expected": "...", "actual": "..." } ]
}
```

`claimable` is true only for a live PASS on a non-diagnostic host.

## Tests

```bash
node --test scripts/bench/preflight.test.mjs
```

The tests compare the profile with the `setValue/setDefault` calls of the scripts, so a changed script fails them
until the profile is changed too.
