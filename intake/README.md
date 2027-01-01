# Intake

Takes order commands over HTTP, checks them, records them, and sends them to the engine over the
[contract](../contracts/README.md). It shares no code with the engine.

```bash
./gradlew installDist test
INTAKE_SETUP_ROUTES_ENABLED=true ./build/install/intake/bin/intake
```

Needs JDK 21.

| Setting | Default | |
|---|---|---|
| `INTAKE_BIND`, `INTAKE_PORT` | `127.0.0.1`, `8080` | |
| `INTAKE_DATA_DIR` | `intake-data` | the two journals |
| `MATCHING_ENGINE_GRPC_TARGET` | `localhost:9081` | |
| `ENGINE_DEADLINE_MS` | `2000` | |
| `INTAKE_SETUP_ROUTES_ENABLED` | `false` | reference data routes, from this machine only |

## HTTP

- `POST /api/v1/orders/{submit,cancel,modify}`, with `X-Client-Id` and `Idempotency-Key` headers.
- `POST /reference/{instruments,participants,accounts}`, `POST /auth/{roles,actor-roles}`.
- `GET /health`.

## Rules

- A command is on disk before it is sent to the engine.
- `503 OUTCOME_UNKNOWN` means the command may or may not have run. Send it again. Intake does not
  resend on its own.
- Once a command has an answer, every repeat gets that answer, across restarts.
- A `commandId` used again for anything different, including another actor, gets `409`.

## Not yet

- No authentication: `X-Client-Id` and `actorId` are whatever the caller says.
- Nothing ties an actor to a participant, so any trader can act for any participant.
- New commands are written to disk one at a time, which caps throughput.
- The journals grow forever and are read whole at start.

`../tests/blackbox/` runs against any service that offers these routes.
