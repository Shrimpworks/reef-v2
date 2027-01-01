#!/usr/bin/env bash
# Start the engine and an intake service, run the black-box tests, stop both.
#
#   INTAKE_CMD=/path/to/intake/bin/intake ./tests/blackbox/run.sh
#
# The intake command listens on port 8080 and reaches the engine at
# localhost:$PROXY_PORT, where the tests put a proxy they can break.
set -euo pipefail
cd "$(dirname "$0")/../.."

: "${INTAKE_CMD:?set INTAKE_CMD to the command that starts an intake service}"
export ENGINE_PORT="${ENGINE_PORT:-9081}" PROXY_PORT="${PROXY_PORT:-9082}"
# Anything already listening would be tested in place of the service under test.
if curl -s -o /dev/null http://localhost:8080/health; then
  echo "something is already serving on port 8080" >&2
  exit 1
fi
logs="$(mktemp -d)"
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT

(cd engine && go build -o "$logs/engine" ./cmd/engine)
MATCHING_ENGINE_GRPC_ADDR=":$ENGINE_PORT" "$logs/engine" >"$logs/engine.log" 2>&1 &
pids+=($!)

MATCHING_ENGINE_GRPC_TARGET="localhost:$PROXY_PORT" $INTAKE_CMD >"$logs/intake.log" 2>&1 &
pids+=($!)

for _ in $(seq 60); do
  curl -sf -o /dev/null http://localhost:8080/health && break
  sleep 1
done
curl -sf -o /dev/null http://localhost:8080/health || { echo "intake did not start; see $logs/intake.log"; tail -20 "$logs/intake.log"; exit 1; }

echo "logs in $logs"
node --test --test-concurrency=1 "$@" "${TEST_FILE:-tests/blackbox/intake.test.mjs}"
