#!/usr/bin/env bash
# Start the engine and the intake service, run the black-box tests, stop both.
#
#   (cd services/platform-runtime && ./gradlew installDist)
#   ./tests/blackbox/run.sh
#
# To test another intake service, set INTAKE_CMD to the command that starts it.
# It must listen on port 8080 and reach the engine at localhost:$PROXY_PORT,
# where the tests put a proxy they can break. ENGINE_CMD does the same for the engine,
# which is built from source without it.
set -euo pipefail
cd "$(dirname "$0")/../.."

INTAKE_CMD="${INTAKE_CMD:-services/platform-runtime/build/install/platform-runtime/bin/platform-runtime}"
command -v "${INTAKE_CMD%% *}" >/dev/null || { echo "no $INTAKE_CMD; build it with ./gradlew installDist" >&2; exit 1; }
# One process with everything in memory, and the engine called directly.
export RUNTIME_PERSISTENCE="${RUNTIME_PERSISTENCE:-inmemory}"
export EXTERNAL_API_COMMAND_CAPTURE_MODE="${EXTERNAL_API_COMMAND_CAPTURE_MODE:-inmemory}"
export PLATFORM_LEGACY_MUTATION_ROUTES_ENABLED="${PLATFORM_LEGACY_MUTATION_ROUTES_ENABLED:-true}"
export ENGINE_PORT="${ENGINE_PORT:-9081}" PROXY_PORT="${PROXY_PORT:-9082}"
# Anything already listening would be tested in place of the service under test.
if curl -s -o /dev/null http://localhost:8080/health; then
  echo "something is already serving on port 8080" >&2
  exit 1
fi
logs="$(mktemp -d)"
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT

if [ -z "${ENGINE_CMD:-}" ]; then
  ENGINE_CMD="$logs/engine"
  (cd services/matching-engine && go build -o "$ENGINE_CMD" ./cmd/matching-engine)
fi
MATCHING_ENGINE_ENABLE_GRPC=1 MATCHING_ENGINE_GRPC_ADDR=":$ENGINE_PORT" MATCHING_ENGINE_ADDR="${ENGINE_HTTP_ADDR:-:9083}" $ENGINE_CMD >"$logs/engine.log" 2>&1 &
pids+=($!)

MATCHING_ENGINE_GRPC_TARGET="localhost:$PROXY_PORT" $INTAKE_CMD >"$logs/intake.log" 2>&1 &
pids+=($!)

for _ in $(seq 60); do
  curl -sf -o /dev/null http://localhost:8080/health && break
  sleep 1
done
curl -sf -o /dev/null http://localhost:8080/health || { echo "intake did not start; see $logs/intake.log"; tail -20 "$logs/intake.log"; exit 1; }

echo "logs in $logs"
node --test --test-concurrency=1 "$@" "${TEST_FILE:-tests/blackbox/intake.test.mjs}" || {
  status=$?
  tail -n 20 "$logs/engine.log" "$logs/intake.log"
  exit "$status"
}
