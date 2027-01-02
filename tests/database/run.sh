#!/usr/bin/env bash
# Run every platform-runtime test, the database ones included, against a throwaway Postgres.
#
#   ./tests/database/run.sh
#   ./tests/database/run.sh --tests '*OrderViewsTest'
#
# Needs Docker, Go, JDK 21 and Node. Arguments go to Gradle. Nothing is left behind,
# and the development databases are not touched.
set -euo pipefail
cd "$(dirname "$0")/../.."

. tests/lib/throwaway.sh

# One test kills this container and starts it again. It asks for this name, and the port must survive the restart.
database="reef-f02-crash-$$" engine="" work="$(mktemp -d)"
cleanup() {
  [ -z "$engine" ] || kill "$engine" 2>/dev/null || true
  docker rm -fv "$database" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

port="$(free_port)"
start_database "$database" "$port"

(cd services/matching-engine && go build -o "$work/engine" ./cmd/matching-engine)
engine_port="$(free_port)"
MATCHING_ENGINE_ENABLE_GRPC=1 MATCHING_ENGINE_GRPC_ADDR="127.0.0.1:$engine_port" MATCHING_ENGINE_ADDR="127.0.0.1:$(free_port)" "$work/engine" >"$work/engine.log" 2>&1 &
engine=$!

export RUNTIME_POSTGRES_JDBC_URL_TEST="jdbc:postgresql://127.0.0.1:$port/reef"
export RUNTIME_POSTGRES_USER_TEST=reef RUNTIME_POSTGRES_PASSWORD_TEST=reef
export MATCHING_ENGINE_GRPC_TARGET_TEST="127.0.0.1:$engine_port"
export REEF_F02_CRASH_TEST_CONTAINER="$database" REEF_F02_CRASH_TEST_PORT="$port"

echo "running the tests"
results=services/platform-runtime/build/test-results/test
rm -rf "$results" # or a build that fails would show the last run's
status=0
# --rerun: Gradle does not see that there is a database now, and would repeat its last answer.
(cd services/platform-runtime && ./gradlew test --rerun "$@") || status=$?

# Everything is here, so a skipped test is a hole in this script.
node tests/database/summary.mjs "$results" || status=1
exit "$status"
