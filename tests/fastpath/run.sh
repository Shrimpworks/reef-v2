#!/usr/bin/env bash
# Send orders the way they really go: HTTP, Kafka, matching, Postgres, the order views.
# The test starts the real programs itself, because it also kills them.
#
#   (cd services/platform-runtime && ./gradlew installDist)
#   ./tests/fastpath/run.sh
#
# Needs Docker, Go, JDK 21 and Node. Nothing is left behind, and the development stack is not touched.
set -euo pipefail
cd "$(dirname "$0")/../.."

runtime=services/platform-runtime/build/install/platform-runtime/bin/platform-runtime
[ -x "$runtime" ] || { echo "no $runtime; build it with ./gradlew installDist" >&2; exit 1; }
. tests/lib/throwaway.sh

export WORK="$(mktemp -d)" DATABASE="reef-fastpath-db-$$" KAFKA="reef-fastpath-kafka-$$"
trap 'docker rm -fv "$DATABASE" "$KAFKA" >/dev/null 2>&1 || true' EXIT
trap 'exit 130' INT TERM

(cd services/matching-engine && go build -o "$WORK/engine" ./cmd/matching-engine)
export ENGINE_CMD="$WORK/engine" RUNTIME_CMD="$PWD/$runtime"

# The same Kafka with the same settings as in compose.local.yml, on a port of its own.
export KAFKA_PORT="$(free_port)" DATABASE_PORT="$(free_port)"
kafka="$(REEF_KAFKA_HOST_PORT="$KAFKA_PORT" docker compose -f compose.base.yml -f compose.local.yml --profile kafka config --format json kafka)"
node -p 'Object.entries(JSON.parse(process.argv[1]).services.kafka.environment).map((e) => e.join("=")).join("\n")' "$kafka" >"$WORK/kafka.env"
docker run -d --name "$KAFKA" --hostname kafka -p "127.0.0.1:$KAFKA_PORT:9094" --env-file "$WORK/kafka.env" \
  "$(node -p 'JSON.parse(process.argv[1]).services.kafka.image' "$kafka")" >/dev/null
start_database "$DATABASE" "$DATABASE_PORT"
for _ in $(seq 60); do docker exec "$KAFKA" nc -z localhost 9094 && break; sleep 0.5; done

echo "logs in $WORK"
node --test --test-concurrency=1 "$@" tests/fastpath/fastpath.test.mjs || {
  status=$?
  tail -n 15 "$WORK"/*.log
  exit "$status"
}
