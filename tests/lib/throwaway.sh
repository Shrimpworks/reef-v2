# Sourced by the test runners: containers that exist for one test run. The caller removes them.
docker info >/dev/null 2>&1 || { echo "Docker is not running; these tests need it" >&2; exit 1; }

free_port() { node -e 'const s = require("net").createServer().listen(0, "127.0.0.1", () => { console.log(s.address().port); s.close() })'; }

# start_database <container> <port>: a Postgres with every migration applied. Run it from the repository's root.
start_database() {
  docker run -d --name "$1" -p "127.0.0.1:$2:5432" \
    -e POSTGRES_USER=reef -e POSTGRES_PASSWORD=reef -e POSTGRES_DB=reef \
    postgres:16-alpine -c max_connections=200 >/dev/null
  # Over TCP: while the image sets itself up, its server answers on the socket only.
  for _ in $(seq 60); do docker exec "$1" pg_isready -q -h 127.0.0.1 -U reef && break; sleep 0.5; done

  echo "applying the migrations"
  {
    cat scripts/dev/db/init/*.sql
    # Each in its own connection and transaction, as migrate.mjs does it.
    node --input-type=module -e '
      import { discoverMigrations, validateMigrationOrder } from "./scripts/dev/db/migrate.mjs";
      const migrations = await discoverMigrations();
      validateMigrationOrder(migrations);
      for (const { sql } of migrations) console.log(`\n\\connect\nBEGIN;\n${sql}\nCOMMIT;`);'
  } | docker exec -i -e PGOPTIONS="-c client_min_messages=warning" "$1" psql -U reef -d reef -X -q -v ON_ERROR_STOP=1 >/dev/null
}
