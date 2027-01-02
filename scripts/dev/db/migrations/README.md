# The database

These files are the only definition of the tables and functions. `node scripts/dev/db/migrate.mjs` applies them to the
results, view and intake databases; the load scripts run it when they start the services. Each database keeps a list of
what it has had in `public.reef_schema_migrations`. The services check at their start that the tables and columns they
use are there.

- **Tables** change through numbered files, `<area>/0002_what_it_does.sql`. Each is applied once, in order. Never edit
  one that others may have applied; add the next number. Two files with one number are refused.
- **Functions** have one file each, `<area>/functions/<name>.sql`, with their trigger if they have one. Edit that file;
  it is applied again when it has changed. Two people who change one function get a conflict in Git, instead of the
  second undoing the first. To change a function's arguments or result, drop the old one in a numbered file, which
  comes first.

The areas are `runtime` (results and order views), `boundary` (intake and risk), `admin` and `auth`.

To see what would be applied, without a database: `node scripts/dev/db/migrate.mjs --dry-run`. To try a change on a
database that is thrown away afterwards: `./tests/database/run.sh`.

## When the order views are wrong

The views are worked out from `canonical_command_outcomes` and can be made again. With the projectors stopped, call
`POST /admin/v1/projections/order-lifecycle/rebuild`, then
`POST /admin/v1/projections/market-data/rebuild?projectionName=...&sourceProjectionName=...`. Both need an admin token
or the session of a trusted operator.
