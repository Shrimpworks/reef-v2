import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { buildApplySql, discoverMigrations, planMigrations, validateMigrationOrder } from "./migrate.mjs";

const once = (id, checksum = "a") => ({ id, domain: id.split("/")[0], filename: id.split("/")[1], checksum });
const repeatable = (id, checksum = "a") => ({ ...once(id, checksum), repeatable: true });
const actions = (migrations, applied) =>
  planMigrations(migrations, new Map(Object.entries(applied))).map(({ action }) => action);

test("the numbered files of every domain come first, then the functions", async (t) => {
  const root = await mkdtemp(path.join(tmpdir(), "reef-migrations-"));
  t.after(() => rm(root, { recursive: true }));
  for (const file of [
    "boundary/0001_tables.sql",
    "runtime/0002_more.sql",
    "runtime/0001_tables.sql",
    "runtime/functions/b.sql",
    "runtime/functions/a.sql",
  ]) {
    await mkdir(path.dirname(path.join(root, file)), { recursive: true });
    await writeFile(path.join(root, file), `-- ${file}`);
  }

  const migrations = await discoverMigrations(root);

  assert.deepEqual(
    migrations.map(({ id }) => id),
    [
      "runtime/0001_tables.sql",
      "runtime/0002_more.sql",
      "boundary/0001_tables.sql",
      "runtime/functions/a.sql",
      "runtime/functions/b.sql",
    ],
  );
  assert.equal(migrations[0].sql, "-- runtime/0001_tables.sql");

  await writeFile(path.join(root, "runtime/tables.sql"), "");
  await assert.rejects(discoverMigrations(root), /no number: runtime\/tables\.sql/);
});

test("two migrations with one number are refused", () => {
  validateMigrationOrder([once("runtime/0001_a.sql"), once("boundary/0001_a.sql"), once("runtime/0002_a.sql")]);
  assert.throws(
    () => validateMigrationOrder([once("runtime/0002_mine.sql"), once("runtime/0002_yours.sql")]),
    /two migrations have one number: runtime\/0002_mine\.sql and runtime\/0002_yours\.sql/,
  );
});

test("a numbered file is applied once, a function again when its file changes", () => {
  const migrations = [once("runtime/0001_a.sql"), once("runtime/0002_b.sql"), repeatable("runtime/functions/f.sql", "new")];

  assert.deepEqual(actions(migrations, {}), ["apply", "apply", "apply"]);
  assert.deepEqual(actions(migrations, { "runtime/0001_a.sql": "a", "runtime/functions/f.sql": "old" }), [
    "skip",
    "apply",
    "apply again",
  ]);
  assert.deepEqual(
    actions(migrations, { "runtime/0001_a.sql": "a", "runtime/0002_b.sql": "a", "runtime/functions/f.sql": "new" }),
    ["skip", "skip", "skip"],
  );
});

test("a numbered file that changed after it was applied is refused", () => {
  assert.throws(() => actions([once("runtime/0001_a.sql", "b")], { "runtime/0001_a.sql": "a" }), /add a new migration/);
});

test("a database made by another version is refused, one that lost a function is not", () => {
  const migrations = [once("runtime/0001_tables.sql")];
  assert.throws(() => actions(migrations, { "runtime/0001_runtime_init.sql": "a" }), /made by another version/);
  assert.deepEqual(actions(migrations, { "runtime/functions/gone.sql": "a" }), ["apply"]);
});

test("a migration and its note in the ledger are one transaction", () => {
  const sql = buildApplySql({ ...once("runtime/0001_it's.sql"), sql: "SELECT 1;" });
  assert.match(sql, /^BEGIN;\nSELECT 1;\n[^]*'runtime\/0001_it''s\.sql'[^]*ON CONFLICT[^]*COMMIT;$/);
});

test("every function file is named after the one function it defines, and can be applied again", async () => {
  const migrations = await discoverMigrations();
  validateMigrationOrder(migrations);
  for (const { id, domain, filename, sql } of migrations.filter((migration) => migration.repeatable)) {
    const name = `${domain}.${path.basename(filename, ".sql")}`;
    const defined = [...sql.matchAll(/^CREATE OR REPLACE FUNCTION ([\w.]+)\(/gm)].map(([, found]) => found);
    assert.deepEqual([...new Set(defined)], [name], id);
    assert.doesNotMatch(sql, /^CREATE (?!OR REPLACE )/m, id);
  }
});
