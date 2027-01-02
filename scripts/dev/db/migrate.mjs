import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { readdir, readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { env, loadDotEnv } from "../lib/dev-utils.mjs";
import { composeArgs } from "../lib/compose-utils.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, "../../..");
const defaultMigrationsRoot = path.join(repoRoot, "scripts/dev/db/migrations");
const domainOrder = ["runtime", "auth", "admin", "boundary"];

/**
 * Every migration, in the order they are applied: first the numbered files of each domain, each once; then the
 * functions, one file each, applied again whenever the file has changed.
 */
export async function discoverMigrations(migrationsRoot = defaultMigrationsRoot) {
  const numbered = [];
  const functions = [];
  for (const domain of domainOrder) {
    for (const filename of await sqlFiles(path.join(migrationsRoot, domain))) {
      if (!/^\d{4}_/.test(filename)) throw new Error(`no number: ${domain}/${filename}`);
      numbered.push(await readMigration(migrationsRoot, domain, filename));
    }
    for (const filename of await sqlFiles(path.join(migrationsRoot, domain, "functions"))) {
      functions.push({ ...(await readMigration(migrationsRoot, domain, `functions/${filename}`)), repeatable: true });
    }
  }
  return [...numbered, ...functions];
}

async function sqlFiles(directory) {
  try {
    return (await readdir(directory)).filter((name) => name.endsWith(".sql")).sort();
  } catch (error) {
    if (error?.code === "ENOENT") return [];
    throw error;
  }
}

async function readMigration(migrationsRoot, domain, filename) {
  const sql = await readFile(path.join(migrationsRoot, domain, filename), "utf8");
  return { domain, filename, id: `${domain}/${filename}`, checksum: sha256(sql), sql };
}

/** Two people who add a migration at the same time pick the same number. Git sees no conflict, so this has to. */
export function validateMigrationOrder(migrations) {
  const numbers = new Map();
  for (const { id, domain, filename, repeatable } of migrations) {
    if (repeatable) continue;
    const number = `${domain}/${filename.slice(0, 4)}`;
    if (numbers.has(number)) throw new Error(`two migrations have one number: ${numbers.get(number)} and ${id}`);
    numbers.set(number, id);
  }
}

/** What to do with each migration, given the checksums of those the database has had. */
export function planMigrations(migrations, applied) {
  const known = new Set(migrations.map((migration) => migration.id));
  const unknown = [...applied.keys()].filter((id) => !known.has(id) && !id.includes("/functions/"));
  if (unknown.length > 0) {
    throw new Error(
      `the database has had migrations that are not in this folder, such as ${unknown[0]}. It was made by another ` +
        "version. Development databases can be made anew: docker compose -f compose.base.yml -f compose.local.yml down -v",
    );
  }
  return migrations.map((migration) => {
    const checksum = applied.get(migration.id);
    if (checksum === migration.checksum) return { migration, action: "skip" };
    if (checksum && !migration.repeatable) {
      throw new Error(`${migration.id} was changed after it was applied; add a new migration instead`);
    }
    return { migration, action: checksum ? "apply again" : "apply" };
  });
}

export function buildApplySql(migration) {
  return `
BEGIN;
${migration.sql.trim()}

INSERT INTO public.reef_schema_migrations(migration_id, domain_name, filename, checksum_sha256)
VALUES (${sqlString(migration.id)}, ${sqlString(migration.domain)}, ${sqlString(migration.filename)}, ${sqlString(migration.checksum)})
ON CONFLICT (migration_id) DO UPDATE SET checksum_sha256 = EXCLUDED.checksum_sha256, applied_at = now();
COMMIT;
`.trim();
}

async function main() {
  loadDotEnv();
  const dryRun = process.argv.includes("--dry-run");
  const migrations = await discoverMigrations();
  validateMigrationOrder(migrations);

  if (dryRun) {
    for (const migration of migrations) {
      console.log(`${migration.id} ${migration.checksum}`);
    }
    console.log(`validated ${migrations.length} migrations`);
    return;
  }

  for (const target of migrationTargets()) {
    await applyMigrationsToTarget(target, migrations);
  }
}

async function applyMigrationsToTarget(target, migrations) {
  const name = target.label === "primary" ? "" : `${target.label}:`;
  if (name) console.log(`migrating ${target.label} database (${target.service})`);
  const rows = await runPsql(
    `
CREATE TABLE IF NOT EXISTS public.reef_schema_migrations (
  migration_id TEXT PRIMARY KEY,
  domain_name TEXT NOT NULL,
  filename TEXT NOT NULL,
  checksum_sha256 TEXT NOT NULL,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
SELECT migration_id || ' ' || checksum_sha256 FROM public.reef_schema_migrations;
`,
    { target, capture: true },
  );
  const applied = new Map(rows.split("\n").filter(Boolean).map((row) => row.trim().split(" ")));

  for (const { migration, action } of planMigrations(migrations, applied)) {
    console.log(`${action} ${name}${migration.id}`);
    if (action !== "skip") await runPsql(buildApplySql(migration), { target });
  }
}

function migrationTargets() {
  const targets = [
    {
      label: "primary",
      service: env("REEF_POSTGRES_SERVICE", "postgres"),
      user: env("REEF_POSTGRES_USER", "reef"),
      dbName: env("REEF_POSTGRES_DB", "reef"),
    },
  ];
  if (env("REEF_PROJECTION_POSTGRES_MIGRATIONS", "1") !== "0") {
    targets.push({
      label: "projection",
      service: env("REEF_PROJECTION_POSTGRES_SERVICE", "projection-postgres"),
      user: env("REEF_PROJECTION_POSTGRES_USER", env("REEF_POSTGRES_USER", "reef")),
      dbName: env("REEF_PROJECTION_POSTGRES_DB", env("REEF_POSTGRES_DB", "reef")),
    });
  }
  if (env("REEF_BOUNDARY_POSTGRES_MIGRATIONS", "1") !== "0") {
    targets.push({
      label: "boundary",
      service: env("REEF_BOUNDARY_POSTGRES_SERVICE", "boundary-postgres"),
      user: env("REEF_BOUNDARY_POSTGRES_USER", env("REEF_POSTGRES_USER", "reef")),
      dbName: env("REEF_BOUNDARY_POSTGRES_DB", env("REEF_POSTGRES_DB", "reef")),
    });
  }
  return targets;
}

function sha256(value) {
  return createHash("sha256").update(value).digest("hex");
}

function sqlString(value) {
  return `'${String(value).replaceAll("'", "''")}'`;
}

function runPsql(sql, { capture = false, target }) {
  const args = composeArgs(["exec", "-T", target.service, "psql", "-U", target.user, "-d", target.dbName]);
  args.push("-v", "ON_ERROR_STOP=1", "-X", "-q", "-t", "-A");
  return new Promise((resolve, reject) => {
    const child = spawn("docker", args, { cwd: repoRoot, stdio: ["pipe", capture ? "pipe" : "inherit", "inherit"] });
    let stdout = "";
    child.stdout?.on("data", (chunk) => {
      stdout += chunk;
    });
    child.stdin.on("error", (error) => {
      if (error?.code !== "EPIPE") reject(error);
    });
    child.on("error", reject);
    child.on("close", (code) => {
      if (code === 0) resolve(stdout);
      else reject(new Error(`docker ${args.join(" ")} failed with code ${code}`));
    });
    child.stdin.end(sql);
  });
}

if (process.argv[1] && fileURLToPath(import.meta.url) === path.resolve(process.argv[1])) {
  main().catch((error) => {
    console.error(error?.message ?? error);
    process.exit(1);
  });
}
