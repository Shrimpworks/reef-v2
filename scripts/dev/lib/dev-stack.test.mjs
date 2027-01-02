import test from "node:test";
import assert from "node:assert/strict";
import { devUp } from "./dev-stack.mjs";

const databaseServices = ["postgres", "boundary-postgres", "projection-postgres"];
const compose = ["compose", "-f", "compose.base.yml", "-f", "compose.local.yml"];

test("devUp starts postgres, runs migrations, then starts full stack", async () => {
  const calls = [];
  const processEnv = {};

  await devUp({
    env: envFrom({
      DEV_COMPOSE_PROFILES: "venue-event-materializer",
      DEV_COMPOSE_WAIT_TIMEOUT_SECONDS: "120",
    }),
    processEnv,
    log: () => {},
    run: async (cmd, args) => {
      calls.push([cmd, args]);
    },
  });

  assert.equal(processEnv.COMPOSE_PROFILES, "venue-event-materializer");
  assert.deepEqual(calls, [
    ["docker", [...compose, "up", "-d", "--remove-orphans", "--wait", "--wait-timeout", "120", ...databaseServices]],
    ["node", ["scripts/dev/db/migrate.mjs"]],
    ["docker", [...compose, "up", "-d", "--build", "--remove-orphans", "--wait", "--wait-timeout", "120"]],
  ]);
});

test("devUp fails before full stack when migrations fail", async () => {
  const calls = [];

  await assert.rejects(
    devUp({
      env: envFrom({}),
      processEnv: {},
      log: () => {},
      run: async (cmd, args) => {
        calls.push([cmd, args]);
        if (args[0] === "scripts/dev/db/migrate.mjs") {
          throw new Error("migration failed");
        }
      },
    }),
    /migration failed/,
  );

  assert.deepEqual(calls, [
    ["docker", [...compose, "up", "-d", "--remove-orphans", "--wait", "--wait-timeout", "300", ...databaseServices]],
    ["node", ["scripts/dev/db/migrate.mjs"]],
  ]);
});

function envFrom(values) {
  return (name, fallback = "") => {
    const value = values[name];
    return value == null || value === "" ? fallback : value;
  };
}
