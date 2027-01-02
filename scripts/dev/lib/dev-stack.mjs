import { env as readEnv, run as runCommand } from "./dev-utils.mjs";
import { composeArgs, composeFiles } from "./compose-utils.mjs";

export async function devUp(options = {}) {
  const context = createContext(options);
  configureComposeProfiles(context);

  await startPostgres(context);
  await runMigrations(context);
  await startFullStack(context);
}

function createContext(options) {
  const env = options.env ?? readEnv;
  return {
    env,
    log: options.log ?? console.log,
    processEnv: options.processEnv ?? process.env,
    run: options.run ?? runCommand,
    profiles: env("DEV_COMPOSE_PROFILES", ""),
    buildImages: env("DEV_COMPOSE_BUILD", "1") !== "0",
    waitTimeoutSeconds: env("DEV_COMPOSE_WAIT_TIMEOUT_SECONDS", "300"),
  };
}

function configureComposeProfiles(context) {
  if (context.profiles) {
    context.processEnv.COMPOSE_PROFILES = context.profiles;
  }
}

async function startPostgres(context) {
  const services = ["postgres", "boundary-postgres", "projection-postgres"];
  await context.run("docker", composeArgs([
    "up",
    "-d",
    "--remove-orphans",
    "--wait",
    "--wait-timeout",
    context.waitTimeoutSeconds,
    ...services,
  ], context.processEnv));
}

async function runMigrations(context) {
  await context.run("node", ["scripts/dev/db/migrate.mjs"]);
}

async function startFullStack(context) {
  const args = [
    "up",
    "-d",
    "--remove-orphans",
    "--wait",
    "--wait-timeout",
    context.waitTimeoutSeconds,
  ];
  if (context.buildImages) {
    args.splice(2, 0, "--build");
  }
  await context.run("docker", composeArgs(args, context.processEnv));
}
