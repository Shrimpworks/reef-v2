export function validateStressRunShape(config) {
  const directOrMaterializerDiagnostics =
    Boolean(config.captureStreamDirectStats) || Boolean(config.captureVenueEventMaterializerStats);
  const requiresGeneratedSessionConfig =
    config.profile === "stream-submit" &&
    Boolean(config.captureStreamAckProjectorStats) &&
    !directOrMaterializerDiagnostics &&
    !config.sessionConfig &&
    config.allowMissingSessionConfig !== true;

  if (!requiresGeneratedSessionConfig) return;

  throw new Error(
    [
      "stream-ack stress requires DEV_STRESS_SESSION_CONFIG",
      "Running scripts/dev/stress.mjs directly with projector statistics can concentrate traffic on one partition and produce misleading backpressure failures.",
      "Set DEV_STRESS_SESSION_CONFIG explicitly only when intentionally supplying a reviewed spread session config.",
    ].join("\n"),
  );
}
