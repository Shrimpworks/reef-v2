export function canonicalThroughput(report) {
  const throughput = report?.throughput ?? {};
  return {
    attemptedPerSecond: numberOrZero(throughput.attemptedPerSecond ?? report?.throughputRps),
    acceptedPerSecond: numberOrZero(throughput.acceptedPerSecond ?? report?.acceptedBusinessOpsRps),
    completedPerSecond: numberOrZero(throughput.completedPerSecond),
    projectedPerSecond: numberOrZero(throughput.projectedPerSecond),
    visiblePerSecond: numberOrZero(throughput.visiblePerSecond),
  };
}

export function canonicalEvidenceSummary(report) {
  const unitMetrics = report?.unitMetrics ?? {};
  const attempted = unitMetrics.attemptedCommands ?? report?.totalRequests;
  const accepted = unitMetrics.acceptedCommands ?? report?.totalSuccess;
  const directAcked = unitMetrics.directAckedCommands ?? report?.streamDirect?.delta?.ackedDelta;
  const materialized =
    unitMetrics.durableCanonicalCompletedItems ?? report?.venueEventMaterializer?.delta?.materializedDelta;
  const projected = unitMetrics.projectedWorkItems ?? report?.streamAckProjector?.delta?.projectedDelta;
  const lag = unitMetrics.projectionLagAfter ?? report?.streamAckProjector?.delta?.afterLag;
  const materializedToProjectedGap = nonNegativeGap(materialized, projected);
  const throughput = canonicalThroughput(report);
  return {
    attempted: numberOrZero(attempted),
    accepted: numberOrZero(accepted),
    directAcked: numberOrZero(directAcked),
    materialized: numberOrZero(materialized),
    projected: numberOrZero(projected),
    lag: numberOrZero(lag),
    p95LatencyMs: numberOrZero(report?.latencyMs?.p95),
    p99LatencyMs: numberOrZero(report?.latencyMs?.p99),
    rates: {
      attemptedPerSecond: numberOrZero(unitMetrics.attemptedCommandsPerSecond ?? throughput.attemptedPerSecond),
      acceptedPerSecond: numberOrZero(unitMetrics.acceptedCommandsPerSecond ?? throughput.acceptedPerSecond),
      directAckedPerSecond: numberOrZero(unitMetrics.directAckedCommandsPerSecond),
      materializedPerSecond: numberOrZero(unitMetrics.durableCanonicalCompletedPerSecond),
      projectedPerSecond: numberOrZero(unitMetrics.projectedWorkItemsPerSecond ?? throughput.projectedPerSecond),
    },
    gaps: {
      acceptedToDirectAcked: nonNegativeGap(accepted, directAcked),
      acceptedToMaterialized: nonNegativeGap(accepted, materialized),
      materializedToProjected: materializedToProjectedGap,
    },
    projectionFreshness: {
      source: report?.projectionFreshness?.source ?? "venue-event-batch-projector",
      freshnessModel:
        report?.projectionFreshness?.freshnessModel ??
        "async read-model projection from durable canonical venue-event materialization",
      materialized: numberOrZero(materialized),
      projected: numberOrZero(projected),
      materializedToProjectedGap,
      lag: numberOrZero(lag),
      projectedPerSecond: numberOrZero(unitMetrics.projectedWorkItemsPerSecond ?? throughput.projectedPerSecond),
      caughtUp:
        Boolean(report?.projectionFreshness?.caughtUp) ||
        (materializedToProjectedGap === 0 && numberOrZero(lag) === 0 && numberOrZero(projected) > 0),
    },
  };
}

function nonNegativeGap(left, right) {
  return Math.max(numberOrZero(left) - numberOrZero(right), 0);
}

function numberOrZero(value) {
  const number = Number(value);
  return Number.isFinite(number) ? number : 0;
}
