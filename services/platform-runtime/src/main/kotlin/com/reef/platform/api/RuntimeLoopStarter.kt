package com.reef.platform.api

import com.reef.platform.infrastructure.persistence.ProjectionStage
import java.time.Duration

/**
 * Starts the background worker/projector threads (stream-ack workers, canonical
 * projector, market-data/order-lifecycle projectors, venue-event materializer) and
 * exposes the "should this role run X" gates that DiagnosticsGateway also reports on.
 * Does not own the drain-backpressure sampler thread — that shares volatile snapshot
 * state with the mutation dispatcher's backpressure gating and stays there.
 */
internal class RuntimeLoopStarter(
    private val api: PlatformApi,
    private val runtimeRole: PlatformRuntimeRole,
    private val commandProcessingMode: CommandProcessingMode,
    private val streamCommandConfig: StreamCommandConfig,
    private val streamAckProjectorPartitions: String,
    private val streamAckProjectionName: String,
    private val streamAckProjectionEventStream: String,
    private val streamAckProjectionStage: ProjectionStage,
    private val streamAckProjectorBatchSize: Int,
    private val streamAckProjectorPollMs: Long,
    private val marketDataProjectorEnabled: Boolean,
    private val marketDataProjectorProjectionName: String,
    private val marketDataProjectorSourceProjectionName: String,
    private val marketDataProjectorPollMs: Long,
    private val marketDataProjectorBatchSize: Int,
    private val orderLifecycleProjectorEnabled: Boolean,
    private val orderLifecycleProjectorPollMs: Long,
    private val orderLifecycleProjectorBatchSize: Int,
    private val venueEventMaterializerEnabled: Boolean,
    private val venueEventMaterializerBatchSize: Int,
    private val venueEventMaterializerPollMs: Long,
    private val venueEventMaterializerFetchTimeoutMs: Long,
    private val orderLifecycleProjectorWorkers: Int = 1
) {
    val workerHealth = WorkerHealth()

    fun startCanonicalProjector() {
        val partitions = projectorPartitions()
        if (partitions.isEmpty()) {
            System.err.println("canonical_projector_unavailable reason=no_partitions_configured")
            return
        }
        CanonicalProjectionWorker(
            api = api,
            projectionName = streamAckProjectionName,
            eventStream = streamAckProjectionEventStream,
            projectionStage = streamAckProjectionStage,
            partitions = partitions,
            batchSize = streamAckProjectorBatchSize,
            pollIntervalMs = streamAckProjectorPollMs,
            workerName = "reef-canonical-projector-$streamAckProjectionName",
            health = workerHealth
        ).start()
    }

    fun marketDataProjectorShouldStart(): Boolean {
        return runtimeRole == PlatformRuntimeRole.Projector && marketDataProjectorEnabled
    }

    fun startMarketDataProjector() {
        MarketDataProjectionWorker(
            api = api,
            projectionName = marketDataProjectorProjectionName,
            sourceProjectionName = marketDataProjectorSourceProjectionName,
            pollIntervalMs = marketDataProjectorPollMs,
            batchSize = marketDataProjectorBatchSize,
            workerName = "reef-market-data-projector-$marketDataProjectorProjectionName",
            projectLifecycleFirst = !orderLifecycleProjectorShouldStart(),
            health = workerHealth
        ).start()
    }

    fun orderLifecycleProjectorShouldStart(): Boolean {
        return runtimeRole == PlatformRuntimeRole.Projector && orderLifecycleProjectorEnabled
    }

    private val orderLifecycleWorkers by lazy {
        OrderLifecycleProjectionWorkerGroup(
            api = api,
            workerCount = orderLifecycleProjectorWorkers,
            pollIntervalMs = orderLifecycleProjectorPollMs,
            batchSize = orderLifecycleProjectorBatchSize,
            health = workerHealth
        )
    }

    fun startOrderLifecycleProjector() = orderLifecycleWorkers.start()

    fun venueEventMaterializerShouldStart(): Boolean {
        return commandProcessingMode == CommandProcessingMode.StreamAck &&
            runtimeRole == PlatformRuntimeRole.Materializer &&
            venueEventMaterializerEnabled
    }

    fun startVenueEventMaterializer() {
        VenueEventBatchMaterializer(
            source = venueEventBatchSourceWithLocalFaultHooks(KafkaVenueEventBatchSource()),
            api = api,
            batchSize = venueEventMaterializerBatchSize,
            pollIntervalMs = venueEventMaterializerPollMs,
            fetchTimeout = Duration.ofMillis(venueEventMaterializerFetchTimeoutMs),
            workerName = "reef-venue-event-batch-materializer",
            health = workerHealth
        ).start()
    }

    fun projectorPartitions(): List<Int> {
        return configuredRuntimePartitions(streamAckProjectorPartitions, streamCommandConfig.partitionCount)
    }
}
