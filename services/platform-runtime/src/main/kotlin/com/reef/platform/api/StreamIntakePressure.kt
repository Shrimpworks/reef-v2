package com.reef.platform.api

import com.reef.platform.infrastructure.diagnostics.HotPathMetrics
import com.reef.platform.infrastructure.persistence.ProjectionLag
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

private class StreamHealthSampling(val startedAtMs: Long) {
    val result = CompletableFuture<StreamCommandHealthSnapshot>()
}

private data class CachedStreamCommandHealthSnapshot(
    val sampledAtMs: Long,
    val snapshot: StreamCommandHealthSnapshot
)

private data class CachedStreamCommandDrainBackpressureSnapshot(
    val sampledAtMs: Long,
    val snapshot: StreamCommandDrainBackpressureSnapshot
)

/** Whether the log can take more orders, and whether the engine and the views keep up with it. */
internal class StreamIntakePressure(
    private val api: PlatformApi,
    private val streamCommandHealthCheck: StreamCommandHealthCheck?,
    private val streamCommandConfig: StreamCommandConfig,
    private val streamCommandMaxStorageUtilization: Double,
    private val streamCommandBackpressureSampleMs: Long,
    private val streamCommandMaxEngineLag: Long,
    private val streamCommandEngineDurablePrefix: String,
    private val streamCommandMaxProjectorLag: Long,
    private val streamCommandDrainBackpressurePolicy: StreamCommandDrainBackpressurePolicy,
    private val streamCommandDrainBackpressureSampleMs: Long,
    private val streamAckProjectionName: String
) {
    private companion object {
        val streamHealthExecutor: ExecutorService = Executors.newCachedThreadPool { runnable ->
            Thread(runnable, "reef-stream-health").apply { isDaemon = true }
        }
        const val STREAM_HEALTH_GRACE_MS = 1_000L
        const val STREAM_HEALTH_PATIENCE_MS = 2_000L
    }

    @Volatile
    private var streamBackpressureSnapshot: CachedStreamCommandHealthSnapshot? = null
    private val streamHealthSampling = AtomicReference<StreamHealthSampling?>()
    @Volatile
    private var streamDrainBackpressureSnapshot: CachedStreamCommandDrainBackpressureSnapshot? = null
    private val streamDrainBackpressureSamplerStarted = AtomicBoolean(false)
    private val streamCommandDrainBackpressureSampler: StreamCommandDrainBackpressureSampler? by lazy {
        buildStreamCommandDrainBackpressureSampler()
    }

    fun streamCommandBackpressure(): BoundaryError? {
        val health = streamCommandBackpressureSnapshot() ?: return null
        if (!health.available) {
            return BoundaryError(
                503,
                "STREAM_COMMAND_STREAM_UNAVAILABLE",
                "stream command intake rejected because ${health.streamName} is unavailable"
            )
        }
        if (
            streamCommandMaxStorageUtilization > 0.0 &&
            health.maxBytes > 0L &&
            health.storageUtilization >= streamCommandMaxStorageUtilization
        ) {
            return BoundaryError(
                429,
                "STREAM_COMMAND_BACKPRESSURE",
                "stream command intake rejected because storage utilization is ${health.storageUtilization}"
            )
        }
        val drainBackpressure = streamCommandDrainBackpressure()
        if (drainBackpressure != null) {
            return drainBackpressure
        }
        return null
    }

    private fun streamCommandDrainBackpressure(): BoundaryError? {
        val projectorLagCanGate =
            streamCommandDrainBackpressurePolicy == StreamCommandDrainBackpressurePolicy.ControlRoomFresh
        if (streamCommandMaxEngineLag <= 0L && (!projectorLagCanGate || streamCommandMaxProjectorLag <= 0L)) {
            return null
        }
        val snapshot = streamCommandDrainBackpressureSnapshot() ?: return null
        return snapshot.backpressure(
            maxEngineLag = streamCommandMaxEngineLag,
            maxProjectorLag = streamCommandMaxProjectorLag,
            policy = streamCommandDrainBackpressurePolicy
        )
    }

    private fun streamCommandDrainBackpressureSnapshot(): StreamCommandDrainBackpressureSnapshot? {
        return streamDrainBackpressureSnapshot?.snapshot
    }

    /**
     * The log is asked in the background, because it takes long to find out that it does not answer. Orders go by what it
     * said last, and only wait when that is old. If nothing new comes within two seconds, the log counts as away.
     */
    private fun streamCommandBackpressureSnapshot(): StreamCommandHealthSnapshot? {
        val healthCheck = streamCommandHealthCheck ?: return null
        val last = streamBackpressureSnapshot
        val ageMs = if (last == null) Long.MAX_VALUE else System.currentTimeMillis() - last.sampledAtMs
        if (last != null && ageMs < streamCommandBackpressureSampleMs) return last.snapshot
        val sampling = sampleStreamHealth(healthCheck)
        if (last != null && ageMs < streamCommandBackpressureSampleMs + STREAM_HEALTH_GRACE_MS) return last.snapshot
        return try {
            val patienceMs = sampling.startedAtMs + STREAM_HEALTH_PATIENCE_MS - System.currentTimeMillis()
            sampling.result.get(patienceMs.coerceAtLeast(0L), TimeUnit.MILLISECONDS)
        } catch (ex: Exception) {
            if (ex is InterruptedException) Thread.currentThread().interrupt()
            StreamCommandHealthSnapshot(
                available = false,
                streamName = streamCommandConfig.streamName,
                error = rootCause(ex).message ?: "no answer"
            )
        }
    }

    /** Starts asking the log, unless that is already under way. */
    private fun sampleStreamHealth(healthCheck: StreamCommandHealthCheck): StreamHealthSampling {
        val sampling = StreamHealthSampling(System.currentTimeMillis())
        streamHealthSampling.compareAndExchange(null, sampling)?.let { return it }
        streamHealthExecutor.execute {
            try {
                val snapshot = HotPathMetrics.time("api.streamAck.backpressureSnapshot") { healthCheck.snapshot() }
                streamBackpressureSnapshot = CachedStreamCommandHealthSnapshot(System.currentTimeMillis(), snapshot)
                sampling.result.complete(snapshot)
            } catch (ex: Throwable) {
                sampling.result.completeExceptionally(ex)
            } finally {
                streamHealthSampling.set(null)
            }
        }
        return sampling
    }

    private fun buildStreamCommandDrainBackpressureSampler(): StreamCommandDrainBackpressureSampler? {
        val projectorLagCanGate =
            streamCommandDrainBackpressurePolicy == StreamCommandDrainBackpressurePolicy.ControlRoomFresh
        if (streamCommandMaxEngineLag <= 0L && (!projectorLagCanGate || streamCommandMaxProjectorLag <= 0L)) {
            return null
        }
        val engineSources = if (streamCommandMaxEngineLag > 0L) {
            engineDurableNames(streamCommandConfig, streamCommandEngineDurablePrefix).mapIndexed { partition, name ->
                KafkaCommandLagSource(config = streamCommandConfig, partition = partition, durableName = name)
            }
        } else {
            emptyList()
        }
        val projectionLagProvider: (() -> ProjectionLag?)? = if (projectorLagCanGate && streamCommandMaxProjectorLag > 0L) {
            { api.projectionLagUpTo(streamAckProjectionName, emptyList(), streamCommandMaxProjectorLag) }
        } else {
            null
        }
        if (engineSources.isEmpty() && projectionLagProvider == null) {
            return null
        }
        return StreamCommandDrainBackpressureSampler(engineSources, projectionLagProvider)
    }

    fun startStreamCommandDrainBackpressureSampler() {
        val sampler = streamCommandDrainBackpressureSampler ?: return
        if (!streamDrainBackpressureSamplerStarted.compareAndSet(false, true)) return
        thread(name = "reef-stream-drain-backpressure-sampler", isDaemon = true) {
            while (true) {
                try {
                    val sampled = HotPathMetrics.time("streamDrainBackpressure.sample") {
                        sampler.snapshot()
                    }
                    streamDrainBackpressureSnapshot = CachedStreamCommandDrainBackpressureSnapshot(
                        sampledAtMs = System.currentTimeMillis(),
                        snapshot = sampled
                    )
                } catch (ex: Exception) {
                    System.err.println(
                        "stream_drain_backpressure_sample_failed message=${ex.message ?: "unknown"}"
                    )
                }
                Thread.sleep(streamCommandDrainBackpressureSampleMs.coerceAtLeast(50L))
            }
        }
    }
}
