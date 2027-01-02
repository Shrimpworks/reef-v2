package com.reef.platform.api

import com.reef.platform.infrastructure.persistence.ProjectionLag

enum class StreamCommandDrainBackpressurePolicy(val configValue: String) {
    ControlRoomFresh("control-room-fresh"),
    VenueCore("venue-core");

    companion object {
        fun fromConfig(raw: String): StreamCommandDrainBackpressurePolicy {
            return when (raw.trim().lowercase().replace("_", "-")) {
                "", ControlRoomFresh.configValue, "fresh", "projection-fresh" -> ControlRoomFresh
                VenueCore.configValue, "core", "venue" -> VenueCore
                else -> throw IllegalArgumentException(
                    "Unsupported STREAM_ACK_DRAIN_BACKPRESSURE_POLICY '$raw'; expected control-room-fresh or venue-core"
                )
            }
        }
    }
}

data class StreamCommandDrainBackpressureSnapshot(
    val maxEngineLag: Long,
    val engineSamples: Int,
    val engineErrors: List<String>,
    val projectorLag: Long,
    val projectionName: String,
    val projectorLagIsLowerBound: Boolean = false
) {
    fun backpressure(
        maxEngineLag: Long,
        maxProjectorLag: Long,
        policy: StreamCommandDrainBackpressurePolicy = StreamCommandDrainBackpressurePolicy.ControlRoomFresh
    ): BoundaryError? {
        if (maxEngineLag > 0L && this.maxEngineLag >= maxEngineLag) {
            return BoundaryError(
                429,
                "STREAM_COMMAND_ENGINE_BACKPRESSURE",
                "stream command intake rejected because the engine is ${this.maxEngineLag} commands behind"
            )
        }
        if (
            policy == StreamCommandDrainBackpressurePolicy.ControlRoomFresh &&
            maxProjectorLag > 0L &&
            projectorLag >= maxProjectorLag
        ) {
            return BoundaryError(
                429,
                "STREAM_COMMAND_PROJECTOR_BACKPRESSURE",
                "stream command intake rejected because projection lag is ${if (projectorLagIsLowerBound) "at least " else ""}$projectorLag"
            )
        }
        return null
    }
}

class StreamCommandDrainBackpressureSampler(
    private val engineSources: List<StreamCommandTelemetrySource>,
    private val projectionLagProvider: (() -> ProjectionLag?)? = null
) {
    fun snapshot(): StreamCommandDrainBackpressureSnapshot {
        val engineSnapshots = engineSources.map { source ->
            try {
                source.consumerSnapshot()
            } catch (ex: Exception) {
                StreamCommandConsumerSnapshot(partition = -1, durableName = "", error = ex.message ?: ex::class.simpleName ?: "unknown")
            }
        }
        val projectionLag = projectionLagProvider?.invoke()
        return StreamCommandDrainBackpressureSnapshot(
            maxEngineLag = engineSnapshots
                .filter { it.error.isBlank() }
                .maxOfOrNull { it.streamLag } ?: 0L,
            engineSamples = engineSnapshots.size,
            engineErrors = engineSnapshots.mapNotNull { snapshot ->
                snapshot.error.ifBlank { null }
            },
            projectorLag = projectionLag?.lag ?: 0L,
            projectionName = projectionLag?.projectionName.orEmpty(),
            projectorLagIsLowerBound = projectionLag?.isLowerBound ?: false
        )
    }
}

/** Says how far whoever reads the commands of one partition is behind. */
interface StreamCommandTelemetrySource {
    fun consumerSnapshot(): StreamCommandConsumerSnapshot
}

data class StreamCommandConsumerSnapshot(
    val partition: Int,
    val durableName: String,
    val streamLag: Long = 0,
    val error: String = ""
)

/** The names under which the engine commits its position, one for each partition (PartitionToken in the engine). */
internal fun engineDurableNames(config: StreamCommandConfig, prefix: String): List<String> {
    val width = maxOf(2, (config.partitionCount - 1).toString().length)
    return (0 until config.partitionCount).map { "$prefix-p${it.toString().padStart(width, '0')}" }
}
