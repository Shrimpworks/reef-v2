package com.reef.platform.api

import com.reef.platform.infrastructure.persistence.ProjectionLag
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class StreamCommandDrainBackpressureTest {
    @Test
    fun rejectsWhenTheEngineIsTooFarBehind() {
        val snapshot = StreamCommandDrainBackpressureSampler(
            engineSources = listOf(FixedStreamCommandTelemetrySource(streamLag = 250))
        ).snapshot()

        val error = snapshot.backpressure(maxEngineLag = 200, maxProjectorLag = 0)

        assertEquals("STREAM_COMMAND_ENGINE_BACKPRESSURE", error?.code)
        assertEquals(250L, snapshot.maxEngineLag)
    }

    @Test
    fun rejectsWhenProjectorLagReachesThreshold() {
        val snapshot = StreamCommandDrainBackpressureSampler(
            engineSources = emptyList(),
            projectionLagProvider = {
                ProjectionLag(
                    projectionName = "runtime-normalized-submit",
                    lag = 500
                )
            }
        ).snapshot()

        val error = snapshot.backpressure(maxEngineLag = 0, maxProjectorLag = 400)

        assertEquals("STREAM_COMMAND_PROJECTOR_BACKPRESSURE", error?.code)
        assertEquals(500L, snapshot.projectorLag)
    }

    @Test
    fun allowsProjectorLagWhenVenueCorePolicyIsConfigured() {
        val snapshot = StreamCommandDrainBackpressureSampler(
            engineSources = emptyList(),
            projectionLagProvider = {
                ProjectionLag(
                    projectionName = "runtime-normalized-submit",
                    lag = 500
                )
            }
        ).snapshot()

        val error = snapshot.backpressure(
            maxEngineLag = 0,
            maxProjectorLag = 400,
            policy = StreamCommandDrainBackpressurePolicy.VenueCore
        )

        assertNull(error)
        assertEquals(500L, snapshot.projectorLag)
    }

    @Test
    fun parsesBackpressurePolicyAliases() {
        assertEquals(
            StreamCommandDrainBackpressurePolicy.ControlRoomFresh,
            StreamCommandDrainBackpressurePolicy.fromConfig("control_room_fresh")
        )
        assertEquals(
            StreamCommandDrainBackpressurePolicy.VenueCore,
            StreamCommandDrainBackpressurePolicy.fromConfig("venue-core")
        )
    }

    @Test
    fun namesTheEnginesPositionsAsTheEngineDoes() {
        val names = engineDurableNames(StreamCommandConfig(partitionCount = 64), "reef-engine-direct")

        assertEquals(64, names.size)
        assertEquals("reef-engine-direct-p00", names.first())
        assertEquals("reef-engine-direct-p63", names.last())
        assertEquals("reef-engine-direct-p005", engineDurableNames(StreamCommandConfig(partitionCount = 128), "reef-engine-direct")[5])
    }

    @Test
    fun allowsIntakeWhenDrainLagIsBelowThresholds() {
        val snapshot = StreamCommandDrainBackpressureSampler(
            engineSources = listOf(FixedStreamCommandTelemetrySource(streamLag = 25)),
            projectionLagProvider = {
                ProjectionLag(
                    projectionName = "runtime-normalized-submit",
                    lag = 50
                )
            }
        ).snapshot()

        val error = snapshot.backpressure(maxEngineLag = 100, maxProjectorLag = 100)

        assertNull(error)
    }
}

private class FixedStreamCommandTelemetrySource(
    private val streamLag: Long
) : StreamCommandTelemetrySource {
    override fun consumerSnapshot(): StreamCommandConsumerSnapshot {
        return StreamCommandConsumerSnapshot(
            partition = 0,
            durableName = "reef-engine-direct-p00",
            streamLag = streamLag
        )
    }
}
