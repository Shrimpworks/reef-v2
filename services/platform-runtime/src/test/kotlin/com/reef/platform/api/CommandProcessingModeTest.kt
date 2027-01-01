package com.reef.platform.api

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class CommandProcessingModeTest {
    @Test
    fun defaultsToSyncResultWhenUnsetOrBlank() {
        assertEquals(CommandProcessingMode.SyncResult, CommandProcessingMode.from(null))
        assertEquals(CommandProcessingMode.SyncResult, CommandProcessingMode.from(""))
        assertEquals(CommandProcessingMode.SyncResult, CommandProcessingMode.from("   "))
    }

    @Test
    fun parsesSupportedModes() {
        assertEquals(CommandProcessingMode.SyncResult, CommandProcessingMode.from("sync-result"))
        assertEquals(CommandProcessingMode.StreamAck, CommandProcessingMode.from("stream-ack"))
    }

    @Test
    fun rejectsUnsupportedModes() {
        assertFailsWith<IllegalArgumentException> {
            CommandProcessingMode.from("async")
        }
    }

    @Test
    fun readsFromEnvironmentLookup() {
        val mode = CommandProcessingMode.fromEnv { key ->
            when (key) {
                "EXTERNAL_API_COMMAND_PROCESSING_MODE" -> "stream-ack"
                else -> null
            }
        }

        assertEquals(CommandProcessingMode.StreamAck, mode)
    }
}
