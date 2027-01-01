package com.reef.platform.api

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertIs

class CommandCaptureStoreTest {
    @Test
    fun defaultCaptureStoreCanBeInMemory() {
        val store = defaultCommandCaptureStore { key ->
            when (key) {
                "EXTERNAL_API_COMMAND_CAPTURE_MODE" -> "inmemory"
                else -> null
            }
        }

        assertIs<InMemoryCommandCaptureStore>(store)
    }

    @Test
    fun defaultCaptureStoreIsNoopWhenCaptureModeDisabled() {
        for (mode in listOf("disabled", "off", "none")) {
            val store = defaultCommandCaptureStore { key ->
                when (key) {
                    "EXTERNAL_API_COMMAND_CAPTURE_MODE" -> mode
                    else -> null
                }
            }
            assertIs<NoopCommandCaptureStore>(store)
        }
    }

    @Test
    fun inMemoryCaptureStoreExposesCommandStatusLookup() {
        val store = InMemoryCommandCaptureStore()

        store.captureReceived(
            clientId = "client-1",
            route = "/api/v1/orders/submit",
            idempotencyKey = "idem-1",
            correlationId = "corr-1",
            requestPayload = """{"commandId":"cmd-1","participantId":"participant-1"}"""
        )
        store.markCompleted(
            clientId = "client-1",
            route = "/api/v1/orders/submit",
            idempotencyKey = "idem-1",
            responseStatus = 200,
            responsePayload = """{"accepted":{"orderId":"order-1"}}"""
        )

        val status = store.findCommandStatus("cmd-1")

        assertNotNull(status)
        assertEquals("cmd-1", status.commandId)
        assertEquals("client-1", status.clientId)
        assertEquals(CommandLogStatus.COMPLETED, status.status)
        assertEquals(CommandProcessingMode.SyncResult, status.processingMode)
        assertEquals("participant-1", status.participantId)
        assertEquals("command_capture", status.source)
    }

    @Test
    fun aPayloadThatIsNotJsonStillGetsAStableCommandId() {
        val store = InMemoryCommandCaptureStore()

        store.captureReceived(
            clientId = "client-1",
            route = "/api/v1/orders/submit",
            idempotencyKey = "idem-fallback",
            correlationId = "corr-1",
            requestPayload = "not-json"
        )

        val status = store.findCommandStatus("client-1", "/api/v1/orders/submit", "idem-fallback")
        assertNotNull(status)
        assertEquals(status, store.findCommandStatus(status.commandId))
    }
}
