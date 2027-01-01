package com.reef.platform.api

import com.reef.platform.domain.SubmitOrderCommand
import com.reef.platform.domain.SubmitOrderResult
import com.reef.platform.infrastructure.engine.EngineGateway
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class PlatformHttpSyncResultBoundaryTest : PlatformHttpBoundaryTestSupport() {
    @Test
    fun syncResultRejectsDuplicateInFlightMutationsBeforeSecondEngineCall() {
        val cases = listOf(
            Triple(
                "/api/v1/orders/submit",
                validSubmitBody("cmd-sync-inflight-submit-first", "trace-sync-inflight-submit-first", "ord-sync-inflight-submit-first"),
                validSubmitBody("cmd-sync-inflight-submit-second", "trace-sync-inflight-submit-second", "ord-sync-inflight-submit-second")
            ),
            Triple(
                "/api/v1/orders/cancel",
                validCancelBody("cmd-sync-inflight-cancel-first", "trace-sync-inflight-cancel-first", "ord-sync-inflight-cancel-first"),
                validCancelBody("cmd-sync-inflight-cancel-second", "trace-sync-inflight-cancel-second", "ord-sync-inflight-cancel-second")
            ),
            Triple(
                "/api/v1/orders/modify",
                validModifyBody("cmd-sync-inflight-modify-first", "trace-sync-inflight-modify-first", "ord-sync-inflight-modify-first"),
                validModifyBody("cmd-sync-inflight-modify-second", "trace-sync-inflight-modify-second", "ord-sync-inflight-modify-second")
            )
        )
        cases.forEachIndexed { index, (route, firstBody, secondBody) ->
            val gateway = BlockingFirstSubmitGateway()
            val server = testServerWithGateway(
                gateway = gateway,
                captureStore = InMemoryCommandCaptureStore()
            )
            val executor = Executors.newSingleThreadExecutor()
            try {
                if (route.endsWith("/submit")) {
                    seedReferenceData(server.address.port)
                }
                val headers = mapOf(
                    "X-Client-Id" to "client-1",
                    "Idempotency-Key" to "idem-sync-inflight-duplicate-$index"
                )
                val first = executor.submit<HttpResponse> {
                    post(
                        port = server.address.port,
                        path = route,
                        headers = headers,
                        body = firstBody
                    )
                }
                assertTrue(gateway.awaitFirstSubmit())

                val duplicate = post(
                    port = server.address.port,
                    path = route,
                    headers = headers,
                    body = secondBody
                )

                assertEquals(409, duplicate.status)
                assertContains(duplicate.body, "\"code\":\"COMMAND_ALREADY_IN_PROGRESS\"")
                assertEquals(1, gateway.submitCalls)

                gateway.release()
                assertEquals(200, first.get(5, TimeUnit.SECONDS).status)
            } finally {
                gateway.release()
                executor.shutdownNow()
                server.stop(0)
            }
        }
    }

    @Test
    fun aCommandWhoseReplyWasLostCanBeSentAgain() {
        val echo = EchoOrderEngineGateway()
        var calls = 0
        val gateway = object : EngineGateway by echo {
            override fun submitOrder(command: SubmitOrderCommand): SubmitOrderResult {
                calls++
                if (calls == 1) throw IllegalStateException("reply lost")
                return echo.submitOrder(command)
            }
        }
        val server = testServerWithGateway(gateway = gateway, captureStore = InMemoryCommandCaptureStore())
        try {
            seedReferenceData(server.address.port)
            fun send(body: String) = post(
                port = server.address.port,
                path = "/api/v1/orders/submit",
                headers = mapOf("X-Client-Id" to "client-1", "Idempotency-Key" to "idem-lost-reply"),
                body = body
            )
            val body = validSubmitBody("cmd-lost-reply", "trace-lost-reply", "ord-lost-reply")
            assertEquals(503, send(body).status)
            assertEquals(409, send(validSubmitBody("cmd-other", "trace-other", "ord-other")).status)
            assertEquals(1, calls)
            assertEquals(200, send(body).status)
            assertEquals(200, send(body).status)
            assertEquals(2, calls)
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun aQuantityOrPriceThatIsNotPositiveIsRefusedBeforeTheEngine() {
        val gateway = CountingEngineGateway(EchoOrderEngineGateway())
        val server = testServerWithGateway(gateway = gateway, captureStore = InMemoryCommandCaptureStore())
        try {
            seedReferenceData(server.address.port)
            val body = validSubmitBody("cmd-not-positive", "trace-not-positive", "ord-not-positive")
            listOf(
                body.replace("\"100\"", "\"-1\""),
                body.replace("\"100\"", "\"0\""),
                body.replace("\"150250000000\"", "\"-1\"")
            ).forEachIndexed { index, bad ->
                val response = post(
                    port = server.address.port,
                    path = "/api/v1/orders/submit",
                    headers = mapOf("X-Client-Id" to "client-1", "Idempotency-Key" to "idem-not-positive-$index"),
                    body = bad
                )
                assertEquals(400, response.status, response.body)
            }
            assertEquals(0, gateway.submitCalls)
        } finally {
            server.stop(0)
        }
    }
}
