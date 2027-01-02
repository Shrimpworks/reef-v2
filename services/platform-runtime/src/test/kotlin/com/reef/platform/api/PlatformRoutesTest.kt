package com.reef.platform.api

import com.reef.platform.application.OrderApplicationService
import com.reef.platform.infrastructure.persistence.InMemoryRuntimePersistence
import com.sun.net.httpserver.Headers
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class PlatformRoutesTest : PlatformHttpBoundaryTestSupport() {
    private val orderRequests = listOf(
        "POST" to "/api/v1/orders/submit",
        "GET" to "/api/v1/orders/submit",
        "POST" to "/api/v1/orders/modify",
        "POST" to "/api/v1/orders/cancel",
        "POST" to "/api/v1/orders/cancel-by-client-order"
    )
    private val readRequests = listOf(
        "GET" to "/api/v1/orders/current?participantId=participant-1",
        "GET" to "/api/v1/orders/history?participantId=participant-2",
        "GET" to "/api/v1/orders/fills?participantId=participant-1&limit=5",
        "GET" to "/api/v1/commands/never-sent",
        "POST" to "/api/v1/commands/never-sent",
        "GET" to "/api/v1/data/availability",
        "GET" to "/api/v1/market-data/snapshots/AAPL",
        "GET" to "/api/v1/market-data/depth/AAPL?levels=3",
        "GET" to "/api/v1/market-data/trades/AAPL?limit=3",
        "GET" to "/api/v1/market-data/bars/AAPL?interval=1m&start=2026-10-01T00:00:00Z&end=2026-10-01T01%3A00%3A00Z"
    )
    private val legacyRequests = listOf(
        "GET" to "/orders",
        "GET" to "/orders/never-sent",
        "GET" to "/orders/never-sent/events",
        "POST" to "/orders/submit",
        "GET" to "/trades",
        "GET" to "/events",
        "GET" to "/traces/never-sent/events",
        "GET" to "/traces/never-sent",
        "GET" to "/reference/instruments",
        "GET" to "/auth/actor-roles?actorId=bot-1"
    )
    private val adminRequests = listOf(
        "GET" to "/health",
        "POST" to "/health",
        "GET" to "/internal/boundary/price-collars",
        "GET" to "/internal/nothing",
        "GET" to "/admin/v1/reference/instruments",
        "GET" to "/admin/v1/nothing",
        "GET" to "/admin/auth/session",
        "GET" to "/admin/auth/logout",
        "GET" to "/nothing"
    )

    private fun answers(port: Int, requests: List<Pair<String, String>>): List<String> = requests.map { (method, path) ->
        val response = requestWithHeaders(method, port, path, apiReadHeaders() + ("X-Reef-Internal-Route" to "true"))
        "$method $path ${response.status} ${responseHeader(response, "Content-Type")} ${response.body}"
            .replace(Regex("""\d{4}-\d\d-\d\dT[\d:.]+Z"""), "<time>")
    }

    private fun <T> withBothServers(role: PlatformRuntimeRole, use: (jdk: Int, netty: Int) -> T): T {
        val jdk = testServerWithGateway(StaticAcceptedEngineGateway(), runtimeRole = role)
        try {
            val netty = testNettyHotPathServerWithGateway(StaticAcceptedEngineGateway(), runtimeRole = role)
            try {
                return use(jdk.address.port, netty.port)
            } finally {
                netty.stop()
            }
        } finally {
            jdk.stop(0)
        }
    }

    @Test
    fun bothWebServersGiveTheSameAnswers() = withBothServers(PlatformRuntimeRole.Api) { jdk, netty ->
        val requests = orderRequests + readRequests + legacyRequests + adminRequests
        assertEquals(answers(jdk, requests).joinToString("\n"), answers(netty, requests).joinToString("\n"))
    }

    @Test
    fun ordersOnlyComeInAtTheApiAndEveryRoleAnswersReads() {
        for (role in listOf(PlatformRuntimeRole.Projector, PlatformRuntimeRole.Materializer)) {
            withBothServers(role) { jdk, netty ->
                for (port in listOf(jdk, netty)) {
                    for ((method, path) in orderRequests + legacyRequests) {
                        assertEquals(404, requestWithHeaders(method, port, path, apiReadHeaders()).status, "$role $method $path")
                    }
                    assertEquals(200, get(port, "/api/v1/orders/current?participantId=participant-1", apiReadHeaders()).status)
                }
                val requests = readRequests + adminRequests
                assertEquals(answers(jdk, requests).joinToString("\n"), answers(netty, requests).joinToString("\n"))
            }
        }
    }

    @Test
    fun aRouteAnswersItsOwnPathAndMethod() {
        val table = PlatformRouteTable {
            get("/orders") { PlatformHotPathResponse(200, "all") }
            get("/orders/") { request -> PlatformHotPathResponse(200, request.pathBelow("/orders/")) }
            post("/orders/submit") { PlatformHotPathResponse(200, "submitted") }
        }
        fun answer(method: String, path: String) =
            table.handle(PlatformHotPathRequest(method, path, null, Headers()))?.let { "${it.status} ${it.body}" }

        assertEquals("200 all", answer("GET", "/orders"))
        assertEquals("200 o-1", answer("GET", "/orders/o-1/"))
        assertEquals("200 submitted", answer("POST", "/orders/submit"))
        assertEquals("405 ", answer("GET", "/orders/submit"))
        assertNull(answer("GET", "/ordersandmore"))
        assertFailsWith<IllegalArgumentException> {
            PlatformRouteTable { repeat(2) { get("/orders") { PlatformHotPathResponse(200) } } }
        }
    }

    @Test
    fun aRequestFromAnUnknownAddressIsNotFromThisMachine() {
        val server = PlatformHttpServer(
            port = 0,
            api = PlatformApi(OrderApplicationService(StaticAcceptedEngineGateway(), InMemoryRuntimePersistence())),
            boundary = ExternalApiBoundary(),
            idempotencyStore = InMemoryIdempotencyStore(),
            idempotencyRetentionPolicy = DefaultIdempotencyRetentionPolicy(),
            internalHttpExposureMode = InternalHttpExposureMode.LocalOnly
        )
        fun status(address: String?) = server.handleHotPathRequest(
            PlatformHotPathRequest("GET", "/internal/boundary/price-collars", null, Headers(), remoteAddress = address)
        )?.status

        assertEquals(403, status(null))
        assertEquals(403, status("203.0.113.10"))
        assertEquals(200, status("127.0.0.1"))
    }
}
