package com.reef.platform.api

import com.reef.platform.application.OrderApplicationService
import com.reef.platform.domain.Account
import com.reef.platform.domain.ActorRoleBinding
import com.reef.platform.domain.Instrument
import com.reef.platform.domain.Participant
import com.reef.platform.domain.Permission
import com.reef.platform.domain.RoleDefinition
import com.reef.platform.infrastructure.persistence.InMemoryRuntimePersistence
import com.reef.platform.infrastructure.persistence.RuntimePersistence
import com.sun.net.httpserver.Headers
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertNull

/** Who may trade, and with what: the fast path refuses what the direct route refuses. */
class StreamIntakeRefusalTest : PlatformHttpBoundaryTestSupport() {
    private val world = InMemoryRuntimePersistence().apply {
        saveInstrument(Instrument("AAPL", "AAPL"))
        for (n in 1..2) {
            saveParticipant(Participant("participant-$n", "Participant $n"))
            saveAccount(Account("account-$n", "participant-$n"))
        }
        val roles = mapOf(
            "trader" to listOf(Permission.ORDER_SUBMIT, Permission.ORDER_CANCEL, Permission.ORDER_MODIFY),
            "canceller" to listOf(Permission.ORDER_CANCEL),
            "superuser" to listOf(Permission.SUPERUSER),
            "viewer" to emptyList()
        )
        roles.forEach { (role, permissions) ->
            saveRole(RoleDefinition(role, permissions))
            saveActorRoleBinding(ActorRoleBinding(role, role))
        }
    }

    private val stream = RecordingStreamCommandPublisher()
    private val store = InMemoryStreamCommandIntakeStore()
    private val log = RecordingBoundaryRejectionLog()
    private val requests = AtomicInteger()

    private fun server(mode: CommandProcessingMode, persistence: RuntimePersistence = world) = PlatformHttpServer(
        port = 0,
        runtimeRole = PlatformRuntimeRole.Api,
        api = PlatformApi(OrderApplicationService(EchoOrderEngineGateway(), persistence)),
        boundary = ExternalApiBoundary(),
        boundaryRejectionLog = log,
        idempotencyStore = InMemoryIdempotencyStore(),
        idempotencyRetentionPolicy = DefaultIdempotencyRetentionPolicy(),
        commandProcessingMode = mode,
        streamCommandIntakeStore = store.takeIf { mode == CommandProcessingMode.StreamAck },
        streamCommandPublisher = stream.takeIf { mode == CommandProcessingMode.StreamAck }
    )

    private fun PlatformHttpServer.send(route: String, body: String, key: String = "key-${requests.incrementAndGet()}"): HttpResponse {
        val headers = Headers().apply { add("X-Client-Id", "client-1"); add("Idempotency-Key", key) }
        val response = handleHotPathRequestAsync(PlatformHotPathRequest("POST", "/api/v1/orders/$route", null, headers, body = body)).get()!!
        return HttpResponse(response.status, response.body)
    }

    private fun body(route: String, id: String, vararg changes: Pair<String, String>): String {
        val body = when (route) {
            "submit" -> validSubmitBody("cmd-$id", "trace-1", "ord-$id", extra = streamRoutingExtra())
            "cancel" -> validCancelBody("cmd-$id", "trace-1", "ord-$id")
            else -> validModifyBody("cmd-$id", "trace-1", "ord-$id")
        }
        return (listOf("actorId" to "trader") + changes).fold(body) { text, (field, value) ->
            text.replace(Regex("\"$field\":\"[^\"]*\""), "\"$field\":\"$value\"")
        }
    }

    /** The code and reason of a refusal, wherever the route puts them; null if the command was let through. */
    private fun refusal(body: String): Pair<String, String>? {
        val json = JsonCodec.parseObject(body)
        if (json.has("rejected")) return json.obj("rejected").let { it.string("code") to it.string("reason") }
        return if (json.has("code")) json.string("code") to json.string("message") else null
    }

    @Test
    fun everyFastEntryGivesTheDirectRoutesAnswer() {
        val direct = server(CommandProcessingMode.SyncResult)
        val fast = server(CommandProcessingMode.StreamAck)
        val jdk = fast.start()
        var refused = 0
        var number = 0
        try {
            for (route in listOf("submit", "cancel", "modify"))
            for (actor in listOf("trader", "canceller", "superuser", "viewer", "nobody"))
            for (instrument in listOf("AAPL", "NOPE"))
            for (participant in listOf("participant-1", "participant-2", "participant-9"))
            for (account in listOf("account-1", "account-2", "account-9"))
            for (currency in listOf("USD", "CAD")) {
                val changes = arrayOf(
                    "actorId" to actor, "instrumentId" to instrument, "participantId" to participant,
                    "accountId" to account, "currency" to currency
                )
                var wanted = refusal(direct.send(route, body(route, "direct-$number", *changes)).body)
                // With both wrong, the direct route names the currency and the fast path the permission.
                if (wanted?.first == "CURRENCY_MISMATCH" && actor !in setOf("trader", "superuser")) {
                    wanted = "AUTHORIZATION_ERROR" to "actorId missing permission order.submit"
                }
                val entries = mutableMapOf<String, (String) -> HttpResponse>(
                    "netty" to { text -> fast.send(route, text) },
                    "jdk" to { text ->
                        post(jdk.address.port, "/api/v1/orders/$route", mapOf("X-Client-Id" to "client-1", "Idempotency-Key" to "jdk-$number"), text)
                    }
                )
                if (route == "submit") entries["line"] = { text ->
                    fast.handleStreamIngressSubmitAsync(text).get().let { HttpResponse(it.status, it.body) }
                }
                entries.forEach { (entry, send) ->
                    val id = "$entry-$number"
                    val published = stream.published.size
                    val response = send(body(route, id, *changes))
                    val story = "$route through $entry by $actor for $instrument $participant $account $currency: $response"
                    assertEquals(wanted, refusal(response.body), story)
                    val status = when (wanted?.first) { null -> 202; "AUTHORIZATION_ERROR" -> 403; else -> 400 }
                    assertEquals(status, response.status, story)
                    assertEquals(if (wanted == null) 1 else 0, stream.published.size - published, "published, $story")
                    if (wanted != null) assertNull(store.findByCommandId("cmd-$id"), "reserved, $story")
                }
                if (wanted != null) refused++
                number++
            }
        } finally {
            jdk.stop(0)
        }
        assertEquals(540, number)
        // Worked out by hand: 180 a route. Two of the actors may submit, and 2 x 2 of their 72 tries name an account of
        // that participant, the instrument and its currency. Three may cancel and two may change, whatever they name.
        assertEquals((180 - 4) + (180 - 3 * 36) + (180 - 2 * 36), refused)
    }

    @Test
    fun aRefusalSaysWhatIsWrong() {
        val fast = server(CommandProcessingMode.StreamAck)
        val cases = listOf(
            Triple("submit", "actorId" to "nobody", "AUTHORIZATION_ERROR" to "actorId missing permission order.submit"),
            Triple("cancel", "actorId" to "nobody", "AUTHORIZATION_ERROR" to "actorId missing permission order.cancel"),
            Triple("modify", "actorId" to "canceller", "AUTHORIZATION_ERROR" to "actorId missing permission order.modify"),
            Triple("submit", "instrumentId" to "NOPE", "REFERENCE_DATA_ERROR" to "instrumentId does not exist"),
            Triple("submit", "participantId" to "participant-9", "REFERENCE_DATA_ERROR" to "participantId does not exist"),
            Triple("submit", "accountId" to "account-9", "REFERENCE_DATA_ERROR" to "accountId does not exist"),
            Triple("submit", "accountId" to "account-2", "REFERENCE_DATA_ERROR" to "accountId does not belong to participantId")
        )
        cases.forEachIndexed { n, (route, change, expected) ->
            assertEquals(expected, refusal(fast.send(route, body(route, "$n", change)).body))
        }
        assertEquals(0, stream.published.size)
        // The direct route keeps refused orders; the fast path notes them where it notes its other refusals.
        val noted = log.records.map { "${it.request.commandId} ${it.guardrailType} ${it.scopeType}:${it.scopeId} ${it.error.code}" }
        assertEquals("cmd-0 authorization ACTOR:nobody AUTHORIZATION_ERROR", noted[0])
        assertEquals("cmd-3 reference-data INSTRUMENT:NOPE REFERENCE_DATA_ERROR", noted[3])
        assertEquals(cases.size, noted.size)
    }

    /** Nothing here looks at bots, and a sender who counts on one being switched off has to hear that. */
    @Test
    fun anOrderThatNamesABotIsRefused() {
        val direct = server(CommandProcessingMode.SyncResult)
        val fast = server(CommandProcessingMode.StreamAck)
        for (field in listOf("botId", "botVersion")) {
            val told = "VALIDATION_ERROR" to "unknown field: $field"
            for (route in listOf("submit", "cancel", "modify")) {
                val order = body(route, "$field-$route").trimEnd().removeSuffix("}") + ""","$field":"bot-1"}"""
                assertEquals(told, refusal(direct.send(route, order).body), "direct $route")
                assertEquals(told, refusal(fast.send(route, order).body), "fast $route")
                if (route == "submit") {
                    val line = fast.handleStreamIngressSubmitAsync(order).get()
                    assertEquals(400 to told.second, line.status to JsonCodec.parseObject(line.body).string("message"), "line")
                }
                assertNull(store.findByCommandId("cmd-$field-$route"))
            }
        }
        assertEquals(0, stream.published.size)
    }

    /** An order that is already in the log stays accepted, so its sender must not hear that it was refused. */
    @Test
    fun aRepeatOfAnAcceptedOrderIsStillAcceptedAfterTheRoleIsWithdrawn() {
        val fast = server(CommandProcessingMode.StreamAck)
        val order = body("submit", "before")
        assertEquals(202, fast.send("submit", order, "key").status)
        world.saveRole(RoleDefinition("trader", emptyList()))
        Thread.sleep(1_100) // roles are remembered for a second

        assertEquals(202, fast.send("submit", order, "key").status)
        assertEquals(1, stream.published.size)
        assertEquals(403, fast.send("submit", body("submit", "after")).status)
        // Not a repeat, so it is not let through. But "refused" would be untrue: the log has a command with this id.
        val otherKey = fast.send("submit", order, "another key")
        assertEquals(503, otherKey.status)
        assertContains(otherKey.body, "COMMAND_OUTCOME_UNKNOWN")
        assertEquals(1, stream.published.size)
    }

    @Test
    fun nothingGetsThroughWhileTheRolesCannotBeRead() {
        var down = true
        val flaky = object : RuntimePersistence by world {
            override fun roles() = if (down) error("database is down") else world.roles()
        }
        val fast = server(CommandProcessingMode.StreamAck, flaky)
        for (route in listOf("submit", "cancel", "modify")) {
            assertEquals(503, fast.send(route, body(route, route), route).status)
            assertNull(store.findByCommandId("cmd-$route"))
        }
        assertEquals(0, stream.published.size)
        down = false
        for (route in listOf("submit", "cancel", "modify")) {
            assertEquals(202, fast.send(route, body(route, route), route).status)
        }
        assertEquals(0, log.records.size, "an outage is not a refusal")
    }
}
