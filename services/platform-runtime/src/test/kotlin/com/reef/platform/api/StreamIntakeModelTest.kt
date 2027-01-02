package com.reef.platform.api

import com.reef.platform.application.OrderApplicationService
import com.reef.platform.domain.RoleDefinition
import com.reef.platform.infrastructure.json.JsonCodec
import com.reef.platform.infrastructure.persistence.InMemoryRuntimePersistence
import com.sun.net.httpserver.Headers
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Randomised tests of fast path intake. Every run is decided by its seed, and short
 * runs come first, so a failure names a seed and a short list of steps.
 * To try more: INTAKE_MODEL_RUNS=100000 ./gradlew test --tests '*StreamIntakeModelTest'
 */
class StreamIntakeModelTest : PlatformHttpBoundaryTestSupport() {
    private val runs = System.getenv("INTAKE_MODEL_RUNS")?.toInt() ?: 2_000

    private enum class Broker { Confirms, Refuses, NeverGetsIt, StaysSilent }

    /** The broker: what reached the stream, and what has not been confirmed yet. */
    private class Stream : StreamCommandPublisher, AsyncStreamCommandPublisher {
        var behaviour = Broker.Confirms
        val bodies = mutableListOf<String>()
        val envelopes = mutableListOf<StreamCommandEnvelope>()
        val unconfirmed = mutableListOf<Pair<StreamCommandEnvelope, CompletableFuture<StreamPublishAck>>>()

        override fun publish(envelope: StreamCommandEnvelope): StreamPublishAck = publishAsync(envelope).join()

        override fun publishAsync(envelope: StreamCommandEnvelope): CompletableFuture<StreamPublishAck> {
            if (behaviour == Broker.Refuses) return CompletableFuture.failedFuture(IllegalStateException("broker refused"))
            if (behaviour == Broker.NeverGetsIt) {
                return CompletableFuture.failedFuture(StreamCommandNotSentException(IllegalStateException("broker not known")))
            }
            val reply = CompletableFuture<StreamPublishAck>()
            unconfirmed.add(envelope to reply)
            if (behaviour == Broker.Confirms) confirm(unconfirmed.lastIndex)
            return reply
        }

        fun confirm(index: Int): StreamCommandEnvelope {
            val (envelope, reply) = unconfirmed.removeAt(index)
            bodies.add(envelope.payloadJson)
            envelopes.add(envelope)
            reply.complete(StreamPublishAck("REEF_COMMANDS", bodies.size.toLong()))
            return envelope
        }

        /** Whether the engine has this very request, or may still get it. */
        fun mayHave(client: String, route: String, key: String, body: String) = (envelopes + unconfirmed.map { it.first }).any {
            it.clientId == client && it.route == route && it.idempotencyKey == key && it.payloadJson == body
        }
    }

    private fun intake(
        stream: Stream,
        store: StreamCommandIntakeStore,
        orders: OrderApplicationService = OrderApplicationService(EchoOrderEngineGateway(), InMemoryRuntimePersistence().also {
            seedOrderReferenceData(it)
            seedOrderAuthorization(it, "bot-capture-1")
        }),
        halted: () -> Boolean = { false }
    ): (String, String, String, String) -> PlatformHotPathResponse? {
        val server = PlatformHttpServer(
            port = 0,
            runtimeRole = PlatformRuntimeRole.Api,
            api = PlatformApi(orders),
            boundary = ExternalApiBoundary(),
            idempotencyStore = InMemoryIdempotencyStore(),
            idempotencyRetentionPolicy = DefaultIdempotencyRetentionPolicy(),
            commandProcessingMode = CommandProcessingMode.StreamAck,
            commandCircuitBreakerCheck = object : CommandCircuitBreakerCheck {
                override fun evaluate(request: CommandCircuitBreakerRequest) =
                    if (halted()) BoundaryError(423, "HALTED", "trading is halted") else null
            },
            streamCommandIntakeStore = store,
            streamCommandPublisher = stream,
            streamCommandPublishResponseTimeoutMs = 0L
        )
        return { route, client, key, body ->
            val headers = Headers().apply { add("X-Client-Id", client); add("Idempotency-Key", key) }
            val request = PlatformHotPathRequest("POST", route, null, headers, body = body)
            // No answer yet means the broker is silent; the client gives up waiting.
            server.handleHotPathRequestAsync(request).getNow(null)
        }
    }

    // ---- what a client may rely on ----

    /** What intake should remember, as plainly as it can be written. */
    private class Model(private val limit: Int) {
        class Entry(val key: String, val commandId: String, val body: String, var published: Boolean = false)

        private val entries = mutableListOf<Entry>()

        fun find(key: String, commandId: String) =
            entries.find { it.key == key } ?: entries.find { it.commandId == commandId }

        /** The same request again: it was allowed when it first came in, and that stands. */
        fun isRepeat(key: String, commandId: String) = entries.any { it.key == key && it.commandId == commandId }

        fun hasSeen(commandId: String) = entries.any { it.commandId == commandId }

        fun remember(entry: Entry) {
            entries.add(entry)
            if (limit > 0 && entries.size > limit) entries.removeAt(0)
        }

        fun confirmed(commandId: String) {
            entries.find { it.commandId == commandId }?.published = true
        }
    }

    @Test
    fun retriesConflictsRoleChangesAndBrokerFailuresAgreeWithTheModel() {
        repeat(runs) { seed ->
            val random = Random(seed)
            val limit = listOf(0, 0, 2, 5).random(random)
            val stream = Stream()
            val persistence = InMemoryRuntimePersistence().also { seedOrderReferenceData(it); seedOrderAuthorization(it, "bot-capture-1") }
            val orders = OrderApplicationService(EchoOrderEngineGateway(), persistence)
            var halted = false
            val send = intake(stream, InMemoryStreamCommandIntakeStore(limit, if (limit == 0) 4 else 1), orders) { halted }
            val model = Model(limit)
            var allowed = setOf("submit", "cancel", "modify")
            val steps = mutableListOf("remembers ${if (limit == 0) "everything" else "$limit commands"}")

            repeat(1 + seed * 40 / runs) {
                if (stream.unconfirmed.isNotEmpty() && random.nextInt(4) == 0) {
                    val late = stream.confirm(random.nextInt(stream.unconfirmed.size))
                    model.confirmed(late.commandId)
                    steps.add("the broker confirms ${late.commandId} late")
                    return@repeat
                }
                if (random.nextInt(8) == 0) {
                    allowed = listOf("submit", "cancel", "modify").filter { random.nextInt(4) != 0 }.toSet()
                    orders.createRole(RoleDefinition("order_trader", allowed.map { "order.$it" }))
                    steps.add("the trader may now $allowed")
                    return@repeat
                }
                if (random.nextInt(8) == 0) {
                    halted = !halted
                    steps.add(if (halted) "trading is halted" else "trading goes on")
                    return@repeat
                }
                val client = listOf("client-1", "client-2").random(random)
                val key = "key-${random.nextInt(4)}"
                val number = random.nextInt(4)
                val commandId = "cmd-$number"
                // Clients may misuse an id for two different commands, which intake can only
                // notice while it remembers the first. So not when it forgets.
                val variant = if (limit == 0) random.nextInt(3) else number
                val route = listOf("submit", "cancel", "modify")[variant % 3]
                val body = body(route, commandId, "ord-${if (limit == 0) random.nextInt(2) else 1}")
                stream.behaviour = Broker.entries.random(random)
                steps.add("$client sends $route $commandId (body ${body.hashCode()}) with $key; broker ${stream.behaviour}")

                val sentBefore = stream.bodies.size + stream.unconfirmed.size
                val path = "/api/v1/orders/$route"
                val response = send(path, client, key, body)
                val sent = stream.bodies.size + stream.unconfirmed.size - sentBefore

                val repeated = model.isRepeat("$client $route $key", commandId)
                val refused = route !in allowed && !repeated
                val seen = model.hasSeen(commandId)
                val known = model.find("$client $route $key", commandId)
                if (known == null && !refused && !halted) model.remember(Model.Entry("$client $route $key", commandId, body))
                val (status: Int?, publishes: Int) = when {
                    halted -> (if (seen) 503 else 423) to 0
                    refused -> (if (seen) 503 else 403) to 0
                    known != null && known.body != body -> 409 to 0
                    known != null && known.published -> 202 to 0
                    stream.behaviour == Broker.Confirms -> 202 to 1
                    stream.behaviour == Broker.Refuses || stream.behaviour == Broker.NeverGetsIt -> 503 to 0
                    else -> null to 1
                }
                if (status == 202) model.confirmed(commandId)
                val story = { "seed $seed:\n  " + steps.joinToString("\n  ") + "\n  -> ${response ?: "no answer"}" }
                assertEquals(status, response?.status, story())
                assertEquals(publishes, sent, "times published, " + story())
                // The promise behind 202, whatever the model says.
                if (response?.status == 202) assertTrue(body in stream.bodies, "accepted but never published, " + story())
                // And the one behind every other answer. (A store with a limit may have forgotten the first copy.)
                val saysNotPlaced = response != null && response.status != 202 && response.status != 409 &&
                    "COMMAND_OUTCOME_UNKNOWN" !in response.body
                if (saysNotPlaced && limit == 0) {
                    assertTrue(!stream.mayHave(client, path, key, body), "refused, but the engine may have it, " + story())
                }
                if (response?.status == 503 && known == null && stream.behaviour == Broker.NeverGetsIt) {
                    assertTrue("COMMAND_NOT_PLACED" in response.body, "the client could have been told, " + story())
                }
            }
        }
    }

    /** Many callers racing with the same few commands: each one is let through once. */
    @Test
    fun racingCallersReserveEachCommandOnce() {
        val pool = Executors.newFixedThreadPool(8)
        try {
            repeat(runs / 10) { seed ->
                val store = InMemoryStreamCommandIntakeStore(0, 4)
                val results = (0 until 8).map { caller ->
                    pool.submit<List<Pair<String, StreamCommandReservation>>> {
                        val random = Random(seed * 8 + caller)
                        List(40) {
                            val commandId = "cmd-${random.nextInt(5)}"
                            val request = StreamCommandEnvelopeBuilder.fromRequest(
                                "client-1", "", "/api/v1/orders/submit", "key-${random.nextInt(5)}", body("submit", commandId, "ord-1")
                            )
                            val envelope = (request as EitherBoundaryError.Envelope).envelope
                            commandId to store.reserve(envelope, envelope.reference("REEF_COMMANDS"))
                        }
                    }
                }.flatMap { it.get(10, TimeUnit.SECONDS) }
                val reserved = results.filter { it.second is StreamCommandReservation.Reserved }.groupingBy { it.first }.eachCount()
                assertTrue(reserved.values.all { it == 1 }, "seed $seed: $reserved")
                results.forEach { (commandId, result) ->
                    if (result is StreamCommandReservation.Replay) assertEquals(commandId, result.reference.commandId, "seed $seed")
                }
            }
        } finally {
            pool.shutdownNow()
        }
    }

    // ---- what the engine may rely on ----

    /**
     * Whatever a client sends, it gets an answer, and what is let through means the same
     * to the engine as it did to intake. The engine reads the original text (see
     * internal/domain in the matching engine): every field is a JSON string, and side and
     * timeInForce are compared exactly.
     */
    @Test
    fun whatIntakeAcceptsTheEngineReadsTheSameWay() {
        val odd = listOf(
            "null", "true", "7", "-1", "1.5", "1e3", "[]", "{}", "\"\"", "\" \"", "\"buy\"", "\"ioc\"", "\"Day\"", "\"limit\"",
            "\"0\"", "\"-3\"", "\"1e3\"", "\"99999999999999999999\"", "\"a.b\"", "\"\\u0000\"", "\"\\ud800\"", "\"é\"", "\"|\"",
            "\"2026-13-01T00:00:00Z\"", "\"run-9\"", "\"${"x".repeat(300)}\""
        )
        val stream = Stream()
        val send = intake(stream, InMemoryStreamCommandIntakeStore(0, 4))
        var accepted = 0
        repeat(runs * 5) { seed ->
            val random = Random(seed)
            val route = listOf("submit", "cancel", "modify").random(random)
            val fields = JsonCodec.parseObject(body(route, "cmd-$seed", "ord-$seed")).let { json ->
                json.fieldNames().associateWithTo(linkedMapOf()) { json.raw(it) }
            }
            repeat(random.nextInt(3)) {
                val name = (fields.keys + "scenarioRunId" + "surprise").random(random)
                if (random.nextInt(4) == 0) fields.remove(name) else fields[name] = odd.random(random)
            }
            var body = fields.entries.joinToString(",", "{", "}") { (name, value) -> "\"$name\":$value" }
            if (random.nextInt(5) == 0) body = scribble(body, random)

            val before = stream.envelopes.size
            val response = send("/api/v1/orders/$route", "client-1", "key-$seed", body)!!
            JsonCodec.parseObject(response.body)
            // Two runs can make the same odd command id: 409, a replay if the rest is the same too, or "outcome unknown"
            // where a new command would be refused.
            val seenBefore = response.status == 503 && "COMMAND_OUTCOME_UNKNOWN" in response.body
            assertTrue(seenBefore || response.status in setOf(202, 400, 403, 409), "seed $seed: ${response.status} ${response.body}\n$body")
            if (response.status != 202) {
                assertEquals(before, stream.envelopes.size, "refused but published, seed $seed\n$body")
                return@repeat
            }
            accepted++
            val envelope = stream.envelopes.last().takeIf { it.idempotencyKey == "key-$seed" } ?: return@repeat
            val payload = com.fasterxml.jackson.databind.ObjectMapper().readTree(envelope.payloadJson)
            val story = "seed $seed was accepted:\n$body"
            engineFields.filter { payload.hasNonNull(it) }.forEach { name ->
                assertTrue(payload[name].isTextual, "$name is not text, so the engine cannot read it; $story")
                val text = payload[name].asText()
                assertTrue(text.length <= 128 && text.none { it.isISOControl() || it.isSurrogate() }, "$name cannot be stored; $story")
            }
            assertEquals(envelope.runId, payload.path("runId").asText(), "runId; $story")
            assertEquals(envelope.commandId, payload.path("commandId").asText(), "commandId; $story")
            if (route == "submit") {
                assertTrue(payload["side"].asText() in setOf("BUY", "SELL"), "side; $story")
                assertTrue(payload["timeInForce"].asText() in setOf("DAY", "IOC"), "timeInForce; $story")
            }
        }
        assertTrue(accepted > runs, "only $accepted accepted; the inputs are too wild to test much")
    }

    private val engineFields = listOf(
        "commandId", "traceId", "causationId", "correlationId", "actorId", "occurredAt", "orderId", "clientOrderId", "runId",
        "venueSessionId", "instrumentId", "participantId", "accountId", "side", "orderType", "quantityUnits", "limitPrice",
        "currency", "timeInForce", "reason"
    )

    private fun body(route: String, commandId: String, orderId: String) = when (route) {
        "submit" -> validSubmitBody(commandId, "trace-1", orderId, extra = streamRoutingExtra())
        "cancel" -> validCancelBody(commandId, "trace-1", orderId)
        else -> validModifyBody(commandId, "trace-1", orderId)
    }

    /** Cuts out, repeats or replaces a piece of the text. */
    private fun scribble(text: String, random: Random): String {
        val from = random.nextInt(text.length)
        val to = (from + random.nextInt(12)).coerceAtMost(text.length)
        val piece = when (random.nextInt(3)) {
            0 -> ""
            1 -> text.substring(from, to).repeat(2)
            else -> String(CharArray(to - from) { random.nextInt(0x3000).toChar() })
        }
        return text.replaceRange(from, to, piece)
    }
}
