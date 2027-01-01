package reef.intake

import io.kotest.property.Arb
import io.kotest.property.arbitrary.boolean
import io.kotest.property.arbitrary.choice
import io.kotest.property.arbitrary.enum
import io.kotest.property.arbitrary.int
import io.kotest.property.arbitrary.list
import io.kotest.property.arbitrary.map
import io.kotest.property.checkAll
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking

/** How the engine and the network between behave. */
private enum class Link { WORKS, LOSES_THE_REPLY, UNREACHABLE }

/** An engine that keeps the contract: a repeated command gets its first answer. */
private class FakeEngine : Engine {
    var link = Link.WORKS
    val ran = HashMap<CommandId, Command>()

    override fun send(command: Command): Response {
        if (link == Link.UNREACHABLE) throw EngineUnavailable()
        val first = ran.getOrPut(command.id) { command }
        assertTrue(first.sameEffect(command), "intake sent two different commands as ${command.id}")
        if (link == Link.LOSES_THE_REPLY) throw EngineUnavailable()
        return Response(200, """{"accepted":{"orderId":"${first["orderId"]}"}}""")
    }
}

private sealed interface Step
private data class Send(val command: Int, val key: Int, val changed: Boolean) : Step
private data class SetLink(val link: Link) : Step
private data object GrantPermission : Step
/** Reference data can change between two attempts at the same command. */
private data class MoveAccount(val away: Boolean) : Step
private data object Restart : Step

private val steps: Arb<List<Step>> = Arb.list(
    Arb.choice<Step>(
        Arb.int(0..3).map { Send(it, 0, false) },
        Arb.int(0..15).map { Send(it % 4, it / 4, false) },
        Arb.int(0..3).map { Send(it, 1, true) },
        Arb.enum<Link>().map { SetLink(it) },
        Arb.int(0..0).map { GrantPermission },
        Arb.boolean().map { MoveAccount(it) },
        Arb.int(0..0).map { Restart },
    ),
    1..40,
)

private fun body(n: Int, quantity: Int) = """{"commandId":"c$n","traceId":"t","correlationId":"r","actorId":"actor$n",
    "occurredAt":"2026-01-02T03:04:05Z","orderId":"o$n","instrumentId":"ACME","participantId":"p","accountId":"a",
    "side":"BUY","orderType":"LIMIT","quantityUnits":"$quantity","limitPrice":"10","currency":"USD","timeInForce":"DAY"}"""

private class World(private val dir: Path) : AutoCloseable {
    val engine = FakeEngine()
    private var journals = emptyList<Journal>()
    lateinit var reference: Reference
    lateinit var service: IntakeService

    init {
        start()
        reference.put("instruments", mapOf("instrumentId" to "ACME"))
        reference.put("participants", mapOf("participantId" to "p"))
        reference.put("accounts", mapOf("accountId" to "a", "participantId" to "p"))
        reference.put("roles", mapOf("roleId" to "trader", "permissions" to "order.submit"))
    }

    fun start() {
        close()
        val referenceJournal = Journal(dir.resolve("reference.jsonl"))
        val commands = Journal(dir.resolve("commands.jsonl"))
        journals = listOf(referenceJournal, commands)
        reference = Reference(referenceJournal)
        service = IntakeService(commands, reference, engine)
    }

    override fun close() = journals.forEach { it.close() }
}

class IntakeServiceStateTest {
    @Test
    fun `answers are honest and stay the same through lost replies, outages and restarts`(): Unit = runBlocking {
        checkAll(400, steps) { run ->
            val dir = Files.createTempDirectory("intake")
            World(dir).use { world ->
                val answered = HashMap<Int, Response>()
                val meaning = HashMap<Int, Int>() // command -> quantity of its first attempt
                for (step in run) {
                    when (step) {
                        is SetLink -> world.engine.link = step.link
                        Restart -> world.start()
                        GrantPermission -> for (n in 0..3) {
                            world.reference.put("actor-roles", mapOf("actorId" to "actor$n", "roleId" to "trader"))
                        }
                        is MoveAccount -> world.reference.put("accounts",
                            mapOf("accountId" to "a", "participantId" to if (step.away) "q" else "p"))
                        is Send -> {
                            val n = step.command
                            val quantity = if (step.changed) 2 else 1
                            val response = world.service.handle(
                                "client", Action.SUBMIT, "key-$n-${step.key}", body(n, quantity))
                            // A command id means what its first attempt said, and nothing else.
                            val otherContent = meaning.getOrPut(n) { quantity } != quantity
                            assertEquals(otherContent, response.status == 409, "c$n: ${response.body}")
                            val ran = world.engine.ran[CommandId("", "p", "c$n")]
                            when (response.status) {
                                200 -> {
                                    val refused = "rejected" in response.body
                                    assertEquals(!refused, ran != null, "answer ${response.body}, engine ran: $ran")
                                    val before = answered.putIfAbsent(n, response)
                                    if (before != null) assertEquals(before, response, "the answer for c$n changed")
                                }
                                503 -> assertTrue(n !in answered, "c$n was answered and is now unknown")
                                409 -> {}
                                else -> error("unexpected ${response.status}: ${response.body}")
                            }
                        }
                    }
                }
            }
            dir.toFile().deleteRecursively()
        }
    }
}
