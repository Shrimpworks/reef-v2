package reef.intake

import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class IntakeServiceTest {
    private val dir = Files.createTempDirectory("intake")
    private var sent = 0
    private val reference = Reference(Journal(dir.resolve("reference.jsonl"))).apply {
        put("instruments", mapOf("instrumentId" to "ACME"))
        put("participants", mapOf("participantId" to "p"))
        put("accounts", mapOf("accountId" to "a", "participantId" to "p"))
        put("roles", mapOf("roleId" to "trader", "permissions" to "order.submit"))
        put("actor-roles", mapOf("actorId" to "alice", "roleId" to "trader"))
    }
    private val service = IntakeService(Journal(dir.resolve("commands.jsonl")), reference) {
        sent++
        Response(200, """{"accepted":{}}""")
    }

    private fun body(command: String = "c1", actor: String = "alice", quantity: String = "1") =
        """{"commandId":"$command","traceId":"t","correlationId":"r","actorId":"$actor",
        "occurredAt":"2026-01-02T03:04:05Z","orderId":"o1","instrumentId":"ACME","participantId":"p",
        "accountId":"a","side":"BUY","orderType":"LIMIT","quantityUnits":"$quantity","limitPrice":"10",
        "currency":"USD","timeInForce":"DAY"}"""

    private fun submit(key: String, body: String) = service.handle("client", Action.SUBMIT, key, body)

    @Test
    fun `another actor cannot read or replay a command`() {
        assertEquals(200, submit("k1", body()).status)
        assertEquals(409, submit("k2", body(actor = "mallory")).status)
        assertEquals(1, sent)
    }

    @Test
    fun `an idempotency key belongs to one command`() {
        submit("k1", body())
        assertEquals(409, submit("k1", body(command = "c2")).status)
        assertEquals(1, sent)
    }

    @Test
    fun `numbers are plain positive integers`() {
        for (bad in listOf("0", "-1", "+5", "1.0", "1e3", " 1", "\u0665", "99999999999999999999")) {
            assertFailsWith<BadRequest>(bad) { Command.parse(Action.SUBMIT, body(quantity = bad)) }
        }
    }
}
