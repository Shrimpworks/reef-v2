package reef.intake

import io.kotest.property.Arb
import io.kotest.property.arbitrary.element
import io.kotest.property.arbitrary.list
import io.kotest.property.arbitrary.map
import io.kotest.property.arbitrary.string
import io.kotest.property.checkAll
import kotlin.test.Test
import kotlinx.coroutines.runBlocking

class CommandTest {
    private fun parsesOrRefuses(body: String) {
        for (action in Action.entries) {
            try {
                Command.parse(action, body)
            } catch (_: BadRequest) {
                // the only way parsing may fail
            }
        }
    }

    @Test
    fun `any text is parsed or refused as a bad request`(): Unit = runBlocking {
        checkAll(3000, Arb.string(0..200)) { parsesOrRefuses(it) }
    }

    @Test
    fun `any mix of real field names and odd values is parsed or refused`(): Unit = runBlocking {
        val names = Arb.element(Action.SUBMIT.allowed.toList() + "reason" + "extra")
        val values = Arb.element(
            "\"1\"", "\"-1\"", "\"99999999999999999999\"", "1", "null", "{}", "[]", "\"\"", "\"BUY\"",
            "\"USD\"", "\"XXX\"", "\"2026-01-02T03:04:05Z\"", "\"\\u0000\"")
        val fields = Arb.list(Arb.element(0).map { Unit }, 0..25)
        checkAll(3000, fields, Arb.list(names, 25..25), Arb.list(values, 25..25)) { count, name, value ->
            parsesOrRefuses(count.indices.joinToString(",", "{", "}") { "\"${name[it]}\":${value[it]}" })
        }
    }
}
