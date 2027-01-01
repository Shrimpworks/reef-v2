package reef.intake

import com.fasterxml.jackson.core.StreamReadFeature
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.json.JsonMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import java.math.BigDecimal
import java.time.Instant
import java.util.Currency

val json: JsonMapper = JsonMapper.builder()
    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    .build()

class BadRequest(message: String) : RuntimeException(message)

private val common = listOf("commandId", "traceId", "correlationId", "actorId", "occurredAt", "orderId",
    "instrumentId", "participantId", "accountId")
private val optional = setOf("causationId", "runId", "venueSessionId", "clientOrderId")

// How and when it was delivered: two attempts at one command may differ here. The actor may
// not, because permission is checked once, against the actor of the first attempt.
private val delivery = setOf("traceId", "causationId", "correlationId", "occurredAt")

enum class Action(val path: String, val permission: String, extra: List<String>) {
    SUBMIT("submit", "order.submit",
        listOf("side", "orderType", "quantityUnits", "limitPrice", "currency", "timeInForce")),
    CANCEL("cancel", "order.cancel", listOf("runId", "venueSessionId", "reason")),
    MODIFY("modify", "order.modify", listOf("runId", "venueSessionId", "quantityUnits", "limitPrice"));

    val required = common + extra
    val allowed = required.toSet() + optional
}

/** A command id belongs to one participant in one run, as in the engine. */
data class CommandId(val runId: String, val participantId: String, val commandId: String)

data class Command(val action: Action, val fields: Map<String, String>) {
    operator fun get(name: String): String = fields[name].orEmpty()

    val id: CommandId get() = CommandId(this["runId"], this["participantId"], this["commandId"])

    fun sameEffect(other: Command): Boolean =
        action == other.action && fields.filterKeys { it !in delivery } == other.fields.filterKeys { it !in delivery }

    companion object {
        /** Parses a request body, or says what is wrong with it. */
        fun parse(action: Action, body: String): Command {
            val fields = parseFields(body)
            fields.keys.firstOrNull { it !in action.allowed }?.let { throw BadRequest("unknown field: $it") }
            action.required.firstOrNull { fields[it].isNullOrBlank() }
                ?.let { throw BadRequest("missing required field: $it") }
            if (runCatching { Instant.parse(fields.getValue("occurredAt")) }.isFailure) {
                throw BadRequest("occurredAt must be RFC 3339")
            }
            for (name in listOf("quantityUnits", "limitPrice")) {
                val value = fields[name] ?: continue
                // toLong alone also takes a sign and non-ASCII digits.
                if (!value.all { it in '0'..'9' } || (value.toLongOrNull() ?: 0) <= 0) {
                    throw BadRequest("$name must be a positive integer")
                }
            }
            if (action == Action.SUBMIT) {
                oneOf(fields, "side", "BUY", "SELL")
                oneOf(fields, "orderType", "LIMIT")
                oneOf(fields, "timeInForce", "DAY", "IOC")
                if (!validCurrency(fields.getValue("currency"))) throw BadRequest("invalid quote currency")
            }
            return Command(action, fields)
        }

        private fun oneOf(fields: Map<String, String>, name: String, vararg values: String) {
            if (fields[name] !in values) throw BadRequest("$name must be one of ${values.joinToString()}")
        }
    }
}

fun validCurrency(code: String): Boolean =
    code != "XXX" && runCatching { Currency.getInstance(code).currencyCode == code }.getOrDefault(false)

/** A flat JSON object whose values are all strings. */
fun parseFields(body: String): Map<String, String> {
    val node = runCatching { json.readTree(body) }.getOrNull() as? ObjectNode
        ?: throw BadRequest("body must be a JSON object")
    return node.properties().associate { (name, value) ->
        if (!value.isTextual) throw BadRequest("$name must be a string")
        name to value.textValue()
    }
}
