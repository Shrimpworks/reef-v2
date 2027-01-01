package reef.intake

data class Response(val status: Int, val body: String)

/** The engine's answer could not be obtained. The command may or may not have run. */
class EngineUnavailable(cause: Throwable? = null) : RuntimeException(cause)

/** The engine side of the contract. Sending the same command again is safe. */
fun interface Engine {
    fun send(command: Command): Response
}

fun error(status: Int, code: String, message: String): Response =
    Response(status, json.writeValueAsString(mapOf("code" to code, "message" to message)))

fun rejection(command: Command, refusal: Refusal): Response = Response(200, json.writeValueAsString(mapOf(
    "rejected" to mapOf(
        "eventId" to "evt-reject-intake-${command["commandId"]}",
        "orderId" to command["orderId"],
        "code" to refusal.code,
        "reason" to refusal.reason,
        "occurredAt" to command["occurredAt"],
    ),
    "executions" to emptyList<Any>(),
    "trades" to emptyList<Any>(),
)))

private data class Key(val clientId: String, val action: Action, val idempotencyKey: String)

private class Entry(val command: Command) {
    @Volatile var answer: Response? = null
}

/**
 * Accepts commands and remembers what became of them.
 *
 * The rules: a command is on disk before it is sent; once it may have reached
 * the engine it is only ever resent, never refused; and an answer, once given,
 * is given again for as long as the journal exists.
 */
class IntakeService(private val journal: Journal, private val reference: Reference, private val engine: Engine) {
    private val entries = HashMap<CommandId, Entry>()
    private val keys = HashMap<Key, CommandId>()

    init {
        for (record in journal.entries) {
            val command = Command(Action.valueOf(record["action"].textValue()), parseFields(record["command"].textValue()))
            if (record["type"].textValue() == "received") {
                entries[command.id] = Entry(command)
                keys[Key(record["clientId"].textValue(), command.action, record["key"].textValue())] = command.id
            }
            record["status"]?.let { entries.getValue(command.id).answer = Response(it.intValue(), record["response"].textValue()) }
        }
    }

    fun handle(clientId: String, action: Action, idempotencyKey: String, body: String): Response {
        val command = try {
            Command.parse(action, body)
        } catch (bad: BadRequest) {
            return error(400, "VALIDATION_ERROR", bad.message!!)
        }
        val entry = synchronized(this) {
            val key = Key(clientId, action, idempotencyKey)
            val keyed = keys[key]
            if (keyed != null && keyed != command.id) {
                return error(409, "IDEMPOTENCY_KEY_REUSED", "this key belongs to another command")
            }
            entries[command.id]?.also {
                if (!it.command.sameEffect(command)) {
                    return error(409, "COMMAND_ID_CONFLICT", "commandId was already used for a different command")
                }
            } ?: receive(key, command)
        }
        entry.answer?.let { return it }
        synchronized(entry) {
            entry.answer?.let { return it }
            val response = try {
                engine.send(entry.command)
            } catch (_: EngineUnavailable) {
                return error(503, "OUTCOME_UNKNOWN", "no answer from the engine; send the same command again")
            }
            journal.append(record("answered", entry.command).put("status", response.status).put("response", response.body))
            entry.answer = response
            return response
        }
    }

    // A new command. If intake refuses it, that is decided and written in the
    // same line, so a crash can never leave it looking like one still to be sent.
    private fun receive(key: Key, command: Command): Entry {
        val entry = Entry(command)
        val quote = reference.quoteCurrency(command["instrumentId"])
        if (command.action == Action.SUBMIT && quote != null && quote != command["currency"]) {
            // A bad request, not a decision about the order: nothing is recorded.
            entry.answer = error(400, "CURRENCY_MISMATCH", "currency differs from instrument quote currency")
            return entry
        }
        val record = record("received", command).put("clientId", key.clientId).put("key", key.idempotencyKey)
        reference.refusal(command)?.let {
            val answer = rejection(command, it)
            record.put("status", answer.status).put("response", answer.body)
            entry.answer = answer
        }
        journal.append(record)
        entries[command.id] = entry
        keys[key] = command.id
        return entry
    }

    private fun record(type: String, command: Command) = json.createObjectNode()
        .put("type", type).put("action", command.action.name).put("command", json.writeValueAsString(command.fields))
}
