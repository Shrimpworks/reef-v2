package reef.intake

/** Why intake refused a command without sending it to the engine. */
data class Refusal(val code: String, val reason: String)

/** Instruments, accounts and permissions, kept in their own journal. */
class Reference(private val journal: Journal) {
    private val instruments = HashMap<String, String>()   // id -> quote currency
    private val participants = HashSet<String>()
    private val accounts = HashMap<String, String>()      // id -> participant
    private val roles = HashMap<String, Set<String>>()    // role -> permissions
    private val actorRoles = HashMap<String, MutableSet<String>>()

    init {
        journal.entries.forEach { entry ->
            val fields = entry.properties().associate { it.key to it.value.textValue() }
            apply(fields.getValue("kind"), fields)
        }
    }

    /** Validates, stores and applies one record. */
    @Synchronized
    fun put(kind: String, fields: Map<String, String>) {
        fun need(name: String) = fields[name]?.takeIf { it.isNotBlank() } ?: throw BadRequest("missing required field: $name")
        when (kind) {
            "instruments" -> {
                need("instrumentId")
                if (!validCurrency(fields["quoteCurrency"] ?: "USD")) throw BadRequest("invalid quote currency")
            }
            "participants" -> need("participantId")
            "accounts" -> { need("accountId"); need("participantId") }
            "roles" -> { need("roleId"); need("permissions") }
            "actor-roles" -> { need("actorId"); need("roleId") }
            else -> throw BadRequest("unknown reference kind: $kind")
        }
        val entry = json.createObjectNode().put("kind", kind)
        fields.forEach { (name, value) -> if (name != "kind") entry.put(name, value) }
        journal.append(entry)
        apply(kind, fields)
    }

    private fun apply(kind: String, f: Map<String, String>) {
        when (kind) {
            "instruments" -> instruments[f.getValue("instrumentId")] = f["quoteCurrency"] ?: "USD"
            "participants" -> participants.add(f.getValue("participantId"))
            "accounts" -> accounts[f.getValue("accountId")] = f.getValue("participantId")
            "roles" -> roles[f.getValue("roleId")] = f.getValue("permissions").split(',').map { it.trim() }.toSet()
            "actor-roles" -> actorRoles.getOrPut(f.getValue("actorId")) { HashSet() }.add(f.getValue("roleId"))
        }
    }

    @Synchronized
    fun quoteCurrency(instrumentId: String): String? = instruments[instrumentId]

    /** Null when the command may go to the engine. */
    @Synchronized
    fun refusal(command: Command): Refusal? {
        val permitted = actorRoles[command["actorId"]].orEmpty()
            .flatMap { roles[it].orEmpty() }
            .any { it == command.action.permission || it == "admin.superuser" }
        if (!permitted) {
            return Refusal("AUTHORIZATION_ERROR", "actorId missing permission ${command.action.permission}")
        }
        if (command.action != Action.SUBMIT) return null
        val problem = when {
            command["instrumentId"] !in instruments -> "instrumentId does not exist"
            command["participantId"] !in participants -> "participantId does not exist"
            command["accountId"] !in accounts -> "accountId does not exist"
            accounts[command["accountId"]] != command["participantId"] -> "accountId does not belong to participantId"
            else -> return null
        }
        return Refusal("REFERENCE_DATA_ERROR", problem)
    }
}
