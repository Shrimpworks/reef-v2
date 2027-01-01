package com.reef.platform.api

import com.reef.platform.infrastructure.persistence.PostgresBootstrapMode
import com.reef.platform.infrastructure.persistence.PostgresSchemaRequirements
import com.reef.platform.infrastructure.persistence.PostgresSchemaValidator
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.UUID
import javax.sql.DataSource

/** Immutable captured command payload source for canonical projection attribution. */
interface CapturedCommandPayloadLookup {
    fun capturedCommandPayloadJson(commandId: String): String?
}

interface CommandCaptureStore {
    fun reserveReceived(
        clientId: String,
        route: String,
        idempotencyKey: String,
        correlationId: String,
        requestPayload: String
    ): CommandCaptureReceipt {
        captureReceived(clientId, route, idempotencyKey, correlationId, requestPayload)
        return CommandCaptureReceipt.Accepted
    }

    fun captureReceived(
        clientId: String,
        route: String,
        idempotencyKey: String,
        correlationId: String,
        requestPayload: String
    )

    fun markCompleted(
        clientId: String,
        route: String,
        idempotencyKey: String,
        responseStatus: Int,
        responsePayload: String
    )

    fun markFailed(
        clientId: String,
        route: String,
        idempotencyKey: String,
        responseStatus: Int,
        errorClass: String,
        errorMessage: String
    )
}

data class CommandCaptureReceipt(
    val accepted: Boolean,
    val existingCommandStatus: CommandStatusView? = null
) {
    companion object {
        val Accepted = CommandCaptureReceipt(accepted = true)
    }
}

class NoopCommandCaptureStore : CommandCaptureStore {
    override fun captureReceived(
        clientId: String,
        route: String,
        idempotencyKey: String,
        correlationId: String,
        requestPayload: String
    ) {
    }

    override fun markCompleted(
        clientId: String,
        route: String,
        idempotencyKey: String,
        responseStatus: Int,
        responsePayload: String
    ) {
    }

    override fun markFailed(
        clientId: String,
        route: String,
        idempotencyKey: String,
        responseStatus: Int,
        errorClass: String,
        errorMessage: String
    ) {
    }
}

private fun commandIdFromPayloadOrKey(
    clientId: String,
    route: String,
    idempotencyKey: String,
    requestPayload: String
): String {
    val parsedPayload = try {
        JsonCodec.parseObject(requestPayload)
    } catch (_: IllegalArgumentException) {
        null
    }
    return commandIdFromParsedPayloadOrKey(clientId, route, idempotencyKey, parsedPayload)
}

private fun commandIdFromParsedPayloadOrKey(
    clientId: String,
    route: String,
    idempotencyKey: String,
    payload: JsonDocument?
): String {
    val parsedCommandId = payload?.string("commandId").orEmpty()
    if (parsedCommandId.isNotBlank()) return parsedCommandId
    val source = "$clientId|$route|$idempotencyKey"
    return "generated-${UUID.nameUUIDFromBytes(source.toByteArray(StandardCharsets.UTF_8))}"
}

class InMemoryCommandCaptureStore : CommandCaptureStore, CommandStatusLookup, CapturedCommandPayloadLookup {
    private data class CapturedCommand(
        val commandId: String,
        val clientId: String,
        val route: String,
        val idempotencyKey: String,
        val correlationId: String,
        val requestPayload: String,
        val receivedAtEpochSeconds: Long,
        val status: String,
        val responseStatus: Int,
        val responsePayload: String,
        val errorClass: String,
        val errorMessage: String,
        val updatedAtEpochSeconds: Long
    )

    private val records = java.util.concurrent.ConcurrentHashMap<String, CapturedCommand>()

    override fun reserveReceived(
        clientId: String,
        route: String,
        idempotencyKey: String,
        correlationId: String,
        requestPayload: String
    ): CommandCaptureReceipt {
        val now = Instant.now().epochSecond
        val key = key(clientId, route, idempotencyKey)
        val commandId = commandId(clientId, route, idempotencyKey, requestPayload)
        var accepted = false
        records.compute(key) { _, existing ->
            // A 503 means no answer came back, so the same request may be sent again: the engine
            // returns the first result if the lost attempt did arrive.
            val unanswered = existing?.status == "FAILED" && existing.responseStatus == 503
            if (existing == null || (unanswered && existing.requestPayload == requestPayload)) {
                accepted = true
                CapturedCommand(
                    commandId = commandId,
                    clientId = clientId,
                    route = route,
                    idempotencyKey = idempotencyKey,
                    correlationId = correlationId,
                    requestPayload = requestPayload,
                    receivedAtEpochSeconds = now,
                    status = "RECEIVED",
                    responseStatus = 0,
                    responsePayload = "",
                    errorClass = "",
                    errorMessage = "",
                    updatedAtEpochSeconds = now
                )
            } else {
                existing.copy(updatedAtEpochSeconds = now)
            }
        }
        return if (accepted) CommandCaptureReceipt.Accepted else CommandCaptureReceipt(accepted = false)
    }

    override fun captureReceived(
        clientId: String,
        route: String,
        idempotencyKey: String,
        correlationId: String,
        requestPayload: String
    ) {
        reserveReceived(clientId, route, idempotencyKey, correlationId, requestPayload)
    }

    override fun markCompleted(
        clientId: String,
        route: String,
        idempotencyKey: String,
        responseStatus: Int,
        responsePayload: String
    ) {
        val now = Instant.now().epochSecond
        val key = key(clientId, route, idempotencyKey)
        records.computeIfPresent(key) { _, existing ->
            existing.copy(
                status = "COMPLETED",
                responseStatus = responseStatus,
                responsePayload = responsePayload,
                errorClass = "",
                errorMessage = "",
                updatedAtEpochSeconds = now
            )
        }
    }

    override fun markFailed(
        clientId: String,
        route: String,
        idempotencyKey: String,
        responseStatus: Int,
        errorClass: String,
        errorMessage: String
    ) {
        val now = Instant.now().epochSecond
        val key = key(clientId, route, idempotencyKey)
        records.computeIfPresent(key) { _, existing ->
            existing.copy(
                status = "FAILED",
                responseStatus = responseStatus,
                errorClass = errorClass,
                errorMessage = errorMessage,
                updatedAtEpochSeconds = now
            )
        }
    }

    override fun capturedCommandPayloadJson(commandId: String): String? {
        return records.values.filter { it.commandId == commandId }.singleOrNull()?.requestPayload
    }

    override fun findCommandStatus(commandId: String): CommandStatusView? {
        return records.values.firstOrNull { it.commandId == commandId }?.toStatusView()
    }

    override fun findCommandStatus(clientId: String, route: String, idempotencyKey: String): CommandStatusView? {
        return records[key(clientId, route, idempotencyKey)]?.toStatusView()
    }

    private fun key(clientId: String, route: String, idempotencyKey: String): String {
        return "$clientId|$route|$idempotencyKey"
    }

    private fun commandId(clientId: String, route: String, idempotencyKey: String, requestPayload: String): String {
        return commandIdFromPayloadOrKey(clientId, route, idempotencyKey, requestPayload)
    }

    private fun CapturedCommand.toStatusView(): CommandStatusView {
        return CommandStatusView(
            commandId = commandId,
            clientId = clientId,
            route = route,
            idempotencyKey = idempotencyKey,
            status = CommandLogStatus.valueOf(status),
            processingMode = CommandProcessingMode.SyncResult,
            responseStatus = responseStatus,
            responsePayloadJson = responsePayload,
            lastError = errorMessage,
            participantId = commandStatusParticipantId(requestPayload),
            source = "command_capture"
        )
    }
}

class PostgresCommandCaptureStore(
    private val dataSource: DataSource,
    private val names: PostgresBoundarySqlNames = PostgresBoundarySqlNames(),
    private val bootstrapMode: PostgresBootstrapMode = PostgresBootstrapMode.fromEnv()
) : CommandCaptureStore, CommandStatusLookup, CapturedCommandPayloadLookup {
    init {
        connection().use { conn ->
            if (bootstrapMode == PostgresBootstrapMode.Validate) {
                PostgresSchemaValidator.validate(
                    conn,
                    PostgresSchemaRequirements.boundaryCommandCapture(names.commandCaptures)
                )
                return@use
            }
            conn.createStatement().use { stmt ->
                stmt.execute(
                    """
                    CREATE SCHEMA IF NOT EXISTS ${names.schemaName}
                    """.trimIndent()
                )
                stmt.execute(
                    """
                    CREATE TABLE IF NOT EXISTS ${names.commandCaptures} (
                      client_id TEXT NOT NULL,
                      route TEXT NOT NULL,
                      idempotency_key TEXT NOT NULL,
                      correlation_id TEXT NOT NULL,
                      request_payload TEXT NOT NULL,
                      status TEXT NOT NULL,
                      response_status INTEGER NOT NULL DEFAULT 0,
                      response_payload TEXT NOT NULL DEFAULT '',
                      error_class TEXT NOT NULL DEFAULT '',
                      error_message TEXT NOT NULL DEFAULT '',
                      first_received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                      last_updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                      PRIMARY KEY (client_id, route, idempotency_key)
                    )
                    """.trimIndent()
                )
                stmt.execute(
                    """
                    CREATE INDEX IF NOT EXISTS ${names.commandCapturesStatusUpdatedIndex}
                    ON ${names.commandCaptures}(status, last_updated_at DESC)
                    """.trimIndent()
                )
            }
        }
    }

    override fun reserveReceived(
        clientId: String,
        route: String,
        idempotencyKey: String,
        correlationId: String,
        requestPayload: String
    ): CommandCaptureReceipt {
        connection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO ${names.commandCaptures} AS captured(
                  client_id,
                  route,
                  idempotency_key,
                  correlation_id,
                  request_payload,
                  status
                )
                VALUES (?, ?, ?, ?, ?, 'RECEIVED')
                ON CONFLICT (client_id, route, idempotency_key) DO UPDATE
                SET status = 'RECEIVED', last_updated_at = NOW()
                WHERE captured.status = 'FAILED' AND captured.response_status = 503
                  AND captured.request_payload = EXCLUDED.request_payload
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, clientId)
                ps.setString(2, route)
                ps.setString(3, idempotencyKey)
                ps.setString(4, correlationId)
                ps.setString(5, requestPayload)
                if (ps.executeUpdate() == 1) {
                    return CommandCaptureReceipt.Accepted
                }
            }
            conn.prepareStatement(
                """
                UPDATE ${names.commandCaptures}
                SET last_updated_at = NOW()
                WHERE client_id = ? AND route = ? AND idempotency_key = ?
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, clientId)
                ps.setString(2, route)
                ps.setString(3, idempotencyKey)
                ps.executeUpdate()
            }
        }
        return CommandCaptureReceipt(accepted = false)
    }

    override fun captureReceived(
        clientId: String,
        route: String,
        idempotencyKey: String,
        correlationId: String,
        requestPayload: String
    ) {
        reserveReceived(clientId, route, idempotencyKey, correlationId, requestPayload)
    }

    override fun markCompleted(
        clientId: String,
        route: String,
        idempotencyKey: String,
        responseStatus: Int,
        responsePayload: String
    ) {
        connection().use { conn ->
            conn.prepareStatement(
                """
                UPDATE ${names.commandCaptures}
                SET status = 'COMPLETED',
                    response_status = ?,
                    response_payload = ?,
                    error_class = '',
                    error_message = '',
                    last_updated_at = NOW()
                WHERE client_id = ? AND route = ? AND idempotency_key = ?
                """.trimIndent()
            ).use { ps ->
                ps.setInt(1, responseStatus)
                ps.setString(2, responsePayload)
                ps.setString(3, clientId)
                ps.setString(4, route)
                ps.setString(5, idempotencyKey)
                ps.executeUpdate()
            }
        }
    }

    override fun markFailed(
        clientId: String,
        route: String,
        idempotencyKey: String,
        responseStatus: Int,
        errorClass: String,
        errorMessage: String
    ) {
        connection().use { conn ->
            conn.prepareStatement(
                """
                UPDATE ${names.commandCaptures}
                SET status = 'FAILED',
                    response_status = ?,
                    error_class = ?,
                    error_message = ?,
                    last_updated_at = NOW()
                WHERE client_id = ? AND route = ? AND idempotency_key = ?
                """.trimIndent()
            ).use { ps ->
                ps.setInt(1, responseStatus)
                ps.setString(2, errorClass)
                ps.setString(3, errorMessage)
                ps.setString(4, clientId)
                ps.setString(5, route)
                ps.setString(6, idempotencyKey)
                ps.executeUpdate()
            }
        }
    }

    override fun capturedCommandPayloadJson(commandId: String): String? {
        connection().use { connection ->
            connection.prepareStatement(
                "SELECT request_payload FROM ${names.commandCaptures} WHERE request_payload::jsonb ->> 'commandId' = ? LIMIT 2"
            ).use { statement ->
                statement.setString(1, commandId)
                statement.executeQuery().use { rows ->
                    val payloads = mutableListOf<String>()
                    while (rows.next()) payloads += rows.getString("request_payload")
                    return payloads.singleOrNull()
                }
            }
        }
    }

    override fun findCommandStatus(commandId: String): CommandStatusView? {
        connection().use { conn ->
            conn.prepareStatement(
                """
                SELECT client_id,
                       route,
                       idempotency_key,
                       request_payload,
                       status,
                       response_status,
                       response_payload,
                       error_message
                FROM ${names.commandCaptures}
                WHERE request_payload::jsonb ->> 'commandId' = ?
                LIMIT 1
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, commandId)
                ps.executeQuery().use { rs ->
                    if (!rs.next()) return null
                    return postgresStatusView(commandId, rs)
                }
            }
        }
    }

    override fun findCommandStatus(clientId: String, route: String, idempotencyKey: String): CommandStatusView? {
        connection().use { conn ->
            conn.prepareStatement(
                """
                SELECT client_id,
                       route,
                       idempotency_key,
                       request_payload,
                       status,
                       response_status,
                       response_payload,
                       error_message
                FROM ${names.commandCaptures}
                WHERE client_id = ? AND route = ? AND idempotency_key = ?
                LIMIT 1
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, clientId)
                ps.setString(2, route)
                ps.setString(3, idempotencyKey)
                ps.executeQuery().use { rs ->
                    if (!rs.next()) return null
                    return postgresStatusView(commandId(clientId, route, idempotencyKey, rs.getString("request_payload")), rs)
                }
            }
        }
    }

    private fun postgresStatusView(commandId: String, rs: java.sql.ResultSet): CommandStatusView {
        val requestPayload = rs.getString("request_payload")
        return CommandStatusView(
            commandId = commandId,
            clientId = rs.getString("client_id"),
            route = rs.getString("route"),
            idempotencyKey = rs.getString("idempotency_key"),
            status = CommandLogStatus.valueOf(rs.getString("status")),
            processingMode = CommandProcessingMode.SyncResult,
            responseStatus = rs.getInt("response_status"),
            responsePayloadJson = rs.getString("response_payload"),
            lastError = rs.getString("error_message"),
            participantId = commandStatusParticipantId(requestPayload),
            source = "command_capture"
        )
    }

    private fun commandId(clientId: String, route: String, idempotencyKey: String, requestPayload: String): String {
        return commandIdFromPayloadOrKey(clientId, route, idempotencyKey, requestPayload)
    }

    private fun connection() = dataSource.connection
}

fun defaultCommandCaptureStore(): CommandCaptureStore {
    return defaultCommandCaptureStore { key -> System.getenv(key) }
}

internal fun defaultCommandCaptureStore(
    lookup: (String) -> String?
): CommandCaptureStore {
    val mode = (lookup("EXTERNAL_API_COMMAND_CAPTURE_MODE") ?: "postgres").trim().lowercase()
    return when (mode) {
        "disabled", "off", "none" -> NoopCommandCaptureStore()
        "inmemory" -> InMemoryCommandCaptureStore()
        else -> {
            PostgresCommandCaptureStore(runtimeDbDataSourceFromEnv("command-capture", lookup))
        }
    }
}
