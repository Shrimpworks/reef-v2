package com.reef.platform.api

import com.reef.platform.infrastructure.persistence.PostgresSchemaRequirements
import com.reef.platform.infrastructure.persistence.PostgresSchemaValidator
import java.util.UUID
import javax.sql.DataSource

class PostgresBoundaryRejectionLog(
    private val dataSource: DataSource,
    private val names: PostgresBoundarySqlNames = PostgresBoundarySqlNames()
) : BoundaryRejectionLog {
    init {
        connection().use { conn ->
            PostgresSchemaValidator.validate(
                conn,
                PostgresSchemaRequirements.boundaryRejections(names.boundaryRejections)
            )
        }
    }

    override fun recordRejection(
        guardrailType: String,
        scopeType: String,
        scopeId: String,
        request: AccountRiskCheckRequest,
        error: BoundaryError
    ) {
        connection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO ${names.boundaryRejections}(
                  rejection_id,
                  guardrail_type,
                  scope_type,
                  scope_id,
                  status,
                  code,
                  message,
                  client_id,
                  route,
                  command_type,
                  command_id,
                  idempotency_key,
                  correlation_id,
                  actor_id,
                  participant_id,
                  account_id,
                  run_id,
                  venue_session_id,
                  instrument_id,
                  order_id,
                  quantity_units,
                  limit_price,
                  currency,
                  payload_hash
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, UUID.randomUUID().toString())
                ps.setString(2, guardrailType)
                ps.setString(3, scopeType)
                ps.setString(4, scopeId)
                ps.setInt(5, error.status)
                ps.setString(6, error.code)
                ps.setString(7, error.message)
                ps.setString(8, request.clientId)
                ps.setString(9, request.route)
                ps.setString(10, request.commandType)
                ps.setString(11, request.commandId)
                ps.setString(12, request.idempotencyKey)
                ps.setString(13, request.correlationId)
                ps.setString(14, request.actorId)
                ps.setString(15, request.participantId)
                ps.setString(16, request.accountId)
                ps.setString(17, request.runId)
                ps.setString(18, request.venueSessionId)
                ps.setString(19, request.instrumentId)
                ps.setString(20, request.orderId)
                ps.setString(21, request.quantityUnits)
                ps.setString(22, request.limitPrice)
                ps.setString(23, request.currency)
                ps.setString(24, request.payloadHash)
                ps.executeUpdate()
            }
        }
    }

    private fun connection() = dataSource.connection
}
