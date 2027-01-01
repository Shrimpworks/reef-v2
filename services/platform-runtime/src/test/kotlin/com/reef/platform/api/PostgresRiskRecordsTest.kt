package com.reef.platform.api

import com.reef.platform.TestDatabase
import com.reef.platform.infrastructure.persistence.PostgresBootstrapMode
import com.reef.platform.infrastructure.persistence.RuntimeDataSources
import kotlin.test.Test
import kotlin.test.assertEquals

/** What the risk checks write down, read back column by column, in both ways the tables can come about. */
class PostgresRiskRecordsTest {
    private val source by lazy { RuntimeDataSources.dataSource(TestDatabase.url, TestDatabase.user, TestDatabase.password, "public") }
    private val modes = mapOf("boundary" to PostgresBootstrapMode.Validate, "fresh_boundary" to PostgresBootstrapMode.Compat)

    // Every field has its own value, so two that are swapped show up.
    private val request = AccountRiskCheckRequest(
        clientId = "client-1",
        route = "/api/v1/orders/submit",
        commandType = "SubmitOrder",
        commandId = "command-1",
        idempotencyKey = "key-1",
        correlationId = "correlation-1",
        actorId = "actor-1",
        participantId = "participant-1",
        accountId = "account-1",
        runId = "run-1",
        venueSessionId = "session-1",
        instrumentId = "AAPL",
        orderId = "order-1",
        quantityUnits = "101",
        limitPrice = "150250000000",
        currency = "USD",
        payloadHash = "hash-1"
    )
    private val requestColumns = mapOf(
        "client_id" to "client-1", "route" to "/api/v1/orders/submit", "command_type" to "SubmitOrder",
        "command_id" to "command-1", "idempotency_key" to "key-1", "correlation_id" to "correlation-1",
        "actor_id" to "actor-1", "participant_id" to "participant-1", "account_id" to "account-1",
        "run_id" to "run-1", "venue_session_id" to "session-1", "instrument_id" to "AAPL", "order_id" to "order-1",
        "quantity_units" to "101", "limit_price" to "150250000000", "currency" to "USD", "payload_hash" to "hash-1"
    )

    private fun onlyRow(table: String, vararg except: String): Map<String, String> = source.connection.use { connection ->
        connection.createStatement().executeQuery("SELECT * FROM $table").use { rows ->
            check(rows.next()) { "$table is empty" }
            (1..rows.metaData.columnCount).associate { rows.metaData.getColumnName(it) to rows.getString(it) }
                .filterKeys { it !in except }
                .also { check(!rows.next()) { "$table has more than one row" } }
        }
    }

    @Test
    fun aRefusedOrderIsWrittenDownAsItWas() {
        modes.forEach { (schema, mode) ->
            val risk = PostgresAccountRiskCheck(source, PostgresBoundarySqlNames(schema), mode, cacheTtlMillis = 0)
            assertEquals(AccountRiskDecision.ALLOW, risk.evaluate(request).decision)
            risk.upsertControl("ACCOUNT", "account-1", AccountRiskDecision.ALLOW, "", "100", "", "USD")
            assertEquals("ACCOUNT_RISK_MAX_QUANTITY_EXCEEDED", risk.evaluate(request).code)

            val outcome = mapOf(
                "decision" to "REJECT",
                "code" to "ACCOUNT_RISK_MAX_QUANTITY_EXCEEDED",
                "message" to "max quantity exceeded for ACCOUNT:account-1: 101 > 100"
            )
            assertEquals(requestColumns + outcome, onlyRow("$schema.account_risk_decisions", "decision_id", "decided_at"), schema)
            val read = risk.recentDecisions(10).single()
            assertEquals(
                listOf("command-1", "actor-1", "participant-1", "account-1", "session-1", "AAPL", "order-1", "101", "150250000000", "USD"),
                listOf(
                    read.commandId, read.actorId, read.participantId, read.accountId, read.venueSessionId,
                    read.instrumentId, read.orderId, read.quantityUnits, read.limitPrice, read.currency
                )
            )

            for (decision in listOf(AccountRiskDecision.REJECT, AccountRiskDecision.BACKPRESSURE, AccountRiskDecision.ALLOW)) {
                risk.upsertControl("ACCOUNT", "account-1", decision, "by hand")
                assertEquals(decision, risk.evaluate(request).decision)
            }
        }
    }

    @Test
    fun aRejectionIsWrittenDownAsItWas() {
        modes.forEach { (schema, mode) ->
            PostgresBoundaryRejectionLog(source, PostgresBoundarySqlNames(schema), mode)
                .recordRejection("authorization", "ACTOR", "actor-1", request, BoundaryError(403, "AUTHORIZATION_ERROR", "no permission"))
            val outcome = mapOf(
                "guardrail_type" to "authorization", "scope_type" to "ACTOR", "scope_id" to "actor-1",
                "status" to "403", "code" to "AUTHORIZATION_ERROR", "message" to "no permission"
            )
            assertEquals(requestColumns + outcome, onlyRow("$schema.boundary_rejections", "rejection_id", "rejected_at"), schema)
        }
    }
}
