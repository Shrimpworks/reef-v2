package com.reef.platform.api

import com.reef.platform.TestDatabase
import com.reef.platform.infrastructure.persistence.PostgresBootstrapMode
import com.reef.platform.infrastructure.persistence.RuntimeDataSources
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.SQLException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/** A database that was used while orders could name a bot, brought up to date. */
class RemoveBotIdentityMigrationTest {
    private val used = "used_boundary"
    private val scripts = Files.list(Path.of("../../scripts/dev/db/migrations/boundary")).use { files ->
        files.filter { it.fileName.toString().endsWith(".sql") }.sorted().toList()
    }

    private fun Connection.run(sql: String) = createStatement().use { it.execute(sql) }
    private fun Connection.migrate(chosen: (String) -> Boolean) = scripts.filter { chosen(it.fileName.toString()) }
        .forEach { run(Files.readString(it).replace(Regex("\\bboundary\\b"), used)) }

    @Test
    fun whatWasStoppedStaysStoppedAndWhatWasDecidedStaysReadable() {
        val source = RuntimeDataSources.dataSource(TestDatabase.url, TestDatabase.user, TestDatabase.password, "public")
        val request = "'client', 'route', 'SubmitOrder', 'command', 'key', 'correlation', 'actor', 'participant', 'account'"
        source.connection.use { db ->
            db.run("CREATE SCHEMA $used")
            db.migrate { it < "0018" }
            db.run(
                """
                INSERT INTO $used.account_risk_controls(scope_type, scope_id, decision, reason) VALUES
                  ('BOT', 'same-name', 'DISABLED_BOT', 'bot off'), ('ACCOUNT', 'same-name', 'ALLOW', ''),
                  ('ACCOUNT', 'stopped', 'REJECT', 'no'), ('ACCOUNT', 'slow', 'BACKPRESSURE', 'wait'),
                  ('ACCOUNT', 'stopped-as-bot', 'DISABLED_BOT', 'off')
                """
            )
            listOf("DISABLED_BOT" to "BOT_DISABLED", "REJECT" to "ACCOUNT_RISK_REJECTED").forEachIndexed { n, (decision, code) ->
                db.run(
                    """
                    INSERT INTO $used.account_risk_decisions(
                      decision_id, decided_at, decision, code, message, client_id, route, command_type, command_id, idempotency_key,
                      correlation_id, actor_id, participant_id, account_id, bot_id, run_id, venue_session_id, instrument_id, order_id, payload_hash
                    ) VALUES ('$n', now() - interval '$n hours', '$decision', '$code', 'why', $request, 'bot-7', 'run', 'session', 'AAPL', 'order', 'hash')
                    """
                )
            }
            db.run(
                """
                INSERT INTO $used.boundary_rejections(
                  rejection_id, guardrail_type, status, code, message, client_id, route, command_type, command_id, idempotency_key,
                  correlation_id, actor_id, participant_id, account_id, bot_id, run_id, venue_session_id, instrument_id, order_id, payload_hash
                ) VALUES ('1', 'account-risk', 403, 'BOT_DISABLED', 'why', $request, 'bot-7', 'run', 'session', 'AAPL', 'order', 'hash')
                """
            )
            db.migrate { it >= "0018" }
        }

        val risk = PostgresAccountRiskCheck(source, PostgresBoundarySqlNames(used), PostgresBootstrapMode.Validate)
        assertEquals(
            mapOf(
                "same-name" to AccountRiskDecision.ALLOW, "stopped" to AccountRiskDecision.REJECT,
                "slow" to AccountRiskDecision.BACKPRESSURE, "stopped-as-bot" to AccountRiskDecision.REJECT
            ),
            risk.listControls().associate { it.scopeId to it.decision }
        )
        assertEquals(
            listOf("REJECT BOT_DISABLED why (bot bot-7)", "REJECT ACCOUNT_RISK_REJECTED why"),
            risk.recentDecisions(10).map { "${it.decision} ${it.code} ${it.message}" }
        )
        source.connection.use { db ->
            db.createStatement().executeQuery("SELECT code, run_id FROM $used.boundary_rejections").use {
                it.next()
                assertEquals("BOT_DISABLED run", it.getString(1) + " " + it.getString(2))
            }
            for (values in listOf("'BOT', 'bot-7', 'ALLOW'", "'ACCOUNT', 'other', 'DISABLED_BOT'")) {
                val refused = assertFailsWith<SQLException>(values) {
                    db.run("INSERT INTO $used.account_risk_controls(scope_type, scope_id, decision) VALUES ($values)")
                }
                assertEquals("23514", refused.sqlState, "a check the table makes")
            }
        }
    }
}
