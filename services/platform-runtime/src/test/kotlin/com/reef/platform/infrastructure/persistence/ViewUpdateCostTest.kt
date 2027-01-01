package com.reef.platform.infrastructure.persistence

import org.junit.jupiter.api.Assumptions.assumeTrue
import java.sql.Connection
import java.util.UUID
import javax.sql.DataSource
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The views must not get slower because they are behind, or because a batch is large. */
class ViewUpdateCostTest {
    @Test
    fun takingABatchReadsThatBatchAndNotTheWholeBacklog() = onDatabase { c ->
        val partition = c.value("SELECT COALESCE(MAX(partition_id), 0) + 1 FROM runtime.canonical_command_outcomes")
        c.run("""
            INSERT INTO runtime.canonical_command_outcomes(command_id, batch_id, shard_id, partition_id, command_stream, event_stream,
              stream_sequence, delivered_count, command_type, payload_hash, instrument_id, order_id, result_status, reject_code)
            SELECT '$tag-c' || i, '$tag', 's', $partition, 'commands', 'events', $partition::BIGINT * 281474976710656 + i, 1, 'SubmitOrder', 'h', 'AAPL', '$tag-o' || i, 'accepted', ''
            FROM generate_series(1, 20000) i
        """)
        c.run("ANALYZE runtime.canonical_command_outcomes") // as the database does by itself every minute
        assertEquals(100, c.value("SELECT runtime.runtime_project_canonical_command_outcomes('$tag', 100, ARRAY[$partition], TRUE, NULL, 60000)"))

        val read = c.value("SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_xact_user_tables WHERE relid = 'runtime.canonical_command_outcomes'::regclass")
        assertTrue(read < 1000, "took 100 of 20000 waiting results and read $read")
    }

    @Test
    fun workingOutTheStateOfManyOrdersTakesTimeForEachAndNotForEachPair() = onDatabase { c ->
        c.run("""
            INSERT INTO runtime.orders(order_id, engine_order_id, instrument_id, participant_id, account_id, side, order_type, quantity_units, limit_price, currency, time_in_force, accepted_at, run_id)
            SELECT '$tag-o' || i, 'e', 'AAPL', 'p', 'a', 'BUY', 'LIMIT', '10', '100', 'USD', 'DAY', '2026-10-01T00:00:00Z', '$tag' FROM generate_series(1, 5000) i
        """)
        c.run("""
            INSERT INTO runtime.executions(event_id, execution_id, order_id, instrument_id, quantity_units, execution_price, currency, occurred_at, run_id)
            SELECT '$tag-x' || i, 'x', '$tag-o' || i, 'AAPL', '4', '100', 'USD', '2026-10-01T00:00:00Z', '$tag' FROM generate_series(1, 5000) i
        """)
        c.run("""
            INSERT INTO runtime.runtime_events(event_id, event_type, order_id, trace_id, causation_id, correlation_id, producer, schema_version, sequence_number, occurred_at, run_id)
            SELECT '$tag-e' || i, 'OrderAccepted', '$tag-o' || i, 't', 'c', 'c', 'p', 'v1', i, '2026-10-01T00:00:00Z', '$tag' FROM generate_series(1, 5000) i
        """)
        c.run("INSERT INTO runtime.order_lifecycle_dirty(run_id, order_id, dirtied_at) SELECT '$tag', '$tag-o' || i, '2000-01-01' FROM generate_series(1, 5000) i")

        c.run("SET LOCAL statement_timeout = '4s'") // well under a second if the work grows with the orders, half a minute if with their square
        assertEquals(5000, c.value("SELECT runtime.runtime_project_order_lifecycle_state(5000)"))
        assertEquals(5000, c.value("SELECT COUNT(*) FROM runtime.order_lifecycle_state WHERE run_id = '$tag' AND status = 'PARTIALLY_FILLED' AND remaining_quantity_units = '6'"))
    }

    @Test
    fun aServiceThatInstallsItsOwnTablesKeepsTheseFunctions() {
        val definition = "SELECT md5(pg_get_functiondef('runtime.runtime_project_order_lifecycle_state(integer)'::regprocedure))"
        val source = database()
        val migrated = source.connection.use { c -> c.text(definition) }

        PostgresRuntimePersistence(source, bootstrapMode = PostgresBootstrapMode.Compat)

        assertEquals(migrated, source.connection.use { c -> c.text(definition) })
        (source as? AutoCloseable)?.close()
    }

    private val tag = UUID.randomUUID().toString().take(8)

    /** Everything happens in one transaction, which is taken back. */
    private fun onDatabase(check: (Connection) -> Unit) {
        val source = database()
        source.connection.use { c ->
            c.autoCommit = false
            try {
                check(c)
            } finally {
                c.rollback()
                c.autoCommit = true
            }
        }
        (source as? AutoCloseable)?.close()
    }

    private fun database(): DataSource {
        val url = System.getenv("RUNTIME_POSTGRES_JDBC_URL_TEST")
        assumeTrue(url != null, "needs RUNTIME_POSTGRES_JDBC_URL_TEST")
        return RuntimeDataSources.dataSource(url!!, System.getenv("RUNTIME_POSTGRES_USER_TEST")!!, System.getenv("RUNTIME_POSTGRES_PASSWORD_TEST")!!, "cost-$tag")
    }

    private fun Connection.run(sql: String) = createStatement().use { it.execute(sql.trimIndent()) }

    private fun Connection.text(sql: String): String = createStatement().use { s -> s.executeQuery(sql).use { it.next(); it.getString(1) } }

    private fun Connection.value(sql: String) = text(sql).toInt()
}
