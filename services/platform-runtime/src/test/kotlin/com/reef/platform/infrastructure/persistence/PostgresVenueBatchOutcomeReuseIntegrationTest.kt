package com.reef.platform.infrastructure.persistence

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.sql.SQLException
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class PostgresVenueBatchOutcomeReuseIntegrationTest {
    @Test
    fun aBatchReplaysAndALaterResultForItsCommandIsStoredApart() = withSchema { conn, schema ->
        val first = batch("first", "checksum-first", 2, "cmd-a" to 1, "cmd-b" to 2)
        assertEquals(2, conn.materialize(schema, first))
        assertEquals(0, conn.materialize(schema, first))
        assertEquals(2, conn.count(schema, "canonical_command_outcomes"))

        val checksumConflict = batch("first", "changed-checksum", 2, "cmd-a" to 1, "cmd-b" to 2)
        assertTrue(assertFailsWith<SQLException> { conn.materialize(schema, checksumConflict) }.message.orEmpty().contains("checksum conflict"))

        val repeated = batch("second", "checksum-second", 1, "cmd-a" to 3)
        assertEquals(1, conn.materialize(schema, repeated))
        assertEquals(0, conn.materialize(schema, repeated))
        assertEquals(listOf("cmd-a", "cmd-b", "cmd-a#1:3"), conn.commandIds(schema))

        val takenPosition = batch("third", "checksum-third", 1, "cmd-a" to 2)
        assertTrue(assertFailsWith<SQLException> { conn.materialize(schema, takenPosition) }.message.orEmpty().contains("canonical command outcome conflict"))
        assertEquals(2, conn.count(schema, "canonical_venue_event_batches"))
        assertEquals(3, conn.count(schema, "canonical_command_outcomes"))
    }

    @Test
    fun aCommandRepeatedInOneBatchIsStoredApart() = withSchema { conn, schema ->
        val duplicate = batch("duplicate", "checksum-duplicate", 2, "cmd-a" to 1, "cmd-a" to 2)
        assertEquals(2, conn.materialize(schema, duplicate))
        assertEquals(listOf("cmd-a", "cmd-a#1:2"), conn.commandIds(schema))
    }

    @Test
    fun commandCountMismatchRejectsWholeBatch() = withSchema { conn, schema ->
        val mismatch = batch("mismatch", "checksum-mismatch", 3, "cmd-a" to 1, "cmd-b" to 2)
        assertTrue(assertFailsWith<SQLException> { conn.materialize(schema, mismatch) }.message.orEmpty().contains("command count mismatch"))
        assertEquals(0, conn.count(schema, "canonical_venue_event_batches"))
        assertEquals(0, conn.count(schema, "canonical_command_outcomes"))
    }

    @Test
    fun newHeaderCannotAdoptAnExistingMatchingOutcome() = withSchema { conn, schema ->
        conn.exec(
            "INSERT INTO $schema.canonical_command_outcomes(" +
                "command_id, batch_id, shard_id, partition_id, command_stream, event_stream, " +
                "stream_sequence, delivered_count, command_type, payload_hash, instrument_id, order_id, " +
                "result_status, reject_code, result_payload) VALUES (" +
                "'cmd-a', 'orphan', 'shard', 1, 'commands', 'events', 1, 0, 'SubmitOrder', '', '', '', '', '', '{}'::jsonb)"
        )
        val batch = batch("orphan", "checksum-orphan", 1, "cmd-a" to 1)
        assertTrue(assertFailsWith<SQLException> { conn.materialize(schema, batch) }.message.orEmpty().contains("canonical command outcome conflict"))
        assertEquals(0, conn.count(schema, "canonical_venue_event_batches"))
        assertEquals(1, conn.count(schema, "canonical_command_outcomes"))
    }

    @Test
    fun concurrentBatchesForOneCommandBothCommitAndOneKeepsTheId() = withSchema { conn, schema ->
        val url = System.getenv("RUNTIME_POSTGRES_JDBC_URL_TEST")
        val user = System.getenv("RUNTIME_POSTGRES_USER_TEST")
        val password = System.getenv("RUNTIME_POSTGRES_PASSWORD_TEST")
        val start = CountDownLatch(1)
        val workers = Executors.newFixedThreadPool(2)
        try {
            val results = listOf(
                batch("first", "checksum-first", 1, "shared-command" to 1),
                batch("second", "checksum-second", 1, "shared-command" to 2),
            ).map { payload ->
                workers.submit(Callable<Result<Long>> {
                    DriverManager.getConnection(url, user, password).use { concurrentConn ->
                        start.await()
                        runCatching { concurrentConn.materialize(schema, payload) }
                    }
                })
            }
            start.countDown()
            val outcomes = results.map { it.get(15, TimeUnit.SECONDS) }
            assertEquals(listOf(1L, 1L), outcomes.map { it.getOrThrow() })
            assertEquals(2, conn.count(schema, "canonical_venue_event_batches"))
            assertEquals(1, conn.commandIds(schema).count { it == "shared-command" })
            assertEquals(1, conn.commandIds(schema).count { it.startsWith("shared-command#1:") })
        } finally {
            start.countDown()
            workers.shutdownNow()
        }
    }

    private fun withSchema(block: (Connection, String) -> Unit) {
        val url = System.getenv("RUNTIME_POSTGRES_JDBC_URL_TEST") ?: return
        val user = System.getenv("RUNTIME_POSTGRES_USER_TEST") ?: return
        val password = System.getenv("RUNTIME_POSTGRES_PASSWORD_TEST") ?: return
        val dataSource = RuntimeDataSources.dataSource(url, user, password, "batch-outcome-reuse-${UUID.randomUUID()}")
        val schema = "batch_reuse_${UUID.randomUUID().toString().replace("-", "")}"
        try {
            dataSource.connection.use { conn ->
                conn.exec("CREATE SCHEMA $schema")
                try {
                    conn.exec(
                        "CREATE TABLE $schema.canonical_venue_event_batches (" +
                            "batch_id TEXT, shard_id TEXT, partition_id INTEGER, command_stream TEXT, event_stream TEXT, " +
                            "first_sequence BIGINT, last_sequence BIGINT, command_count INTEGER, payload_checksum TEXT, " +
                            "payload_format TEXT, payload_version TEXT, payload_json JSONB, created_at TEXT, " +
                            "UNIQUE(event_stream, batch_id))"
                    )
                    conn.exec(
                        "CREATE TABLE $schema.canonical_command_outcomes (" +
                            "command_id TEXT PRIMARY KEY, batch_id TEXT, shard_id TEXT, partition_id INTEGER, " +
                            "command_stream TEXT, event_stream TEXT, stream_sequence BIGINT, delivered_count BIGINT, " +
                            "command_type TEXT, payload_hash TEXT, instrument_id TEXT, order_id TEXT, " +
                            "result_status TEXT, reject_code TEXT, result_payload JSONB, " +
                            "UNIQUE(partition_id, stream_sequence))"
                    )
                    conn.exec(
                        Files.readString(Path.of("../../scripts/dev/db/migrations/runtime/0078_store_repeated_command_outcomes.sql"))
                            .replace("runtime.", "$schema.")
                    )
                    block(conn, schema)
                } finally {
                    conn.exec("DROP SCHEMA $schema CASCADE")
                }
            }
        } finally {
            (dataSource as? AutoCloseable)?.close()
        }
    }

    private fun batch(id: String, checksum: String, declaredCount: Int, vararg outcomes: Pair<String, Int>): String {
        val outcomeJson = outcomes.joinToString(",") { (commandId, sequence) ->
            """{"commandId":"$commandId","streamSequence":$sequence,"commandType":"SubmitOrder"}"""
        }
        return """{"batchId":"$id","shardId":"shard","partition":1,"commandStream":"commands","eventStream":"events","firstSequence":1,"lastSequence":${outcomes.size},"commandCount":$declaredCount,"payloadChecksum":"$checksum","outcomes":[$outcomeJson]}"""
    }

    private fun Connection.materialize(schema: String, batch: String): Long =
        prepareStatement("SELECT $schema.runtime_materialize_venue_event_batch(?::jsonb)").use { ps ->
            ps.setString(1, batch)
            ps.executeQuery().use { rows -> rows.next(); rows.getLong(1) }
        }

    private fun Connection.count(schema: String, table: String): Long =
        createStatement().use { statement ->
            statement.executeQuery("SELECT COUNT(*) FROM $schema.$table").use { rows -> rows.next(); rows.getLong(1) }
        }

    private fun Connection.commandIds(schema: String): List<String> =
        createStatement().use { statement ->
            statement.executeQuery("SELECT command_id FROM $schema.canonical_command_outcomes ORDER BY stream_sequence").use { rows ->
                buildList { while (rows.next()) add(rows.getString(1)) }
            }
        }

    private fun Connection.exec(sql: String) = createStatement().use { it.execute(sql) }
}
