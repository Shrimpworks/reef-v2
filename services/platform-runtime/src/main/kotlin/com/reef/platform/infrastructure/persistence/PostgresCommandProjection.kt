package com.reef.platform.infrastructure.persistence

import com.reef.platform.infrastructure.config.RuntimeEnv
import com.reef.platform.infrastructure.diagnostics.HotPathMetrics
import com.reef.platform.infrastructure.json.JsonCodec
import java.sql.Connection
import java.sql.SQLException
import java.sql.Timestamp
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

data class ProjectionPersistenceRetryStats(
    val retryAttempts: Long,
    val retryExhausted: Long,
    val lastRetryAt: String,
    val lastRetrySqlState: String,
    val lastRetryError: String
)

object ProjectionPersistenceRetryMetrics {
    private val retryAttempts = AtomicLong(0)
    private val retryExhausted = AtomicLong(0)
    private val lastRetryAtEpochMs = AtomicLong(0)
    @Volatile
    private var lastRetrySqlState: String = ""
    @Volatile
    private var lastRetryError: String = ""

    fun recordRetry(sqlState: String, error: String) {
        retryAttempts.incrementAndGet()
        recordLastRetry(sqlState, error)
    }

    fun recordRetryExhausted(sqlState: String, error: String) {
        retryExhausted.incrementAndGet()
        recordLastRetry(sqlState, error)
    }

    fun snapshot(): ProjectionPersistenceRetryStats {
        return ProjectionPersistenceRetryStats(
            retryAttempts = retryAttempts.get(),
            retryExhausted = retryExhausted.get(),
            lastRetryAt = instantString(lastRetryAtEpochMs.get()),
            lastRetrySqlState = lastRetrySqlState,
            lastRetryError = lastRetryError
        )
    }

    fun resetForTests() {
        retryAttempts.set(0)
        retryExhausted.set(0)
        lastRetryAtEpochMs.set(0)
        lastRetrySqlState = ""
        lastRetryError = ""
    }

    private fun recordLastRetry(sqlState: String, error: String) {
        lastRetryAtEpochMs.set(System.currentTimeMillis())
        lastRetrySqlState = sqlState
        lastRetryError = error
    }

    private fun instantString(epochMs: Long): String {
        if (epochMs <= 0) return ""
        return Instant.ofEpochMilli(epochMs).toString()
    }
}

private const val CanonicalCommandOutcomeProjectionMaxBatchSize = 5000

private const val StreamSequencePartitionShift = 48
private val projectorRowsBeforeWatermarkFailureInjected = AtomicBoolean(false)

/** Carries the engine's results over into the order views, each exactly once. */
internal class PostgresCommandProjection(
    dataSource: DataSource,
    names: PostgresRuntimeSqlNames,
    projectionDataSource: DataSource,
    private val envLookup: (String) -> String?,
    private val orders: PostgresOrderRecords
) : PostgresStore(dataSource, names, projectionDataSource), CommandProjectionStore {
    private val projectorDbRetryAttempts: Int =
        RuntimeEnv.int("STREAM_ACK_PROJECTOR_DB_RETRY_ATTEMPTS", 3, min = 1, lookup = envLookup)
    private val projectorDbRetryBackoffMs: Long =
        RuntimeEnv.long("STREAM_ACK_PROJECTOR_DB_RETRY_BACKOFF_MS", 25L, min = 0L, lookup = envLookup)
    private val projectorDbRetryHorizonMs: Long =
        RuntimeEnv.long("STREAM_ACK_PROJECTOR_DB_RETRY_HORIZON_MS", 60_000L, min = 1L, lookup = envLookup)

    private data class ProjectionCandidate(
        val partitionId: Int,
        val partitionSequence: Long,
        val resultPayload: String,
        val partitionRow: Int = 0
    )

    private data class CommandProjectionCandidate(
        val partitionId: Int,
        val partitionSequence: Long,
        val outcome: CanonicalCommandOutcome,
        val partitionRow: Int = 0
    )

    private data class ProjectionBatchClaimResult(
        val isNew: Boolean,
        val storedResultCount: Long?
    )

    private data class ClaimedProjectionTransactionResult(
        val resultCount: Long,
        val appliedNow: Boolean
    )

    override fun projectCanonicalCommandOutcomes(
        projectionName: String,
        batchSize: Int,
        partitions: List<Int>,
        includeFills: Boolean,
        eventStream: String,
        projectionStage: ProjectionStage
    ): Long {
        if (batchSize <= 0) return 0
        if (projectionStoreSeparated() || projectionStage != ProjectionStage.Full) {
            return projectCanonicalCommandOutcomesAcrossStores(projectionName, batchSize, partitions, includeFills, eventStream, projectionStage)
        }
        return HotPathMetrics.time("projector.venueEventBatch.projectionSql") {
            canonicalConnection().use { conn ->
                conn.prepareStatement(
                    """
                    SELECT ${names.projectCanonicalCommandOutcomesFunction}(?, ?, ?, ?, ?, ?)
                    """.trimIndent()
                ).use { ps ->
                    ps.setString(1, projectionName)
                    ps.setInt(2, batchSize)
                    ps.setArray(3, conn.createArrayOf("integer", partitions.toTypedArray()))
                    ps.setBoolean(4, includeFills)
                    ps.setString(5, eventStream.trim().ifBlank { null })
                    ps.setLong(6, projectorDbRetryHorizonMs)
                    ps.executeQuery().use { rs ->
                        rs.next()
                        rs.getLong(1)
                    }
                }
            }
        }
    }

    private fun projectCanonicalCommandOutcomesAcrossStores(
        projectionName: String,
        batchSize: Int,
        partitions: List<Int>,
        includeFills: Boolean,
        eventStream: String,
        projectionStage: ProjectionStage = ProjectionStage.Full
    ): Long {
        val effectiveBatchSize = batchSize.coerceAtMost(CanonicalCommandOutcomeProjectionMaxBatchSize)
        val scopedEventStream = eventStream.trim()
        val ownedPartitions = ownedCommandProjectionPartitions(partitions, scopedEventStream)
        if (ownedPartitions.isEmpty()) return 0
        val retryDeadline = projectionRetryDeadline()
        val candidates = HotPathMetrics.time("projector.venueEventBatch.canonicalRead") {
            val watermarks = projectionWatermarkMap(projectionName, ownedPartitions)
            val perPartitionLimit = ((effectiveBatchSize + ownedPartitions.size - 1) / ownedPartitions.size).coerceAtLeast(1)
            ownedPartitions
                .flatMap { partitionId ->
                    contiguousCommandProjectionCandidates(
                        partitionId = partitionId,
                        afterPartitionSequence = watermarks[partitionId] ?: 0L,
                        candidates = canonicalCommandProjectionCandidates(
                            partitionId = partitionId,
                            afterPartitionSequence = watermarks[partitionId] ?: 0L,
                            limit = perPartitionLimit,
                            eventStream = scopedEventStream
                        )
                    ).mapIndexed { index, candidate -> candidate.copy(partitionRow = index + 1) }
                }
                .sortedWith(
                    compareBy<CommandProjectionCandidate> { it.partitionRow }
                        .thenBy { it.partitionId }
                        .thenBy { it.partitionSequence }
                )
                .take(effectiveBatchSize)
        }
        if (candidates.isEmpty()) return 0

        val identityCandidates = candidates.map { candidate ->
            ProjectionBatchIdentityCandidate(
                partitionId = candidate.partitionId,
                streamSequence = candidate.partitionSequence,
                commandId = candidate.outcome.commandId,
                canonicalBatchId = candidate.outcome.batchId,
                commandType = candidate.outcome.commandType,
                payloadHash = candidate.outcome.payloadHash
            )
        }
        val batchIdentity = ProjectionBatchIdentityV1.digest(
            projectionName = projectionName,
            eventStream = scopedEventStream,
            projectionStage = projectionStage,
            includeFills = includeFills,
            candidates = identityCandidates
        )
        val identityCandidatesJson = projectionBatchIdentityCandidatesJson(identityCandidates)

        val transactionResult = executeClaimedProjectionTransactionWithRetry(
            projectionName = projectionName,
            metricPrefix = "projector.venueEventBatch",
            retryDeadline = retryDeadline
        ) { conn ->
            cleanupProjectionBatchClaims(conn)
            val claim = claimProjectionBatch(
                conn = conn,
                batchIdentity = batchIdentity,
                projectionName = projectionName,
                eventStream = scopedEventStream,
                projectionStage = projectionStage,
                includeFills = includeFills,
                identityCandidatesJson = identityCandidatesJson,
                retryDeadline = retryDeadline,
                retryHorizonMs = projectorDbRetryHorizonMs
            )
            if (!claim.isNew) {
                return@executeClaimedProjectionTransactionWithRetry ClaimedProjectionTransactionResult(
                    resultCount = checkNotNull(claim.storedResultCount) {
                        "Completed projection batch claim must contain its stored result"
                    },
                    appliedNow = false
                )
            }

            val payloadJson = HotPathMetrics.time("projector.venueEventBatch.transform") {
                candidates.toJsonArray {
                    it.outcome.toPersistableSubmitOutcome(includeFills).toJsonObject()
                }
            }
            HotPathMetrics.time("projector.venueEventBatch.projectionSql") {
                orders.persistSubmitOutcomePayloads(conn, payloadJson, candidates.size, projectionStage)
            }
            maybeFailAfterProjectorRowsBeforeWatermark()
            HotPathMetrics.time("projector.venueEventBatch.watermark") {
                updateProjectionWatermarks(
                    conn,
                    projectionName,
                    candidates.map {
                        ProjectionCandidate(
                            partitionId = it.partitionId,
                            partitionSequence = it.partitionSequence,
                            resultPayload = ""
                        )
                    }
                )
            }
            val resultCount = candidates.size.toLong()
            completeProjectionBatch(conn, batchIdentity, resultCount)
            ClaimedProjectionTransactionResult(resultCount = resultCount, appliedNow = true)
        }
        return if (transactionResult.appliedNow) transactionResult.resultCount else 0L
    }

    private fun projectionBatchIdentityCandidatesJson(candidates: List<ProjectionBatchIdentityCandidate>): String {
        return JsonCodec.writeArray(
            candidates.map { candidate ->
                mapOf(
                    "partitionId" to candidate.partitionId,
                    "streamSequence" to candidate.streamSequence,
                    "commandId" to candidate.commandId,
                    "canonicalBatchId" to candidate.canonicalBatchId,
                    "commandType" to candidate.commandType,
                    "payloadHash" to candidate.payloadHash
                )
            }
        )
    }

    private fun projectionRetryDeadline(): Instant {
        projectionConnection().use { conn ->
            conn.prepareStatement(
                "SELECT clock_timestamp() + (? * INTERVAL '1 millisecond')"
            ).use { ps ->
                ps.setLong(1, projectorDbRetryHorizonMs)
                ps.executeQuery().use { rs ->
                    rs.next()
                    return rs.getTimestamp(1).toInstant()
                }
            }
        }
    }

    private fun assertProjectionRetryWithinHorizon(conn: Connection, retryDeadline: Instant) {
        conn.prepareStatement("SELECT clock_timestamp() <= ?").use { ps ->
            ps.setTimestamp(1, Timestamp.from(retryDeadline))
            ps.executeQuery().use { rs ->
                rs.next()
                check(rs.getBoolean(1)) {
                    "Projection retry horizon expired before batch authority could be re-established"
                }
            }
        }
    }

    private fun cleanupProjectionBatchClaims(conn: Connection) {
        conn.prepareStatement("SELECT ${names.cleanupProjectionBatchClaimsFunction}(1000)").use { ps ->
            ps.executeQuery().use { rs -> rs.next() }
        }
    }

    private fun claimProjectionBatch(
        conn: Connection,
        batchIdentity: String,
        projectionName: String,
        eventStream: String,
        projectionStage: ProjectionStage,
        includeFills: Boolean,
        identityCandidatesJson: String,
        retryDeadline: Instant,
        retryHorizonMs: Long
    ): ProjectionBatchClaimResult {
        conn.prepareStatement(
            """
            SELECT is_new, stored_result_count
            FROM ${names.claimProjectionBatchV1Function}(?, ?, ?, ?, ?, ?::jsonb, ?, ?)
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, batchIdentity)
            ps.setString(2, projectionName)
            ps.setString(3, eventStream)
            ps.setString(4, projectionStage.configValue)
            ps.setBoolean(5, includeFills)
            ps.setString(6, identityCandidatesJson)
            ps.setTimestamp(7, Timestamp.from(retryDeadline))
            ps.setLong(8, retryHorizonMs)
            ps.executeQuery().use { rs ->
                check(rs.next()) { "Projection batch claim did not return a result" }
                val storedResult = rs.getLong("stored_result_count").let { value ->
                    if (rs.wasNull()) null else value
                }
                return ProjectionBatchClaimResult(
                    isNew = rs.getBoolean("is_new"),
                    storedResultCount = storedResult
                )
            }
        }
    }

    private fun completeProjectionBatch(conn: Connection, batchIdentity: String, resultCount: Long) {
        conn.prepareStatement(
            "SELECT ${names.completeProjectionBatchV1Function}(?, ?)"
        ).use { ps ->
            ps.setString(1, batchIdentity)
            ps.setLong(2, resultCount)
            ps.executeQuery().use { rs ->
                check(rs.next() && rs.getLong(1) == resultCount) {
                    "Completed projection batch count did not match the applied result"
                }
            }
        }
    }

    private fun executeClaimedProjectionTransactionWithRetry(
        projectionName: String,
        metricPrefix: String,
        retryDeadline: Instant,
        operation: (Connection) -> ClaimedProjectionTransactionResult
    ): ClaimedProjectionTransactionResult {
        return executeProjectionTransactionWithRetry(projectionName, metricPrefix) { conn ->
            assertProjectionRetryWithinHorizon(conn, retryDeadline)
            operation(conn)
        }
    }

    private fun <T> executeProjectionTransactionWithRetry(
        projectionName: String,
        metricPrefix: String,
        operation: (Connection) -> T
    ): T {
        var attempt = 1
        while (true) {
            projectionConnection().use { conn ->
                val previousAutoCommit = conn.autoCommit
                conn.autoCommit = false
                try {
                    val result = operation(conn)
                    HotPathMetrics.time("$metricPrefix.commit") {
                        conn.commit()
                    }
                    return result
                } catch (ex: Exception) {
                    rollbackQuietly(conn)
                    val sqlState = retryableProjectionSqlState(ex)
                    if (sqlState != null && attempt < projectorDbRetryAttempts) {
                        ProjectionPersistenceRetryMetrics.recordRetry(sqlState, ex.message ?: ex::class.simpleName ?: "unknown")
                    } else {
                        if (sqlState != null) {
                            ProjectionPersistenceRetryMetrics.recordRetryExhausted(sqlState, ex.message ?: ex::class.simpleName ?: "unknown")
                        }
                        recordProjectionFailure(conn, projectionName, projectionFailureMessage(ex))
                        conn.commit()
                        throw ex
                    }
                } finally {
                    conn.autoCommit = previousAutoCommit
                }
            }
            sleepBeforeProjectionRetry(attempt)
            attempt += 1
        }
    }

    private fun sleepBeforeProjectionRetry(attempt: Int) {
        if (projectorDbRetryBackoffMs <= 0L) return
        Thread.sleep(projectorDbRetryBackoffMs * attempt.coerceAtLeast(1))
    }

    private fun rollbackQuietly(conn: Connection) {
        try {
            conn.rollback()
        } catch (_: Exception) {
        }
    }

    private fun retryableProjectionSqlState(error: Throwable): String? {
        val sqlState = sqlState(error) ?: return null
        return when (sqlState) {
            "40001", "40P01", "55P03" -> sqlState
            else -> null
        }
    }

    private fun sqlState(error: Throwable?): String? {
        var current = error
        while (current != null) {
            if (current is SQLException) {
                val state = current.sqlState
                if (!state.isNullOrBlank()) return state
            }
            current = current.cause
        }
        return null
    }

    private fun projectionFailureMessage(error: Throwable): String {
        val state = sqlState(error)
        val message = error.message ?: error::class.simpleName ?: "unknown"
        return if (state.isNullOrBlank()) message else "SQLSTATE $state: $message"
    }

    private fun maybeFailAfterProjectorRowsBeforeWatermark() {
        if (!RuntimeEnv.bool("STREAM_ACK_PROJECTOR_TEST_FAIL_AFTER_ROWS_ONCE", false, envLookup)) return
        val internalMode = RuntimeEnv.string("PLATFORM_INTERNAL_HTTP_MODE", "local", envLookup)
        require(internalMode == "enabled") {
            "STREAM_ACK_PROJECTOR_TEST_FAIL_AFTER_ROWS_ONCE requires PLATFORM_INTERNAL_HTTP_MODE=enabled"
        }
        if (!projectorRowsBeforeWatermarkFailureInjected.compareAndSet(false, true)) return
        error("injected projector rollback after read-model rows before watermark")
    }

    private fun ownedCommandProjectionPartitions(partitions: List<Int>, eventStream: String = ""): List<Int> {
        if (partitions.isNotEmpty()) return partitions.distinct().sorted()
        canonicalConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT DISTINCT partition_id
                FROM ${names.canonicalCommandOutcomes}
                WHERE command_type IN ('SubmitOrder', 'ModifyOrder', 'CancelOrder')
                  AND (? = '' OR event_stream = ?)
                ORDER BY partition_id
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, eventStream)
                ps.setString(2, eventStream)
                ps.executeQuery().use { rs ->
                    val out = mutableListOf<Int>()
                    while (rs.next()) out.add(rs.getInt("partition_id"))
                    return out
                }
            }
        }
    }

    private fun projectionWatermarkMap(projectionName: String, partitions: List<Int>): Map<Int, Long> {
        if (partitions.isEmpty()) return emptyMap()
        projectionConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT partition_id, last_partition_seq
                FROM ${names.projectionWatermarks}
                WHERE projection_name = ?
                  AND partition_id = ANY(?::INTEGER[])
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, projectionName)
                ps.setArray(2, conn.createArrayOf("integer", partitions.toTypedArray()))
                ps.executeQuery().use { rs ->
                    val out = mutableMapOf<Int, Long>()
                    while (rs.next()) out[rs.getInt("partition_id")] = rs.getLong("last_partition_seq")
                    return out
                }
            }
        }
    }

    private fun canonicalCommandProjectionCandidates(
        partitionId: Int,
        afterPartitionSequence: Long,
        limit: Int,
        eventStream: String = ""
    ): List<CommandProjectionCandidate> {
        canonicalConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT
                  canonical.command_id,
                  canonical.batch_id,
                  canonical.shard_id,
                  canonical.partition_id,
                  canonical.command_stream,
                  canonical.event_stream,
                  canonical.stream_sequence,
                  canonical.delivered_count,
                  canonical.command_type,
                  canonical.payload_hash,
                  canonical.instrument_id,
                  canonical.order_id,
                  canonical.result_status,
                  canonical.reject_code,
                  canonical.result_payload::TEXT AS result_payload
                FROM ${names.canonicalCommandOutcomes} canonical
                WHERE canonical.partition_id = ?
                  AND canonical.stream_sequence > ?
                  AND canonical.command_type IN ('SubmitOrder', 'ModifyOrder', 'CancelOrder')
                  AND (? = '' OR canonical.event_stream = ?)
                ORDER BY stream_sequence
                LIMIT ?
                """.trimIndent()
            ).use { ps ->
                ps.setInt(1, partitionId)
                ps.setLong(2, afterPartitionSequence)
                ps.setString(3, eventStream)
                ps.setString(4, eventStream)
                ps.setInt(5, limit)
                ps.executeQuery().use { rs ->
                    val out = mutableListOf<CommandProjectionCandidate>()
                    while (rs.next()) {
                        val outcome = CanonicalCommandOutcome(
                            commandId = rs.getString("command_id"),
                            batchId = rs.getString("batch_id"),
                            shardId = rs.getString("shard_id"),
                            partition = rs.getInt("partition_id"),
                            commandStream = rs.getString("command_stream"),
                            eventStream = rs.getString("event_stream"),
                            streamSequence = rs.getLong("stream_sequence"),
                            deliveredCount = rs.getLong("delivered_count"),
                            commandType = rs.getString("command_type"),
                            payloadHash = rs.getString("payload_hash"),
                            instrumentId = rs.getString("instrument_id"),
                            orderId = rs.getString("order_id"),
                            resultStatus = rs.getString("result_status"),
                            rejectCode = rs.getString("reject_code"),
                            resultPayloadJson = rs.getString("result_payload")
                        )
                        out.add(
                            CommandProjectionCandidate(
                                partitionId = outcome.partition,
                                partitionSequence = outcome.streamSequence,
                                outcome = outcome
                            )
                        )
                    }
                    return out
                }
            }
        }
    }

    private fun contiguousCommandProjectionCandidates(
        partitionId: Int,
        afterPartitionSequence: Long,
        candidates: List<CommandProjectionCandidate>
    ): List<CommandProjectionCandidate> {
        if (candidates.isEmpty()) return emptyList()
        val firstSequence = candidates.first().partitionSequence
        if (!usesEncodedPartitionSequence(partitionId, firstSequence)) {
            return candidates
        }
        var expected = if (afterPartitionSequence > 0L) {
            afterPartitionSequence + 1L
        } else {
            encodedPartitionBase(partitionId) + 1L
        }
        val out = mutableListOf<CommandProjectionCandidate>()
        for (candidate in candidates.sortedBy { it.partitionSequence }) {
            when {
                candidate.partitionSequence < expected -> continue
                candidate.partitionSequence == expected -> {
                    out.add(candidate)
                    expected += 1L
                }
                else -> break
            }
        }
        return out
    }

    private fun usesEncodedPartitionSequence(partitionId: Int, streamSequence: Long): Boolean {
        if (partitionId == 0) return true
        return (streamSequence ushr StreamSequencePartitionShift).toInt() == partitionId
    }

    private fun encodedPartitionBase(partitionId: Int): Long {
        return partitionId.toLong() shl StreamSequencePartitionShift
    }

    private fun updateProjectionWatermarks(
        conn: Connection,
        projectionName: String,
        candidates: List<ProjectionCandidate>
    ) {
        conn.prepareStatement(
            """
            INSERT INTO ${names.projectionWatermarks}(
              projection_name,
              partition_id,
              last_partition_seq,
              last_projected_at,
              updated_at,
              last_error
            )
            VALUES (?, ?, ?, now(), now(), '')
            ON CONFLICT (projection_name, partition_id) DO UPDATE SET
              last_partition_seq = GREATEST(
                ${names.projectionWatermarks}.last_partition_seq,
                EXCLUDED.last_partition_seq
              ),
              last_projected_at = EXCLUDED.last_projected_at,
              updated_at = EXCLUDED.updated_at,
              last_error = ''
            """.trimIndent()
        ).use { ps ->
            candidates
                .groupBy { it.partitionId }
                .forEach { (partitionId, partitionCandidates) ->
                    ps.setString(1, projectionName)
                    ps.setInt(2, partitionId)
                    ps.setLong(3, partitionCandidates.maxOf { it.partitionSequence })
                    ps.addBatch()
                }
            ps.executeBatch()
        }
    }

    private fun recordProjectionFailure(conn: Connection, projectionName: String, error: String) {
        conn.prepareStatement(
            """
            INSERT INTO ${names.projectionWatermarks}(
              projection_name,
              partition_id,
              last_partition_seq,
              last_projected_at,
              updated_at,
              last_error
            )
            VALUES (?, -1, 0, NULL, now(), ?)
            ON CONFLICT (projection_name, partition_id) DO UPDATE SET
              updated_at = EXCLUDED.updated_at,
              last_error = EXCLUDED.last_error
            """.trimIndent()
        ).use { ps ->
            ps.setString(1, projectionName)
            ps.setString(2, error)
            ps.executeUpdate()
        }
    }

    private fun lifecycleEventType(commandType: String, rejected: Boolean): String {
        if (rejected) return "OrderRejected"
        return when (commandType) {
            "CancelOrder" -> "OrderCancelled"
            "ModifyOrder" -> "OrderModified"
            else -> "OrderAccepted"
        }
    }

    private fun jsonString(json: String, key: String): String {
        val document = JsonCodec.parseLegacyObjectOrEmpty(json)
        return document.string(key)
            .ifBlank { document.obj("accepted").string(key) }
            .ifBlank { document.obj("rejected").string(key) }
    }
}
