package com.reef.platform.infrastructure.persistence

import javax.sql.DataSource

/** How far the views are behind the results. */
internal class PostgresProjectionStatus(
    dataSource: DataSource,
    names: PostgresRuntimeSqlNames,
    projectionDataSource: DataSource
) : PostgresStore(dataSource, names, projectionDataSource), ProjectionStatusStore {
    override fun projectionStatus(projectionName: String, partitions: List<Int>): ProjectionStatus =
        projectionStatusInternal(projectionName, partitions, includeProjectedCount = true)

    override fun projectionStatusWithoutCount(projectionName: String, partitions: List<Int>): ProjectionStatus =
        projectionStatusInternal(projectionName, partitions, includeProjectedCount = false)

    override fun projectionLag(projectionName: String, partitions: List<Int>): ProjectionLag {
        val status = projectionStatusInternal(projectionName, partitions, includeProjectedCount = false)
        return ProjectionLag(status.projectionName, status.lag)
    }

    override fun projectionLagUpTo(
        projectionName: String,
        partitions: List<Int>,
        threshold: Long
    ): ProjectionLag {
        if (threshold <= 0L) return projectionLag(projectionName, partitions)
        // Read watermark first. New canonical commits between stores can only make this
        // conservative; they cannot hide backlog behind a newer watermark.
        val watermarks = projectionWatermarkRows(projectionName, partitions)
        val watermarkPartitions = watermarks.keys.filter { it >= 0 }.sorted()
        val watermarkSequences = watermarkPartitions.map { watermarks.getValue(it).lastPartitionSequence }
        canonicalConnection().use { conn ->
            conn.prepareStatement(
                """
                WITH RECURSIVE watermark_partitions AS (
                  SELECT * FROM unnest(?::INTEGER[], ?::BIGINT[]) AS watermark(partition_id, last_partition_seq)
                ),
                canonical_rows AS NOT MATERIALIZED ($canonicalProjectionRowsSql),
                discovered(partition_id) AS (
                  SELECT MIN(partition_id) FROM canonical_rows WHERE cardinality(?::INTEGER[]) = 0
                  UNION ALL
                  SELECT (SELECT MIN(canonical.partition_id) FROM canonical_rows canonical
                          WHERE canonical.partition_id > previous.partition_id)
                  FROM discovered previous WHERE previous.partition_id IS NOT NULL
                ),
                partition_ids AS (
                  SELECT partition_id FROM discovered WHERE partition_id IS NOT NULL
                  UNION
                  SELECT unnest(?::INTEGER[])
                )
                SELECT LEAST(COALESCE(SUM(backlog.lag), 0), ?::BIGINT) AS lag
                FROM partition_ids ids
                LEFT JOIN watermark_partitions watermark ON watermark.partition_id = ids.partition_id
                CROSS JOIN LATERAL (
                  SELECT COUNT(*) AS lag FROM (
                    SELECT 1 FROM canonical_rows canonical
                    WHERE canonical.partition_id = ids.partition_id
                      AND canonical.partition_seq > COALESCE(watermark.last_partition_seq, 0)
                    LIMIT ?
                  ) bounded
                ) backlog
                """.trimIndent()
            ).use { ps ->
                ps.setArray(1, conn.createArrayOf("integer", watermarkPartitions.toTypedArray()))
                ps.setArray(2, conn.createArrayOf("bigint", watermarkSequences.toTypedArray()))
                val requested = conn.createArrayOf("integer", partitions.toTypedArray())
                ps.setArray(3, requested)
                ps.setArray(4, requested)
                ps.setLong(5, threshold)
                ps.setLong(6, threshold)
                ps.executeQuery().use { rs ->
                    rs.next()
                    val boundedLag = rs.getLong("lag").coerceAtMost(threshold)
                    return ProjectionLag(projectionName, boundedLag, isLowerBound = boundedLag >= threshold)
                }
            }
        }
    }

    fun projectionStatusInternal(
        projectionName: String,
        partitions: List<Int>,
        includeProjectedCount: Boolean
    ): ProjectionStatus {
        if (projectionStoreSeparated()) {
            return projectionStatusAcrossStores(projectionName, partitions, includeProjectedCount)
        }
        canonicalConnection().use { conn ->
            val watermarks = conn.prepareStatement(
                """
                WITH requested_partitions AS (
                  SELECT unnest(?::INTEGER[]) AS partition_id
                ),
                watermark_partitions AS (
                  SELECT
                    projection_name,
                    partition_id,
                    last_partition_seq,
                    updated_at,
                    last_error
                  FROM ${names.projectionWatermarks}
                  WHERE projection_name = ?
                    AND (
                      cardinality(?::INTEGER[]) = 0
                      OR partition_id IN (SELECT partition_id FROM requested_partitions)
                      OR partition_id = -1
                    )
                ),
                canonical_rows AS (
                  $canonicalProjectionRowsSql
                ),
                canonical_partitions AS (
                  SELECT
                    canonical.partition_id,
                    MAX(canonical.partition_seq) AS canonical_max_partition_seq,
                    COUNT(*) FILTER (
                      WHERE canonical.partition_seq > COALESCE(watermark_partitions.last_partition_seq, 0)
                    ) AS lag
                  FROM canonical_rows canonical
                  LEFT JOIN watermark_partitions
                    ON watermark_partitions.partition_id = canonical.partition_id
                  WHERE cardinality(?::INTEGER[]) = 0 OR canonical.partition_id IN (SELECT partition_id FROM requested_partitions)
                  GROUP BY canonical.partition_id
                ),
                owned_partitions AS (
                  SELECT partition_id FROM requested_partitions
                  UNION
                  SELECT partition_id FROM canonical_partitions
                  UNION
                  SELECT partition_id FROM watermark_partitions WHERE partition_id >= 0
                )
                SELECT
                  COALESCE(watermark_partitions.projection_name, ?) AS projection_name,
                  owned_partitions.partition_id,
                  COALESCE(watermark_partitions.last_partition_seq, 0) AS last_partition_seq,
                  COALESCE(canonical_partitions.canonical_max_partition_seq, 0) AS canonical_max_partition_seq,
                  COALESCE(canonical_partitions.lag, 0) AS lag,
                  COALESCE(watermark_partitions.updated_at::TEXT, '') AS updated_at,
                  COALESCE(watermark_partitions.last_error, '') AS last_error
                FROM owned_partitions
                LEFT JOIN canonical_partitions
                  ON canonical_partitions.partition_id = owned_partitions.partition_id
                LEFT JOIN watermark_partitions
                  ON watermark_partitions.partition_id = owned_partitions.partition_id
                UNION ALL
                SELECT
                  watermark_partitions.projection_name,
                  watermark_partitions.partition_id,
                  watermark_partitions.last_partition_seq,
                  0,
                  0,
                  watermark_partitions.updated_at::TEXT,
                  watermark_partitions.last_error
                FROM watermark_partitions
                WHERE watermark_partitions.partition_id = -1
                ORDER BY partition_id
                """.trimIndent()
            ).use { ps ->
                val partitionArray = conn.createArrayOf("integer", partitions.toTypedArray())
                ps.setArray(1, partitionArray)
                ps.setString(2, projectionName)
                ps.setArray(3, partitionArray)
                ps.setArray(4, partitionArray)
                ps.setString(5, projectionName)
                ps.executeQuery().use { rs ->
                    val rows = mutableListOf<ProjectionWatermark>()
                    while (rs.next()) {
                        rows.add(
                            ProjectionWatermark(
                                projectionName = rs.getString("projection_name"),
                                partitionId = rs.getInt("partition_id"),
                                lastPartitionSequence = rs.getLong("last_partition_seq"),
                                canonicalMaxPartitionSequence = rs.getLong("canonical_max_partition_seq"),
                                lag = rs.getLong("lag"),
                                updatedAt = rs.getString("updated_at"),
                                lastError = rs.getString("last_error")
                            )
                        )
                    }
                    rows
                }
            }
            val projectedCount = if (includeProjectedCount) {
                conn.prepareStatement("SELECT COUNT(*) FROM ${names.submitResults}").use { ps ->
                    ps.executeQuery().use { rs ->
                        rs.next()
                        rs.getLong(1)
                    }
                }
            } else {
                0L
            }
            return ProjectionStatus(
                projectionName = projectionName,
                projectedCount = projectedCount,
                lag = watermarks.sumOf { it.lag },
                watermarks = watermarks
            )
        }
    }

    override fun committedProjectionFrontier(projectionName: String, partitions: List<Int>): CommittedProjectionFrontier {
        // One committed projection-store snapshot; no canonical history or submit-result count.
        projectionConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT pg_postmaster_start_time()::TEXT AS database_generation,
                       watermark.partition_id, watermark.last_partition_seq, watermark.last_error
                FROM (SELECT 1) singleton
                LEFT JOIN ${names.projectionWatermarks} watermark
                  ON watermark.projection_name = ?
                  AND (cardinality(?::INTEGER[]) = 0 OR watermark.partition_id = ANY(?::INTEGER[])
                       OR watermark.partition_id = -1)
                ORDER BY watermark.partition_id
                """.trimIndent()
            ).use { ps ->
                val partitionArray = conn.createArrayOf("integer", partitions.toTypedArray())
                ps.setString(1, projectionName)
                ps.setArray(2, partitionArray)
                ps.setArray(3, partitionArray)
                ps.executeQuery().use { rs ->
                    val rows = mutableListOf<CommittedProjectionWatermark>()
                    var generation = ""
                    while (rs.next()) {
                        generation = rs.getString("database_generation")
                        if (rs.getObject("partition_id") != null) {
                            rows.add(CommittedProjectionWatermark(rs.getInt("partition_id"), rs.getLong("last_partition_seq"), rs.getString("last_error")))
                        }
                    }
                    return CommittedProjectionFrontier(projectionName, partitions.toList(), rows, generation)
                }
            }
        }
    }

    override fun projectionDirtyQueueStats(): ProjectionDirtyQueueStats {
        projectionConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT
                  (SELECT COUNT(*) FROM ${names.orderLifecycleDirty}) AS order_lifecycle_pending,
                  COALESCE((SELECT MIN(dirtied_at)::TEXT FROM ${names.orderLifecycleDirty}), '') AS order_lifecycle_oldest_dirtied_at,
                  (SELECT COUNT(*) FROM ${names.marketDataSnapshotDirty}) AS market_data_pending,
                  COALESCE((SELECT MIN(dirtied_at)::TEXT FROM ${names.marketDataSnapshotDirty}), '') AS market_data_oldest_dirtied_at,
                  to_char(
                    clock_timestamp() AT TIME ZONE 'UTC',
                    'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
                  ) AS database_snapshot_at,
                  pg_postmaster_start_time()::TEXT AS database_generation
                """.trimIndent()
            ).use { ps ->
                ps.executeQuery().use { rs ->
                    rs.next()
                    return ProjectionDirtyQueueStats(
                        orderLifecyclePending = rs.getLong("order_lifecycle_pending"),
                        orderLifecycleOldestDirtiedAt = rs.getString("order_lifecycle_oldest_dirtied_at"),
                        marketDataPending = rs.getLong("market_data_pending"),
                        marketDataOldestDirtiedAt = rs.getString("market_data_oldest_dirtied_at"),
                        databaseSnapshotAt = rs.getString("database_snapshot_at"),
                        databaseGeneration = rs.getString("database_generation")
                    )
                }
            }
        }
    }

    override fun projectionDirtyQueueMarkerStats(): ProjectionDirtyQueueStats {
        projectionConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT
                  COALESCE((SELECT MIN(dirtied_at)::TEXT FROM ${names.orderLifecycleDirty}), '') AS order_lifecycle_oldest_dirtied_at,
                  COALESCE((SELECT MIN(dirtied_at)::TEXT FROM ${names.marketDataSnapshotDirty}), '') AS market_data_oldest_dirtied_at,
                  to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS database_snapshot_at,
                  pg_postmaster_start_time()::TEXT AS database_generation
                """.trimIndent()
            ).use { ps ->
                ps.executeQuery().use { rs ->
                    rs.next()
                    val lifecycleOldest = rs.getString("order_lifecycle_oldest_dirtied_at")
                    val marketOldest = rs.getString("market_data_oldest_dirtied_at")
                    // MIN is null exactly when its NOT NULL dirtied_at queue is empty.
                    // These are occupancy sentinels for coverage, never exposed as exact counts.
                    return ProjectionDirtyQueueStats(
                        orderLifecyclePending = if (lifecycleOldest.isEmpty()) 0 else 1,
                        orderLifecycleOldestDirtiedAt = lifecycleOldest,
                        marketDataPending = if (marketOldest.isEmpty()) 0 else 1,
                        marketDataOldestDirtiedAt = marketOldest,
                        databaseSnapshotAt = rs.getString("database_snapshot_at"),
                        databaseGeneration = rs.getString("database_generation")
                    )
                }
            }
        }
    }

    fun projectionStatusWatermarks(
        projectionName: String,
        partitions: List<Int>
    ): List<ProjectionWatermark> {
        val watermarkRows = projectionWatermarkRows(projectionName, partitions)
        val canonicalStatsByPartition = canonicalPartitionStats(partitions, watermarkRows)
        val partitionIds = (partitions + canonicalStatsByPartition.keys + watermarkRows.keys)
            .filter { it >= 0 }
            .distinct()
            .sorted()
        return partitionIds.map { partitionId ->
            val watermark = watermarkRows[partitionId]
            val canonicalStats = canonicalStatsByPartition[partitionId]
            val projected = watermark?.lastPartitionSequence ?: 0L
            ProjectionWatermark(
                projectionName = watermark?.projectionName ?: projectionName,
                partitionId = partitionId,
                lastPartitionSequence = projected,
                canonicalMaxPartitionSequence = canonicalStats?.maxPartitionSequence ?: 0L,
                lag = canonicalStats?.backlogCount ?: 0L,
                updatedAt = watermark?.updatedAt.orEmpty(),
                lastError = watermark?.lastError.orEmpty()
            )
        } + watermarkRows.values.filter { it.partitionId == -1 }
    }

    private fun projectionStatusAcrossStores(
        projectionName: String,
        partitions: List<Int>,
        includeProjectedCount: Boolean
    ): ProjectionStatus {
        val watermarks = projectionStatusWatermarks(projectionName, partitions)
        val projectedCount = if (includeProjectedCount) {
            projectionConnection().use { conn ->
                conn.prepareStatement("SELECT COUNT(*) FROM ${names.submitResults}").use { ps ->
                    ps.executeQuery().use { rs ->
                        rs.next()
                        rs.getLong(1)
                    }
                }
            }
        } else {
            0L
        }
        return ProjectionStatus(
            projectionName = projectionName,
            projectedCount = projectedCount,
            lag = watermarks.sumOf { it.lag },
            watermarks = watermarks.sortedBy { it.partitionId }
        )
    }

    private data class CanonicalPartitionStats(val maxPartitionSequence: Long, val backlogCount: Long)

    private fun canonicalPartitionStats(
        partitions: List<Int>,
        watermarks: Map<Int, ProjectionWatermark>
    ): Map<Int, CanonicalPartitionStats> {
        canonicalConnection().use { conn ->
            val watermarkPartitions = watermarks.keys.filter { it >= 0 }.sorted()
            val watermarkSequences = watermarkPartitions.map { watermarks.getValue(it).lastPartitionSequence }
            conn.prepareStatement(
                """
                WITH RECURSIVE watermark_partitions AS (
                  SELECT *
                  FROM unnest(?::INTEGER[], ?::BIGINT[]) AS watermark(partition_id, last_partition_seq)
                ),
                canonical_rows AS NOT MATERIALIZED (
                  $canonicalProjectionRowsSql
                ),
                partition_ids(partition_id) AS (
                  SELECT MIN(partition_id) FROM canonical_rows
                  UNION ALL
                  SELECT (
                    SELECT MIN(canonical.partition_id) FROM canonical_rows canonical
                    WHERE canonical.partition_id > previous.partition_id
                  )
                  FROM partition_ids previous
                  WHERE previous.partition_id IS NOT NULL
                )
                SELECT
                  partition_ids.partition_id,
                  (SELECT MAX(canonical.partition_seq) FROM canonical_rows canonical
                   WHERE canonical.partition_id = partition_ids.partition_id) AS canonical_max_partition_seq,
                  (SELECT COUNT(*) FROM canonical_rows canonical
                   WHERE canonical.partition_id = partition_ids.partition_id
                     AND canonical.partition_seq > COALESCE(watermark_partitions.last_partition_seq, 0)) AS lag
                FROM partition_ids
                LEFT JOIN watermark_partitions ON watermark_partitions.partition_id = partition_ids.partition_id
                WHERE partition_ids.partition_id IS NOT NULL
                  AND (cardinality(?::INTEGER[]) = 0 OR partition_ids.partition_id = ANY(?::INTEGER[]))
                """.trimIndent()
            ).use { ps ->
                val partitionArray = conn.createArrayOf("integer", partitions.toTypedArray())
                ps.setArray(1, conn.createArrayOf("integer", watermarkPartitions.toTypedArray()))
                ps.setArray(2, conn.createArrayOf("bigint", watermarkSequences.toTypedArray()))
                ps.setArray(3, partitionArray)
                ps.setArray(4, partitionArray)
                ps.executeQuery().use { rs ->
                    val out = mutableMapOf<Int, CanonicalPartitionStats>()
                    while (rs.next()) {
                        out[rs.getInt("partition_id")] = CanonicalPartitionStats(
                            maxPartitionSequence = rs.getLong("canonical_max_partition_seq"),
                            backlogCount = rs.getLong("lag")
                        )
                    }
                    return out
                }
            }
        }
    }

    private val canonicalProjectionRowsSql =
        """
        SELECT partition_id, stream_sequence AS partition_seq
        FROM ${names.canonicalCommandOutcomes}
        WHERE command_type IN ('SubmitOrder', 'ModifyOrder', 'CancelOrder')
        """.trimIndent()

    private fun projectionWatermarkRows(
        projectionName: String,
        partitions: List<Int>
    ): Map<Int, ProjectionWatermark> {
        projectionConnection().use { conn ->
            val sql = if (partitions.isEmpty()) {
                """
                SELECT projection_name, partition_id, last_partition_seq, updated_at::TEXT AS updated_at, last_error
                FROM ${names.projectionWatermarks}
                WHERE projection_name = ?
                """.trimIndent()
            } else {
                """
                SELECT projection_name, partition_id, last_partition_seq, updated_at::TEXT AS updated_at, last_error
                FROM ${names.projectionWatermarks}
                WHERE projection_name = ?
                  AND (partition_id = ANY(?::INTEGER[]) OR partition_id = -1)
                """.trimIndent()
            }
            conn.prepareStatement(sql).use { ps ->
                ps.setString(1, projectionName)
                if (partitions.isNotEmpty()) {
                    ps.setArray(2, conn.createArrayOf("integer", partitions.toTypedArray()))
                }
                ps.executeQuery().use { rs ->
                    val out = mutableMapOf<Int, ProjectionWatermark>()
                    while (rs.next()) {
                        val partitionId = rs.getInt("partition_id")
                        out[partitionId] = ProjectionWatermark(
                            projectionName = rs.getString("projection_name"),
                            partitionId = partitionId,
                            lastPartitionSequence = rs.getLong("last_partition_seq"),
                            canonicalMaxPartitionSequence = 0,
                            lag = 0,
                            updatedAt = rs.getString("updated_at"),
                            lastError = rs.getString("last_error")
                        )
                    }
                    return out
                }
            }
        }
    }
}
