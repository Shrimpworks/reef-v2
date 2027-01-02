package com.reef.platform.infrastructure.persistence

import javax.sql.DataSource

/** Best prices and the order book, per instrument. */
internal class PostgresMarketData(
    dataSource: DataSource,
    names: PostgresRuntimeSqlNames,
    projectionDataSource: DataSource,
    private val status: PostgresProjectionStatus,
    private val lifecycle: PostgresOrderLifecycle
) : PostgresStore(dataSource, names, projectionDataSource), MarketDataStore {
    override fun refreshMarketDataSnapshots(projectionName: String, sourceProjectionName: String): Long {
        // See marketDataDepthSnapshot: order_lifecycle_state is already kept
        // current by the incremental OrderLifecycleProjectionWorker, so a
        // synchronous full-venue rebuild here is redundant.
        val sourceStatus = status.projectionStatusInternal(
            sourceProjectionName, emptyList(), includeProjectedCount = false
        )
        val lastPartitionSequence = sourceStatus.watermarks
            .filter { it.partitionId >= 0 }
            .maxOfOrNull { it.lastPartitionSequence } ?: 0L
        projectionConnection().use { conn ->
            val previousAutoCommit = conn.autoCommit
            conn.autoCommit = false
            try {
                conn.prepareStatement("DELETE FROM ${names.marketDataSnapshots} WHERE projection_name = ?").use { ps ->
                    ps.setString(1, projectionName)
                    ps.executeUpdate()
                }
                val inserted = conn.prepareStatement(
                    """
                    WITH priced_orders AS (
                      SELECT
                        instrument_id,
                        side,
                        currency,
                        limit_price_num AS price_num,
                        remaining_quantity_units_num AS quantity_num
                      FROM ${names.orderLifecycleState}
                      WHERE order_type = 'LIMIT'
                        AND status IN ('OPEN', 'PARTIALLY_FILLED')
                        AND limit_price_num IS NOT NULL
                        AND remaining_quantity_units_num > 0
                    ),
                    bid_prices AS (
                      SELECT instrument_id, MAX(price_num) AS best_bid_price
                      FROM priced_orders
                      WHERE side = 'BUY'
                      GROUP BY instrument_id
                    ),
                    ask_prices AS (
                      SELECT instrument_id, MIN(price_num) AS best_ask_price
                      FROM priced_orders
                      WHERE side = 'SELL'
                      GROUP BY instrument_id
                    ),
                    bid_totals AS (
                      SELECT priced.instrument_id, SUM(priced.quantity_num) AS best_bid_quantity
                      FROM priced_orders priced
                      JOIN bid_prices best
                        ON best.instrument_id = priced.instrument_id
                       AND best.best_bid_price = priced.price_num
                      WHERE priced.side = 'BUY'
                      GROUP BY priced.instrument_id
                    ),
                    ask_totals AS (
                      SELECT priced.instrument_id, SUM(priced.quantity_num) AS best_ask_quantity
                      FROM priced_orders priced
                      JOIN ask_prices best
                        ON best.instrument_id = priced.instrument_id
                       AND best.best_ask_price = priced.price_num
                      WHERE priced.side = 'SELL'
                      GROUP BY priced.instrument_id
                    ),
                    instruments AS (
                      SELECT instrument_id, MAX(currency) AS currency
                      FROM priced_orders
                      GROUP BY instrument_id
                    )
                    INSERT INTO ${names.marketDataSnapshots}(
                      projection_name,
                      source_projection_name,
                      instrument_id,
                      best_bid_price,
                      best_bid_quantity,
                      best_ask_price,
                      best_ask_quantity,
                      currency,
                      last_partition_seq,
                      lag,
                      updated_at,
                      best_bid_price_num,
                      best_bid_quantity_num,
                      best_ask_price_num,
                      best_ask_quantity_num
                    )
                    SELECT
                      ?,
                      ?,
                      instruments.instrument_id,
                      COALESCE(bid_prices.best_bid_price::TEXT, ''),
                      COALESCE(bid_totals.best_bid_quantity::TEXT, ''),
                      COALESCE(ask_prices.best_ask_price::TEXT, ''),
                      COALESCE(ask_totals.best_ask_quantity::TEXT, ''),
                      COALESCE(instruments.currency, ''),
                      ?,
                      ?,
                      now(),
                      bid_prices.best_bid_price,
                      bid_totals.best_bid_quantity,
                      ask_prices.best_ask_price,
                      ask_totals.best_ask_quantity
                    FROM instruments
                    LEFT JOIN bid_prices ON bid_prices.instrument_id = instruments.instrument_id
                    LEFT JOIN bid_totals ON bid_totals.instrument_id = instruments.instrument_id
                    LEFT JOIN ask_prices ON ask_prices.instrument_id = instruments.instrument_id
                    LEFT JOIN ask_totals ON ask_totals.instrument_id = instruments.instrument_id
                    ORDER BY instruments.instrument_id
                    """.trimIndent()
                ).use { ps ->
                    ps.setString(1, projectionName)
                    ps.setString(2, sourceProjectionName)
                    ps.setLong(3, lastPartitionSequence)
                    ps.setLong(4, sourceStatus.lag)
                    ps.executeUpdate().toLong()
                }
                conn.commit()
                return inserted
            } catch (ex: Exception) {
                conn.rollback()
                throw ex
            } finally {
                conn.autoCommit = previousAutoCommit
            }
        }
    }

    override fun projectMarketDataSnapshots(
        projectionName: String,
        sourceProjectionName: String,
        batchSize: Int,
        projectLifecycleFirst: Boolean
    ): Long {
        if (batchSize <= 0) return 0
        if (projectLifecycleFirst) lifecycle.projectOrderLifecycleState(batchSize)
        // Market metadata needs the source frontier and lag, not a global result count.
        val sourceWatermarks = status.projectionStatusWatermarks(sourceProjectionName, emptyList())
        val lastPartitionSequence = sourceWatermarks
            .filter { it.partitionId >= 0 }
            .maxOfOrNull { it.lastPartitionSequence } ?: 0L
        projectionConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT ${names.projectMarketDataSnapshotsFunction}(?, ?, ?, ?, ?)
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, projectionName)
                ps.setString(2, sourceProjectionName)
                ps.setLong(3, lastPartitionSequence)
                ps.setLong(4, sourceWatermarks.sumOf { it.lag })
                ps.setInt(5, batchSize)
                ps.executeQuery().use { rs ->
                    rs.next()
                    return rs.getLong(1)
                }
            }
        }
    }

    override fun marketDataSnapshot(instrumentId: String, projectionName: String): MarketDataSnapshot? {
        return projectionQueryList(
            """
            SELECT
              projection_name,
              source_projection_name,
              instrument_id,
              best_bid_price,
              best_bid_quantity,
              best_ask_price,
              best_ask_quantity,
              currency,
              last_partition_seq,
              lag,
              updated_at::TEXT AS updated_at
            FROM ${names.marketDataSnapshots}
            WHERE projection_name = ? AND instrument_id = ?
            """.trimIndent(),
            projectionName,
            instrumentId
        ) {
            MarketDataSnapshot(
                projectionName = getString("projection_name"),
                sourceProjectionName = getString("source_projection_name"),
                instrumentId = getString("instrument_id"),
                bestBidPrice = getString("best_bid_price"),
                bestBidQuantity = getString("best_bid_quantity"),
                bestAskPrice = getString("best_ask_price"),
                bestAskQuantity = getString("best_ask_quantity"),
                currency = getString("currency"),
                lastPartitionSequence = getLong("last_partition_seq"),
                lag = getLong("lag"),
                updatedAt = getString("updated_at")
            )
        }.firstOrNull()
    }

    override fun marketDataDepthSnapshot(
        instrumentId: String,
        levels: Int,
        projectionName: String,
        sourceProjectionName: String
    ): MarketDataDepthSnapshot? {
        val boundedLevels = levels.coerceIn(1, 50)
        // order_lifecycle_state is kept current by the incremental
        // OrderLifecycleProjectionWorker (250ms cadence). Do not force a
        // synchronous full-venue rebuildOrderLifecycleState() here: it was
        // redundant with that worker and, worse, scaled with total venue
        // order history rather than the single requested instrument -
        // every depth-book read paid for a full DELETE+rebuild across every
        // order/execution/event in the system. Callers that need a forced
        // full rebuild use the dedicated rebuildOrderLifecycleState route.
        val sourceStatus = status.projectionStatusInternal(
            sourceProjectionName, emptyList(), includeProjectedCount = false
        )
        val lastPartitionSequence = sourceStatus.watermarks
            .filter { it.partitionId >= 0 }
            .maxOfOrNull { it.lastPartitionSequence } ?: 0L
        val bidLevels = depthLevels(instrumentId, "BUY", "DESC", boundedLevels)
        val askLevels = depthLevels(instrumentId, "SELL", "ASC", boundedLevels)
        if (bidLevels.isEmpty() && askLevels.isEmpty()) return null
        val currency = projectionConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT COALESCE(MAX(currency), '') AS currency
                FROM ${names.orderLifecycleState}
                WHERE instrument_id = ?
                  AND status IN ('OPEN', 'PARTIALLY_FILLED')
                  AND remaining_quantity_units_num > 0
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, instrumentId)
                ps.executeQuery().use { rs ->
                    rs.next()
                    rs.getString("currency")
                }
            }
        }
        return MarketDataDepthSnapshot(
            projectionName = projectionName,
            sourceProjectionName = sourceProjectionName,
            instrumentId = instrumentId,
            bidLevels = bidLevels,
            askLevels = askLevels,
            currency = currency,
            levels = boundedLevels,
            lastPartitionSequence = lastPartitionSequence,
            lag = sourceStatus.lag,
            updatedAt = java.time.Instant.now().toString()
        )
    }

    private fun depthLevels(
        instrumentId: String,
        side: String,
        direction: String,
        levels: Int
    ): List<MarketDataDepthLevel> {
        require(direction == "ASC" || direction == "DESC") { "unsupported depth sort direction" }
        return projectionQueryList(
            """
            SELECT
              price_num::TEXT AS price,
              SUM(remaining_quantity_units_num)::TEXT AS quantity
            FROM (
              SELECT
                limit_price_num AS price_num,
                remaining_quantity_units_num
              FROM ${names.orderLifecycleState}
              WHERE instrument_id = ?
                AND side = ?
                AND order_type = 'LIMIT'
                AND status IN ('OPEN', 'PARTIALLY_FILLED')
                AND limit_price_num IS NOT NULL
                AND remaining_quantity_units_num > 0
            ) priced
            GROUP BY price_num
            ORDER BY price_num $direction
            LIMIT ?::INTEGER
            """.trimIndent(),
            instrumentId,
            side,
            levels.toString()
        ) {
            MarketDataDepthLevel(
                price = getString("price"),
                quantity = getString("quantity")
            )
        }
    }
}
