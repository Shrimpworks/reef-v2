package com.reef.platform.infrastructure.persistence

import com.reef.platform.domain.RuntimeOrderIdentity
import javax.sql.DataSource

/** Where each order stands now. */
internal class PostgresOrderLifecycle(
    dataSource: DataSource,
    names: PostgresRuntimeSqlNames,
    projectionDataSource: DataSource
) : PostgresStore(dataSource, names, projectionDataSource), OrderLifecycleStore {
    override fun rebuildOrderLifecycleState(): Long {
        projectionConnection().use { conn ->
            val previousAutoCommit = conn.autoCommit
            conn.autoCommit = false
            try {
                conn.prepareStatement("DELETE FROM ${names.orderLifecycleState}").use { ps ->
                    ps.executeUpdate()
                }
                val inserted = conn.prepareStatement(
                    """
                    WITH execution_totals AS (
                      SELECT
                        run_id, order_id, partition_id,
                        SUM(quantity_units::NUMERIC) AS filled_quantity_units
                      FROM ${names.executions}
                      WHERE quantity_units ~ '^[0-9]+(\.[0-9]+)?$'
                      GROUP BY run_id, order_id, partition_id
                    ),
                    latest_modify AS (
                      SELECT DISTINCT ON (run_id, order_id, partition_id)
                        run_id, order_id, partition_id,
                        COALESCE(NULLIF(modify_quantity_units, ''), '') AS modified_quantity_units,
                        COALESCE(NULLIF(modify_limit_price, ''), '') AS modified_limit_price,
                        occurred_at
                      FROM ${names.runtimeEvents}
                      WHERE event_type = 'OrderModified'
                      ORDER BY run_id, order_id, partition_id,
                        CASE WHEN producer = 'venue-event-batch-projector' THEN sequence_number END DESC NULLS LAST,
                        occurred_at_ts DESC NULLS LAST,
                        occurred_at DESC,
                        sequence_number DESC,
                        event_id_uuid DESC NULLS LAST,
                        event_id DESC
                    ),
                    order_event_state AS (
                      SELECT
                        run_id, order_id, partition_id,
                        BOOL_OR(event_type = 'OrderCancelled') AS cancelled,
                        BOOL_OR(event_type = 'OrderRejected') AND NOT BOOL_OR(event_type = 'OrderAccepted') AS rejected,
                        COALESCE(MAX(NULLIF(occurred_at, '')), '') AS last_event_at
                      FROM ${names.runtimeEvents}
                      GROUP BY run_id, order_id, partition_id
                    ),
                    shaped AS (
                      SELECT
                        orders.run_id, orders.order_id, orders.partition_id,
                        orders.engine_order_id,
                        orders.instrument_id,
                        orders.participant_id,
                        orders.account_id,
                        orders.side,
                        orders.order_type,
                        orders.quantity_units AS original_quantity_units,
                        COALESCE(NULLIF(latest_modify.modified_quantity_units, ''), orders.quantity_units) AS current_quantity_units,
                        COALESCE(NULLIF(latest_modify.modified_limit_price, ''), orders.limit_price) AS current_limit_price,
                        orders.currency,
                        orders.time_in_force,
                        orders.accepted_at,
                        COALESCE(execution_totals.filled_quantity_units, 0) AS filled_quantity_units,
                        COALESCE(order_event_state.cancelled, FALSE) AS cancelled,
                        COALESCE(order_event_state.rejected, FALSE) AS rejected,
                        COALESCE(NULLIF(order_event_state.last_event_at, ''), orders.accepted_at) AS last_event_at
                      FROM ${names.orders} orders
                      LEFT JOIN execution_totals ON execution_totals.run_id = orders.run_id AND execution_totals.order_id = orders.order_id AND execution_totals.partition_id = orders.partition_id
                      LEFT JOIN latest_modify ON latest_modify.run_id = orders.run_id AND latest_modify.order_id = orders.order_id AND latest_modify.partition_id = orders.partition_id
                      LEFT JOIN order_event_state ON order_event_state.run_id = orders.run_id AND order_event_state.order_id = orders.order_id AND order_event_state.partition_id = orders.partition_id
                      WHERE COALESCE(NULLIF(latest_modify.modified_quantity_units, ''), orders.quantity_units) ~ '^[0-9]+(\.[0-9]+)?$'
                    ),
                    calculated AS (
                      SELECT
                        *,
                        GREATEST(current_quantity_units::NUMERIC - filled_quantity_units, 0) AS remaining_quantity_units,
                        CASE
                          WHEN current_limit_price ~ '^-?[0-9]+(\.[0-9]+)?$' THEN current_limit_price::NUMERIC
                          ELSE NULL
                        END AS current_limit_price_num
                      FROM shaped
                    )
                    INSERT INTO ${names.orderLifecycleState}(
                      run_id, order_id, partition_id,
                      engine_order_id,
                      instrument_id,
                      participant_id,
                      account_id,
                      side,
                      order_type,
                      original_quantity_units,
                      remaining_quantity_units,
                      filled_quantity_units,
                      limit_price,
                      currency,
                      time_in_force,
                      status,
                      accepted_at,
                      last_event_at,
                      updated_at,
                      original_quantity_units_num,
                      remaining_quantity_units_num,
                      filled_quantity_units_num,
                      limit_price_num
                    )
                    SELECT
                      run_id, order_id, partition_id,
                      engine_order_id,
                      instrument_id,
                      participant_id,
                      account_id,
                      side,
                      order_type,
                      original_quantity_units,
                      CASE WHEN cancelled OR rejected THEN '0' ELSE remaining_quantity_units::TEXT END,
                      filled_quantity_units::TEXT,
                      current_limit_price,
                      currency,
                      time_in_force,
                      CASE
                        WHEN rejected THEN 'REJECTED'
                        WHEN cancelled THEN 'CANCELLED'
                        WHEN current_quantity_units::NUMERIC > 0 AND remaining_quantity_units = 0 THEN 'FILLED'
                        WHEN filled_quantity_units > 0 THEN 'PARTIALLY_FILLED'
                        ELSE 'OPEN'
                      END,
                      accepted_at,
                      last_event_at,
                      now(),
                      original_quantity_units::NUMERIC,
                      CASE WHEN cancelled OR rejected THEN 0 ELSE remaining_quantity_units END,
                      filled_quantity_units,
                      current_limit_price_num
                    FROM calculated
                    ORDER BY order_id
                    """.trimIndent()
                ).use { ps ->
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

    override fun projectOrderLifecycleState(batchSize: Int): Long {
        if (batchSize <= 0) return 0
        projectionConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT ${names.projectOrderLifecycleStateFunction}(?)
                """.trimIndent()
            ).use { ps ->
                ps.setInt(1, batchSize)
                ps.executeQuery().use { rs ->
                    rs.next()
                    return rs.getLong(1)
                }
            }
        }
    }

    override fun orderLifecycleState(identity: RuntimeOrderIdentity): OrderLifecycleState? {
        return projectionQueryList(
            """
            SELECT
              order_id,
              engine_order_id,
              instrument_id,
              participant_id,
              account_id,
              side,
              order_type,
              original_quantity_units,
              remaining_quantity_units,
              filled_quantity_units,
              limit_price,
              currency,
              time_in_force,
              status,
              accepted_at,
              last_event_at,
              updated_at::TEXT AS updated_at
            FROM ${names.orderLifecycleState}
            WHERE run_id = ? AND order_id = ? AND partition_id = ?::integer
            """.trimIndent(),
            identity.runId, identity.orderId, identity.partition.toString()
        ) {
            OrderLifecycleState(
                orderId = getString("order_id"),
                engineOrderId = getString("engine_order_id"),
                instrumentId = getString("instrument_id"),
                participantId = getString("participant_id"),
                accountId = getString("account_id"),
                side = getString("side"),
                orderType = getString("order_type"),
                originalQuantityUnits = getString("original_quantity_units"),
                remainingQuantityUnits = getString("remaining_quantity_units"),
                filledQuantityUnits = getString("filled_quantity_units"),
                limitPrice = getString("limit_price"),
                currency = getString("currency"),
                timeInForce = getString("time_in_force"),
                status = getString("status"),
                acceptedAt = getString("accepted_at"),
                lastEventAt = getString("last_event_at"),
                updatedAt = getString("updated_at")
            )
        }.firstOrNull()
    }

    override fun orderLifecycleState(orderId: String): OrderLifecycleState? {
        return projectionQueryList(
            """
            SELECT
              order_id,
              engine_order_id,
              instrument_id,
              participant_id,
              account_id,
              side,
              order_type,
              original_quantity_units,
              remaining_quantity_units,
              filled_quantity_units,
              limit_price,
              currency,
              time_in_force,
              status,
              accepted_at,
              last_event_at,
              updated_at::TEXT AS updated_at
            FROM ${names.orderLifecycleState}
            WHERE order_id = ?
            """.trimIndent(),
            orderId
        ) {
            OrderLifecycleState(
                orderId = getString("order_id"),
                engineOrderId = getString("engine_order_id"),
                instrumentId = getString("instrument_id"),
                participantId = getString("participant_id"),
                accountId = getString("account_id"),
                side = getString("side"),
                orderType = getString("order_type"),
                originalQuantityUnits = getString("original_quantity_units"),
                remainingQuantityUnits = getString("remaining_quantity_units"),
                filledQuantityUnits = getString("filled_quantity_units"),
                limitPrice = getString("limit_price"),
                currency = getString("currency"),
                timeInForce = getString("time_in_force"),
                status = getString("status"),
                acceptedAt = getString("accepted_at"),
                lastEventAt = getString("last_event_at"),
                updatedAt = getString("updated_at")
            )
        }.singleOrNull()
    }
}
