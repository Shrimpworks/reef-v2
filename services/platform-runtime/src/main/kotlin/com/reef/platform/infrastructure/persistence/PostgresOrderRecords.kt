package com.reef.platform.infrastructure.persistence

import com.reef.platform.domain.EngineOrderAccepted
import com.reef.platform.domain.EngineOrderRejected
import com.reef.platform.domain.ExecutionCreated
import com.reef.platform.domain.IntradayBar
import com.reef.platform.domain.OwnExecutionView
import com.reef.platform.domain.OwnOrderView
import com.reef.platform.domain.PersistedOrder
import com.reef.platform.domain.PublicTradeTapeEntry
import com.reef.platform.domain.RuntimeEvent
import com.reef.platform.domain.RuntimeOrderIdentity
import com.reef.platform.domain.SubmitOrderResult
import com.reef.platform.domain.TradeCreated
import com.reef.platform.domain.identity
import com.reef.platform.domain.orderIdentity
import com.reef.platform.domain.orderIdentities
import java.sql.Connection
import javax.sql.DataSource

private const val OrderSelectColumns =
    "order_id, engine_order_id, instrument_id, participant_id, account_id, side, order_type, " +
        "quantity_units, limit_price, currency, time_in_force, accepted_at, client_order_id, run_id, venue_session_id, partition_id"

/** Orders, fills, trades and events, and the results they came from. */
internal class PostgresOrderRecords(
    dataSource: DataSource,
    names: PostgresRuntimeSqlNames,
    projectionDataSource: DataSource
) : PostgresStore(dataSource, names, projectionDataSource), OrderRecordStore {
    private val runtimeEventSelect: String
        get() = """
            SELECT
              events.event_id,
              events.event_type,
              events.run_id,
              events.order_id,
              events.partition_id,
              events.trace_id,
              events.causation_id,
              events.correlation_id,
              events.actor_id,
              events.producer,
              events.schema_version,
              events.sequence_number,
              COALESCE(payloads.payload_json, events.payload_json)::TEXT AS payload_json,
              events.occurred_at
            FROM ${names.runtimeEvents} events
            LEFT JOIN ${names.runtimeEventPayloads} payloads ON payloads.event_id = events.event_id
        """.trimIndent()

    private val intradayBarIntervalText = mapOf(
        "1m" to "1 minute",
        "5m" to "5 minutes",
        "15m" to "15 minutes",
        "1h" to "1 hour"
    )

    override fun saveSubmitResult(commandId: String, result: SubmitOrderResult) {
        val accepted = result.accepted
        val rejected = result.rejected
        val resultType = if (accepted != null) "accepted" else "rejected"
        projectionConnection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO ${names.submitResults}(command_id, result_type, event_id, order_id, engine_order_id, code, reason, occurred_at, cancelled, matching_facts, run_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb, ?)
                ON CONFLICT (command_id) DO UPDATE SET
                  result_type = EXCLUDED.result_type,
                  event_id = EXCLUDED.event_id,
                  order_id = EXCLUDED.order_id,
                  engine_order_id = EXCLUDED.engine_order_id,
                  code = EXCLUDED.code,
                  reason = EXCLUDED.reason,
                  occurred_at = EXCLUDED.occurred_at,
                  cancelled = EXCLUDED.cancelled,
                  matching_facts = EXCLUDED.matching_facts,
                  run_id = EXCLUDED.run_id
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, commandId)
                ps.setString(2, resultType)
                ps.setString(3, accepted?.eventId ?: rejected?.eventId.orEmpty())
                ps.setString(4, accepted?.orderId ?: rejected?.orderId.orEmpty())
                ps.setString(5, accepted?.engineOrderId.orEmpty())
                ps.setString(6, rejected?.code.orEmpty())
                ps.setString(7, rejected?.reason.orEmpty())
                ps.setString(8, accepted?.occurredAt ?: rejected?.occurredAt.orEmpty())
                ps.setString(9, result.cancelled?.toJsonObject())
                ps.setString(10, result.matchingFactsJson())
                ps.setString(11, result.executions.firstOrNull()?.runId ?: result.trades.firstOrNull()?.runId.orEmpty())
                ps.executeUpdate()
            }
        }
    }

    override fun submitResult(commandId: String): SubmitOrderResult? {
        projectionConnection().use { conn ->
            conn.prepareStatement(
                "SELECT run_id, result_type, event_id, order_id, engine_order_id, code, reason, occurred_at, cancelled::TEXT AS cancellation_json, matching_facts::TEXT AS matching_facts_json FROM ${names.submitResults} WHERE command_id = ?"
            ).use { ps ->
                ps.setString(1, commandId)
                ps.executeQuery().use { rs ->
                    if (!rs.next()) return null
                    val resultType = rs.getString("result_type")
                    val orderId = rs.getString("order_id")
                    return if (resultType == "accepted") {
                        SubmitOrderResult(
                            cancelled = rs.getString("cancellation_json")?.let { cancellationFromResultPayload("{\"cancelled\":$it}") },
                            accepted = EngineOrderAccepted(
                                eventId = rs.getString("event_id"),
                                orderId = orderId,
                                engineOrderId = rs.getString("engine_order_id"),
                                occurredAt = rs.getString("occurred_at")
                            ),
                            executions = rs.getString("matching_facts_json")?.let { executionsFromResultPayload(it).map { fact -> fact.copy(runId = rs.getString("run_id")) } } ?: executionsForOrder(orderId).filter { it.runId == rs.getString("run_id") },
                            trades = rs.getString("matching_facts_json")?.let { tradesFromResultPayload(it).map { fact -> fact.copy(runId = rs.getString("run_id")) } } ?: tradesForOrder(orderId).filter { it.runId == rs.getString("run_id") }
                        )
                    } else {
                        SubmitOrderResult(
                            rejected = EngineOrderRejected(
                                eventId = rs.getString("event_id"),
                                orderId = orderId,
                                code = rs.getString("code"),
                                reason = rs.getString("reason"),
                                occurredAt = rs.getString("occurred_at")
                            )
                        )
                    }
                }
            }
        }
    }

    override fun persistSubmitOutcome(outcome: PersistableSubmitOutcome) {
        persistSubmitOutcomes(listOf(outcome))
    }

    override fun persistSubmitOutcome(
        commandId: String,
        result: SubmitOrderResult,
        acceptedOrder: PersistedOrder?,
        lifecycleEvents: List<RuntimeEvent>
    ) {
        // Keep sync-result writes on the same scope- and role-preserving path as projector batches.
        persistSubmitOutcomes(
            listOf(
                PersistableSubmitOutcome(
                    commandId = commandId,
                    result = result,
                    acceptedOrder = acceptedOrder,
                    lifecycleEvents = lifecycleEvents
                )
            )
        )
    }

    override fun persistSubmitOutcomes(outcomes: List<PersistableSubmitOutcome>) {
        if (outcomes.isEmpty()) return
        projectionConnection().use { conn ->
            persistSubmitOutcomePayloads(conn, outcomes.toJsonArray { it.toJsonObject() }, outcomes.size)
        }
    }

    fun persistSubmitOutcomePayloads(
        conn: Connection,
        payloadJson: String,
        expectedCount: Int,
        projectionStage: ProjectionStage = ProjectionStage.Full
    ) {
        val sql = if (projectionStage == ProjectionStage.Full) {
            "SELECT ${names.persistSubmitOutcomesFunction}(?::jsonb)"
        } else {
            "SELECT ${names.persistSubmitOutcomesFunction}(?::jsonb, ?)"
        }
        conn.prepareStatement(
            sql
        ).use { ps ->
            ps.setString(1, payloadJson)
            if (projectionStage != ProjectionStage.Full) {
                ps.setString(2, projectionStage.configValue)
            }
            ps.executeQuery().use { rs ->
                rs.next()
                check(rs.getLong(1) == expectedCount.toLong()) {
                    "Persisted submit outcome count did not match requested batch size"
                }
            }
        }
    }

    override fun saveAcceptedOrder(order: PersistedOrder) {
        projectionTransaction { conn ->
            conn.prepareStatement(
                """
                INSERT INTO ${names.orders}(order_id, engine_order_id, instrument_id, participant_id, account_id, side, order_type, quantity_units, limit_price, currency, time_in_force, accepted_at, client_order_id, run_id, venue_session_id, partition_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (run_id, order_id, partition_id) DO UPDATE SET
                  engine_order_id = EXCLUDED.engine_order_id,
                  instrument_id = EXCLUDED.instrument_id,
                  participant_id = EXCLUDED.participant_id,
                  account_id = EXCLUDED.account_id,
                  side = EXCLUDED.side,
                  order_type = EXCLUDED.order_type,
                  quantity_units = EXCLUDED.quantity_units,
                  limit_price = EXCLUDED.limit_price,
                  currency = EXCLUDED.currency,
                  time_in_force = EXCLUDED.time_in_force,
                  accepted_at = EXCLUDED.accepted_at,
                  client_order_id = EXCLUDED.client_order_id,
                  venue_session_id = EXCLUDED.venue_session_id
                WHERE EXCLUDED.engine_order_id <> '' OR ${names.orders}.engine_order_id = ''
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, order.orderId)
                ps.setString(2, order.engineOrderId)
                ps.setString(3, order.instrumentId)
                ps.setString(4, order.participantId)
                ps.setString(5, order.accountId)
                ps.setString(6, order.side)
                ps.setString(7, order.orderType)
                ps.setString(8, order.quantityUnits)
                ps.setString(9, order.limitPrice)
                ps.setString(10, order.currency)
                ps.setString(11, order.timeInForce)
                ps.setString(12, order.acceptedAt)
                ps.setString(13, order.clientOrderId)
                ps.setString(14, order.runId)
                ps.setString(15, order.venueSessionId)
                ps.setInt(16, order.partition)
                ps.executeUpdate()
            }
            markOrderLifecycleDirty(conn, listOf(order.identity))
        }
    }

    override fun saveExecutions(executions: List<ExecutionCreated>) {
        if (executions.isEmpty()) return
        projectionTransaction { conn ->
            conn.prepareStatement(
                """
                INSERT INTO ${names.executions}(event_id, execution_id, order_id, instrument_id, quantity_units, execution_price, currency, occurred_at, liquidity_role, run_id, partition_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO UPDATE SET
                  event_id = ${names.rejectExecutionReplayConflictFunction}(EXCLUDED.event_id)
                WHERE ROW(
                  ${names.executions}.execution_id,
                  ${names.executions}.order_id,
                  ${names.executions}.instrument_id,
                  ${names.executions}.quantity_units,
                  ${names.executions}.execution_price,
                  ${names.executions}.currency,
                  ${names.executions}.run_id,
                  ${names.executions}.partition_id,
                  ${names.executions}.occurred_at,
                  ${names.executions}.liquidity_role
                ) IS DISTINCT FROM ROW(
                  EXCLUDED.execution_id,
                  EXCLUDED.order_id,
                  EXCLUDED.instrument_id,
                  EXCLUDED.quantity_units,
                  EXCLUDED.execution_price,
                  EXCLUDED.currency,
                  EXCLUDED.run_id,
                  EXCLUDED.partition_id,
                  EXCLUDED.occurred_at,
                  EXCLUDED.liquidity_role
                )
                """.trimIndent()
            ).use { ps ->
                executions.forEach { execution ->
                    ps.setString(1, execution.eventId)
                    ps.setString(2, execution.executionId)
                    ps.setString(3, execution.orderId)
                    ps.setString(4, execution.instrumentId)
                    ps.setString(5, execution.quantityUnits)
                    ps.setString(6, execution.executionPrice)
                    ps.setString(7, execution.currency)
                    ps.setString(8, execution.occurredAt)
                    ps.setString(9, execution.liquidityRole)
                    ps.setString(10, execution.runId)
                    ps.setInt(11, execution.partition)
                    ps.addBatch()
                }
                ps.executeBatch()
            }
            markOrderLifecycleDirty(conn, executions.map { it.orderIdentity })
        }
    }

    override fun saveTrades(trades: List<TradeCreated>) {
        if (trades.isEmpty()) return
        projectionTransaction { conn ->
            conn.prepareStatement(
                """
                INSERT INTO ${names.trades}(event_id, trade_id, execution_id, buy_order_id, sell_order_id, instrument_id, quantity_units, price, currency, occurred_at, run_id, partition_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO UPDATE SET
                  event_id = ${names.rejectTradeReplayConflictFunction}(EXCLUDED.event_id)
                WHERE ROW(
                  ${names.trades}.trade_id,
                  ${names.trades}.execution_id,
                  ${names.trades}.buy_order_id,
                  ${names.trades}.sell_order_id,
                  ${names.trades}.instrument_id,
                  ${names.trades}.quantity_units,
                  ${names.trades}.price,
                  ${names.trades}.currency,
                  ${names.trades}.run_id,
                  ${names.trades}.partition_id,
                  ${names.trades}.occurred_at
                ) IS DISTINCT FROM ROW(
                  EXCLUDED.trade_id,
                  EXCLUDED.execution_id,
                  EXCLUDED.buy_order_id,
                  EXCLUDED.sell_order_id,
                  EXCLUDED.instrument_id,
                  EXCLUDED.quantity_units,
                  EXCLUDED.price,
                  EXCLUDED.currency,
                  EXCLUDED.run_id,
                  EXCLUDED.partition_id,
                  EXCLUDED.occurred_at
                )
                """.trimIndent()
            ).use { ps ->
                trades.forEach { trade ->
                    ps.setString(1, trade.eventId)
                    ps.setString(2, trade.tradeId)
                    ps.setString(3, trade.executionId)
                    ps.setString(4, trade.buyOrderId)
                    ps.setString(5, trade.sellOrderId)
                    ps.setString(6, trade.instrumentId)
                    ps.setString(7, trade.quantityUnits)
                    ps.setString(8, trade.price)
                    ps.setString(9, trade.currency)
                    ps.setString(10, trade.occurredAt)
                    ps.setString(11, trade.runId)
                    ps.setInt(12, trade.partition)
                    ps.addBatch()
                }
                ps.executeBatch()
            }
            markOrderLifecycleDirty(conn, trades.flatMap { it.orderIdentities })
        }
    }

    override fun saveEvent(event: RuntimeEvent) {
        saveEvents(listOf(event))
    }

    override fun saveEvents(events: List<RuntimeEvent>) {
        if (events.isEmpty()) return
        require(events.map { it.eventId }.toSet().size == events.size) { "duplicate runtime event ID in batch" }
        val payload = "[{\"events\":${events.toJsonArray { it.toJsonObject() }}}]"
        projectionTransaction { conn ->
            conn.prepareStatement("SELECT ${names.persistSubmitOutcomeTimelineStageFunction}(?::jsonb)").use { ps ->
                ps.setString(1, payload)
                ps.executeQuery().close()
            }
        }
    }

    private fun <T> projectionTransaction(action: (Connection) -> T): T = projectionConnection().use { conn ->
        val previousAutoCommit = conn.autoCommit
        conn.autoCommit = false
        try {
            val result = action(conn)
            conn.commit()
            result
        } catch (error: Exception) {
            conn.rollback()
            throw error
        } finally {
            conn.autoCommit = previousAutoCommit
        }
    }

    private fun markOrderLifecycleDirty(conn: Connection, identities: List<RuntimeOrderIdentity>) {
        conn.prepareStatement(
            "INSERT INTO ${names.orderLifecycleDirty} AS dirty(run_id, order_id, partition_id) VALUES (?, ?, ?) " +
                "ON CONFLICT (run_id, order_id, partition_id) DO UPDATE SET dirtied_at = dirty.dirtied_at WHERE FALSE"
        ).use { ps ->
            identities.distinct().sortedWith(compareBy<RuntimeOrderIdentity> { it.runId }.thenBy { it.orderId }.thenBy { it.partition }).forEach {
                ps.setString(1, it.runId)
                ps.setString(2, it.orderId)
                ps.setInt(3, it.partition)
                ps.addBatch()
            }
            ps.executeBatch()
        }
    }

    override fun acceptedOrder(orderId: String, runId: String): PersistedOrder? = projectionQueryList(
        "SELECT $OrderSelectColumns FROM ${names.orders} WHERE run_id = ? AND order_id = ?", runId, orderId
    ) { toPersistedOrder() }.singleOrNull()

    override fun acceptedOrder(orderId: String): PersistedOrder? = projectionQueryList(
        "SELECT $OrderSelectColumns FROM ${names.orders} WHERE order_id = ? LIMIT 2", orderId
    ) { toPersistedOrder() }.singleOrNull()

    override fun acceptedOrders(orderIds: Set<String>): Map<String, PersistedOrder> {
        if (orderIds.isEmpty()) return emptyMap()
        val placeholders = orderIds.joinToString(",") { "?" }
        return projectionQueryList(
            "SELECT $OrderSelectColumns FROM ${names.orders} WHERE order_id IN ($placeholders)",
            *orderIds.toTypedArray()
        ) { toPersistedOrder() }.groupBy { it.orderId }.mapNotNull { (id, rows) -> rows.singleOrNull()?.let { id to it } }.toMap()
    }

    override fun findOrderByClientOrderId(participantId: String, clientOrderId: String, runId: String?): PersistedOrder? {
        val runFilter = if (runId == null) "" else "AND run_id = ?"
        val params = listOfNotNull(participantId, clientOrderId, runId).toTypedArray()
        val candidates = projectionQueryList(
            "SELECT $OrderSelectColumns FROM ${names.orders} WHERE participant_id = ? AND client_order_id = ? $runFilter " +
                "ORDER BY accepted_at_ts DESC NULLS LAST, accepted_at DESC, order_id DESC", *params
        ) { toPersistedOrder() }
        return if (candidates.map { it.runId }.distinct().size > 1) null else candidates.firstOrNull()
    }

    override fun acceptedOrders(): List<PersistedOrder> = projectionQueryList(
        """
        SELECT $OrderSelectColumns
        FROM ${names.orders} ORDER BY accepted_at_ts NULLS LAST, accepted_at, order_id
        """.trimIndent()
    ) {
        toPersistedOrder()
    }

    private fun java.sql.ResultSet.toPersistedOrder(): PersistedOrder {
        return PersistedOrder(
            orderId = getString("order_id"),
            engineOrderId = getString("engine_order_id"),
            instrumentId = getString("instrument_id"),
            participantId = getString("participant_id"),
            accountId = getString("account_id"),
            side = getString("side"),
            orderType = getString("order_type"),
            quantityUnits = getString("quantity_units"),
            limitPrice = getString("limit_price"),
            currency = getString("currency"),
            timeInForce = getString("time_in_force"),
            acceptedAt = getString("accepted_at"),
            clientOrderId = getString("client_order_id"),
            runId = getString("run_id"),
            venueSessionId = getString("venue_session_id"),
            partition = getInt("partition_id")
        )
    }

    override fun ordersForParticipant(
        participantId: String,
        openOnly: Boolean,
        instrumentId: String,
        limit: Int
    ): List<OwnOrderView> {
        val statusFilter = if (openOnly) "AND ols.status IN ('OPEN', 'PARTIALLY_FILLED')" else ""
        val instrumentFilter = if (instrumentId.isBlank()) "" else "AND ols.instrument_id = ?"
        val boundedLimit = limit.coerceIn(0, 500)
        val limitClause = if (boundedLimit > 0) "LIMIT ?::integer" else ""
        val params = buildList {
            add(participantId)
            if (instrumentId.isNotBlank()) add(instrumentId)
            if (boundedLimit > 0) add(boundedLimit.toString())
        }
        val lifecycleOrders = projectionQueryList(
            """
            SELECT ols.order_id, ols.instrument_id, ols.side, ols.original_quantity_units, ols.remaining_quantity_units, ols.limit_price, ols.status
            FROM ${names.orderLifecycleState} ols
            WHERE ols.participant_id = ?
            $instrumentFilter
            $statusFilter
            ORDER BY ols.accepted_at
            $limitClause
            """.trimIndent(),
            *params.toTypedArray()
        ) {
            OwnOrderView(
                orderId = getString("order_id"),
                instrumentId = getString("instrument_id"),
                side = getString("side"),
                quantityUnits = getString("original_quantity_units"),
                remainingQuantityUnits = getString("remaining_quantity_units"),
                limitPrice = getString("limit_price"),
                status = getString("status")
            )
        }
        if (lifecycleOrders.isNotEmpty()) return lifecycleOrders
        return acceptedOrdersForParticipantFallback(participantId, instrumentId, boundedLimit)
    }

    private fun acceptedOrdersForParticipantFallback(
        participantId: String,
        instrumentId: String,
        boundedLimit: Int
    ): List<OwnOrderView> {
        val instrumentFilter = if (instrumentId.isBlank()) "" else "AND instrument_id = ?"
        val limitClause = if (boundedLimit > 0) "LIMIT ?::integer" else ""
        val params = buildList {
            add(participantId)
            if (instrumentId.isNotBlank()) add(instrumentId)
            if (boundedLimit > 0) add(boundedLimit.toString())
        }
        val sql = """
            SELECT order_id, instrument_id, side, quantity_units, limit_price
            FROM ${names.orders}
            WHERE participant_id = ?
            $instrumentFilter
            ORDER BY accepted_at_ts DESC NULLS LAST, accepted_at DESC, order_id DESC
            $limitClause
            """.trimIndent()
        val mapOrder: java.sql.ResultSet.() -> OwnOrderView = {
            OwnOrderView(
                orderId = getString("order_id"),
                instrumentId = getString("instrument_id"),
                side = getString("side"),
                quantityUnits = getString("quantity_units"),
                remainingQuantityUnits = getString("quantity_units"),
                limitPrice = getString("limit_price"),
                status = "OPEN"
            )
        }
        val projectionOrders = projectionQueryList(sql, *params.toTypedArray(), map = mapOrder)
        if (projectionOrders.isNotEmpty() || !projectionStoreSeparated()) return projectionOrders
        return queryList(sql, *params.toTypedArray(), map = mapOrder)
    }

    override fun executionsForParticipant(
        participantId: String,
        instrumentId: String,
        runId: String,
        limit: Int
    ): List<OwnExecutionView> {
        val instrumentFilter = if (instrumentId.isBlank()) "" else "AND e.instrument_id = ?"
        val runFilter = if (runId.isBlank()) "" else "AND o.run_id = ?"
        val boundedLimit = limit.coerceIn(0, 500)
        val limitClause = if (boundedLimit > 0) "LIMIT ?::integer" else ""
        val params = buildList {
            add(participantId)
            if (instrumentId.isNotBlank()) add(instrumentId)
            if (runId.isNotBlank()) add(runId)
            if (boundedLimit > 0) add(boundedLimit.toString())
        }
        return projectionQueryList(
            """
            SELECT e.execution_id, e.order_id, e.instrument_id, o.side, e.quantity_units, e.execution_price, e.currency, e.occurred_at, e.liquidity_role
            FROM ${names.executions} e
            JOIN ${names.orders} o ON o.run_id = e.run_id AND o.order_id = e.order_id AND o.partition_id = e.partition_id
            WHERE o.participant_id = ?
            $instrumentFilter
            $runFilter
            ORDER BY e.occurred_at_ts NULLS LAST, e.occurred_at, e.execution_id
            $limitClause
            """.trimIndent(),
            *params.toTypedArray()
        ) {
            OwnExecutionView(
                executionId = getString("execution_id"),
                orderId = getString("order_id"),
                instrumentId = getString("instrument_id"),
                side = getString("side"),
                quantityUnits = getString("quantity_units"),
                executionPrice = getString("execution_price"),
                currency = getString("currency"),
                occurredAt = getString("occurred_at"),
                liquidityRole = getString("liquidity_role")
            )
        }
    }

    override fun executionsForOrder(orderId: String): List<ExecutionCreated> = projectionQueryList(
        "SELECT run_id, partition_id, event_id, execution_id, order_id, instrument_id, quantity_units, execution_price, currency, occurred_at, liquidity_role FROM ${names.executions} WHERE order_id = ? ORDER BY occurred_at_ts NULLS LAST, occurred_at, event_id",
        orderId
    ) {
        ExecutionCreated(
            eventId = getString("event_id"),
            executionId = getString("execution_id"),
            orderId = getString("order_id"),
            instrumentId = getString("instrument_id"),
            quantityUnits = getString("quantity_units"),
            executionPrice = getString("execution_price"),
            currency = getString("currency"),
            occurredAt = getString("occurred_at"),
            liquidityRole = getString("liquidity_role"),
            runId = getString("run_id"),
            partition = getInt("partition_id")
        )
    }

    override fun trades(): List<TradeCreated> = projectionQueryList(
        "SELECT run_id, partition_id, event_id, trade_id, execution_id, buy_order_id, sell_order_id, instrument_id, quantity_units, price, currency, occurred_at FROM ${names.trades} ORDER BY occurred_at_ts NULLS LAST, occurred_at, event_id"
    ) {
        toTradeCreated()
    }

    override fun recentTrades(limit: Int): List<TradeCreated> = projectionQueryList(
        "SELECT run_id, partition_id, event_id, trade_id, execution_id, buy_order_id, sell_order_id, instrument_id, quantity_units, price, currency, occurred_at FROM ${names.trades} ORDER BY occurred_at_ts DESC NULLS LAST, occurred_at DESC, event_id DESC LIMIT ?::integer",
        limit.coerceIn(0, 500).toString()
    ) {
        toTradeCreated()
    }.asReversed()

    override fun tradesForOrder(orderId: String): List<TradeCreated> = projectionQueryList(
        """
        SELECT run_id, partition_id, event_id, trade_id, execution_id, buy_order_id, sell_order_id, instrument_id, quantity_units, price, currency, occurred_at
        FROM ${names.trades} WHERE buy_order_id = ? OR sell_order_id = ? ORDER BY occurred_at_ts NULLS LAST, occurred_at, event_id
        """.trimIndent(),
        orderId,
        orderId
    ) {
        toTradeCreated()
    }

    private fun java.sql.ResultSet.toTradeCreated(): TradeCreated {
        return TradeCreated(
            eventId = getString("event_id"),
            tradeId = getString("trade_id"),
            executionId = getString("execution_id"),
            buyOrderId = getString("buy_order_id"),
            sellOrderId = getString("sell_order_id"),
            instrumentId = getString("instrument_id"),
            quantityUnits = getString("quantity_units"),
            price = getString("price"),
            currency = getString("currency"),
            occurredAt = getString("occurred_at"),
            runId = getString("run_id"),
            partition = getInt("partition_id")
        )
    }

    override fun tradeTape(instrumentId: String, limit: Int, beforeSequence: Long?): List<PublicTradeTapeEntry> {
        val effectiveLimit = limit.coerceIn(1, 500)
        return if (beforeSequence != null) {
            projectionQueryList(
                """
                SELECT sequence, trade_id, instrument_id, quantity_units, price, currency, occurred_at
                FROM ${names.trades}
                WHERE instrument_id = ? AND sequence < ?::bigint
                ORDER BY sequence DESC
                LIMIT ?::integer
                """.trimIndent(),
                instrumentId,
                beforeSequence.toString(),
                effectiveLimit.toString()
            ) { toPublicTradeTapeEntry() }
        } else {
            projectionQueryList(
                """
                SELECT sequence, trade_id, instrument_id, quantity_units, price, currency, occurred_at
                FROM ${names.trades}
                WHERE instrument_id = ?
                ORDER BY sequence DESC
                LIMIT ?::integer
                """.trimIndent(),
                instrumentId,
                effectiveLimit.toString()
            ) { toPublicTradeTapeEntry() }
        }
    }

    override fun intradayBars(instrumentId: String, interval: String, start: String, end: String): List<IntradayBar> {
        val intervalText = intradayBarIntervalText[interval] ?: return emptyList()
        return projectionQueryList(
            """
            WITH bucketed AS (
              SELECT
                date_bin(?::interval, occurred_at_ts, TIMESTAMPTZ '2000-01-01') AS bucket_start,
                price_num,
                quantity_units_num AS qty_num,
                sequence
              FROM ${names.trades}
              WHERE instrument_id = ?
                AND occurred_at_ts >= ?::timestamptz
                AND occurred_at_ts < ?::timestamptz
                AND price_num IS NOT NULL
                AND quantity_units_num IS NOT NULL
            )
            SELECT
              bucket_start::text AS bucket_start,
              (bucket_start + ?::interval)::text AS bucket_end,
              (array_agg(price_num ORDER BY sequence ASC))[1] AS open,
              MAX(price_num) AS high,
              MIN(price_num) AS low,
              (array_agg(price_num ORDER BY sequence DESC))[1] AS close,
              SUM(qty_num) AS volume
            FROM bucketed
            GROUP BY bucket_start
            ORDER BY bucket_start
            """.trimIndent(),
            intervalText,
            instrumentId,
            start,
            end,
            intervalText
        ) {
            IntradayBar(
                instrumentId = instrumentId,
                start = getString("bucket_start"),
                end = getString("bucket_end"),
                open = getString("open"),
                high = getString("high"),
                low = getString("low"),
                close = getString("close"),
                volume = getString("volume")
            )
        }
    }

    private fun java.sql.ResultSet.toPublicTradeTapeEntry(): PublicTradeTapeEntry {
        return PublicTradeTapeEntry(
            sequence = getLong("sequence"),
            tradeId = getString("trade_id"),
            instrumentId = getString("instrument_id"),
            quantityUnits = getString("quantity_units"),
            price = getString("price"),
            currency = getString("currency"),
            occurredAt = getString("occurred_at")
        )
    }

    override fun eventsForOrder(orderId: String): List<RuntimeEvent> = queryEvents(
        """
        $runtimeEventSelect
        WHERE events.order_id = ?
        ORDER BY events.trace_id, events.sequence_number
        """.trimIndent(),
        orderId
    )

    override fun eventsForTrace(traceId: String): List<RuntimeEvent> = queryEvents(
        """
        $runtimeEventSelect
        WHERE events.trace_id = ?
        ORDER BY events.sequence_number
        """.trimIndent(),
        traceId
    )

    override fun events(): List<RuntimeEvent> = queryEvents(
        """
        $runtimeEventSelect
        ORDER BY events.trace_id, events.sequence_number
        """.trimIndent()
    )

    override fun recentEvents(limit: Int): List<RuntimeEvent> = queryEvents(
        """
        $runtimeEventSelect
        ORDER BY events.occurred_at_ts DESC NULLS LAST, events.event_id_uuid DESC NULLS LAST, events.event_id DESC
        LIMIT ?::integer
        """.trimIndent(),
        limit.coerceIn(0, 500).toString()
    ).asReversed()

    private fun queryEvents(sql: String, vararg params: String): List<RuntimeEvent> = projectionQueryList(sql, *params) {
        RuntimeEvent(
            eventId = getString("event_id"),
            eventType = getString("event_type"),
            orderId = getString("order_id"),
            traceId = getString("trace_id"),
            causationId = getString("causation_id"),
            correlationId = getString("correlation_id"),
            producer = getString("producer"),
            schemaVersion = getString("schema_version"),
            sequenceNumber = getLong("sequence_number"),
            occurredAt = getString("occurred_at"),
            actorId = getString("actor_id"),
            payloadJson = getString("payload_json"),
            runId = getString("run_id"),
            partition = getInt("partition_id")
        )
    }
}
