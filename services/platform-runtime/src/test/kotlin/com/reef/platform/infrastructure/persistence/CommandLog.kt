package com.reef.platform.infrastructure.persistence

import com.reef.platform.TestDatabase
import com.reef.platform.domain.RuntimeOrderIdentity
import java.util.UUID
import javax.sql.DataSource
import kotlin.test.assertEquals
import kotlin.test.assertNull

/** What a command asks for; a cancel ignores the size and the price. */
internal data class Terms(val quantity: Int = 10, val price: Int = 100, val participant: String = "participant")

/** What the order views should show for one order. */
internal data class View(val status: String, val terms: Terms, val quantity: Int = terms.quantity, val price: Int = terms.price, val filled: Int = 0)

/** Two partitions of the command log, their results as the engine publishes them, and the store under test. */
internal class CommandLog(val persistence: RuntimePersistence, private val staged: Boolean) {
    /** The partition that commands go to, and the one whose orders are looked at. */
    var partition = 1
    private val positions = mutableMapOf<Int, Long>()
    private val views = UUID.randomUUID().toString().take(8)
    private lateinit var tag: String
    private val time get() = "2026-10-01T00:00:0${clock()}Z"

    /** Each history has its own orders and commands. */
    var number = 0
        private set

    /** The client's clock, which promises nothing. */
    var clock: () -> Int = { 0 }

    fun startHistory(number: Int) {
        this.number = number
        tag = UUID.randomUUID().toString().take(8)
    }

    private fun nextPosition() = ((positions[partition] ?: (partition.toLong() shl 48)) + 1).also { positions[partition] = it }

    fun id(name: String) = if (name.isEmpty()) "" else "$name-$tag"

    /** [filled] units trade: with [against], another order of the same run, if there is one. */
    fun accepted(command: String, order: String, type: String = "SubmitOrder", filled: Int = 0, run: String = "", terms: Terms = Terms(), against: String = "", restCancelled: Boolean = false): VenueCommandOutcomeFact {
        val fills = listOf(order, against).filter { filled > 0 && it.isNotEmpty() }.joinToString(",") {
            """{"eventId":"fill-$it-${id(command)}","executionId":"fill-${id(command)}","orderId":"${id(it)}","instrumentId":"AAPL","quantityUnits":"$filled","executionPrice":"100","currency":"USD","occurredAt":"$time","liquidityRole":"TAKER"}"""
        }
        val trade = """{"eventId":"trade-${id(command)}","tradeId":"trade-${id(command)}","executionId":"fill-${id(command)}","buyOrderId":"${id(order)}","sellOrderId":"${id(against)}","instrumentId":"AAPL","quantityUnits":"$filled","price":"100","currency":"USD","occurredAt":"$time"}"""
        val change = if (type == "ModifyOrder") ""","quantityUnits":"${terms.quantity}","limitPrice":"${terms.price}"""" else ""
        val rest = if (restCancelled) ""","cancelled":{"eventId":"evt-cancelled-${id(command)}","orderId":"${id(order)}","cancelledQuantityUnits":"1","reason":"IOC_REMAINDER","occurredAt":"$time"}""" else ""
        return result(command, order, type, "accepted", "", run, terms, """"accepted":{"eventId":"evt-command-outcome-${id(command)}","orderId":"${id(order)}","engineOrderId":"eng-${id(order)}","occurredAt":"$time"},"executions":[$fills],"trades":[${if (filled > 0 && against.isNotEmpty()) trade else ""}]$change$rest""")
    }

    fun refused(command: String, order: String, code: String, type: String = "SubmitOrder", run: String = "", terms: Terms = Terms()) =
        result(command, order, type, "rejected", code, run, terms, """"rejected":{"eventId":"evt-command-outcome-${id(command)}","orderId":"${id(order)}","code":"$code","reason":"refused","occurredAt":"$time"}""")

    fun unreadable() = VenueCommandOutcomeFact("", "SubmitOrder", nextPosition(), 1, "hash", "AAPL", "", "failed", "DECODE_ERROR", """{"rejected":{"code":"DECODE_ERROR","reason":"unreadable"}}""")

    /** A command of a type the engine does not know. Intake sends none; somebody wrote it to the log by hand. */
    fun unknown(command: String) = VenueCommandOutcomeFact(id(command), "Dance", nextPosition(), 1, "hash", "AAPL", "", "failed", "UNSUPPORTED_COMMAND_TYPE", """{"rejected":{"code":"UNSUPPORTED_COMMAND_TYPE","reason":"unsupported command type: Dance"}}""")

    private fun result(command: String, order: String, type: String, status: String, code: String, run: String, terms: Terms, body: String): VenueCommandOutcomeFact {
        val fact = if (type != "SubmitOrder") {
            if (run.isEmpty()) "" else ""","runId":"${id(run)}""""
        } else {
            ""","acceptedOrder":{"orderId":"${id(order)}","engineOrderId":"${if (status == "accepted") "eng-${id(order)}" else ""}","runId":"${id(run)}","venueSessionId":"session","instrumentId":"AAPL","participantId":"${id(terms.participant)}","accountId":"account","side":"BUY","orderType":"LIMIT","quantityUnits":"${terms.quantity}","limitPrice":"${terms.price}","currency":"USD","timeInForce":"DAY","acceptedAt":"$time"}"""
        }
        return VenueCommandOutcomeFact(id(command), type, nextPosition(), 1, "hash", "AAPL", id(order), status, code, "{$body$fact}")
    }

    fun materialize(results: List<VenueCommandOutcomeFact>): Long {
        val name = UUID.randomUUID().toString()
        val batch = VenueEventBatchFact(name, "shard", partition, "commands", "events-$tag", results.first().streamSequence, results.last().streamSequence, results.size, time, payloadChecksum = name, outcomes = results)
        return persistence.materializeVenueEventBatches(listOf(batch)).also {
            assertEquals(0, persistence.materializeVenueEventBatches(listOf(batch)), "a batch delivered twice is stored once")
        }
    }

    /** Stores a batch, then brings the order views up to date: nothing may be left behind. */
    fun store(vararg results: VenueCommandOutcomeFact) {
        assertEquals(results.size.toLong(), materialize(results.toList()), "every result is stored")
        assertEquals(results.size.toLong(), project(listOf(partition)), "every result reaches the views")
    }

    /** Brings the order views up to date with everything stored in [partitions]. */
    fun project(partitions: List<Int>): Long {
        val stages = if (staged) listOf(ProjectionStage.CommandStatus, ProjectionStage.Timeline) else listOf(ProjectionStage.Full)
        val counts = stages.map { persistence.projectCanonicalCommandOutcomes("views-$views-$it", 500, partitions, true, "", it) }
        while (persistence.projectOrderLifecycleState(500) > 0) Unit
        return counts.distinct().single()
    }

    fun assertFirstResult(command: String, status: String, order: String) {
        val stored = persistence.canonicalCommandOutcome(id(command))
        assertEquals(status to id(order), stored?.let { it.resultStatus to it.orderId }, "the first result keeps the id")
        val answer = persistence.submitResult(id(command))
        assertEquals(id(order), answer?.accepted?.orderId ?: answer?.rejected?.orderId)
        if (status == "accepted") assertNull(answer?.rejected)
    }

    fun assertStatuses(vararg expected: Pair<String, String>) {
        for ((order, status) in expected) {
            val state = persistence.orderLifecycleState(RuntimeOrderIdentity("", id(order), partition))
            assertEquals(status, state?.status, "status of $order in history $number")
            assertEquals("eng-${id(order)}", state?.engineOrderId, "engine id of $order")
        }
        assertEquals(expected.map { id(it.first) }.toSet(), persistence.ordersForParticipant(id("participant"), false).map { it.orderId }.toSet())
    }

    /** What the views show for [order] of [run], or null if they do not know it. */
    fun view(order: String, run: String = ""): String? =
        persistence.orderLifecycleState(RuntimeOrderIdentity(id(run), id(order), partition))?.let {
            listOf(it.status, it.participantId, it.engineOrderId, it.originalQuantityUnits, it.filledQuantityUnits, it.remainingQuantityUnits, it.limitPrice).joinToString(" ")
        }

    fun shown(order: String, view: View): String {
        val over = view.status in setOf("CANCELLED", "REJECTED")
        val engineId = if (view.status == "REJECTED") "" else "eng-${id(order)}"
        return listOf(view.status, id(view.terms.participant), engineId, view.terms.quantity, view.filled, if (over) 0 else view.quantity - view.filled, view.price).joinToString(" ")
    }
}

/**
 * Runs [check] against the in-memory store, one database that holds everything, and one for the results with another for
 * the views, which is how the stack runs. The first two bring the views up to date in one stage and in two.
 */
internal fun onEveryStore(histories: Int = 1, check: (CommandLog) -> Unit) {
    fun run(persistence: RuntimePersistence, staged: Boolean) {
        val log = CommandLog(persistence, staged)
        repeat(histories) {
            log.startHistory(it)
            check(log)
        }
    }

    for (staged in listOf(false, true)) {
        run(InMemoryRuntimePersistence(), staged)
        run(PostgresRuntimePersistence(newDatabase()), staged)
    }
    run(resultsAndViewsApart(), staged = false)
}

/** The results in one database and the views in another. */
internal fun resultsAndViewsApart(results: DataSource = newDatabase()) = PostgresRuntimePersistence(results, projectionDataSource = newDatabase())

private fun newDatabase(): DataSource =
    RuntimeDataSources.dataSource(TestDatabase.another(), TestDatabase.user, TestDatabase.password, "store-${UUID.randomUUID()}")
