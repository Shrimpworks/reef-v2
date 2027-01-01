package com.reef.platform.infrastructure.persistence

import com.reef.platform.domain.RuntimeOrderIdentity
import org.junit.jupiter.api.Assumptions.assumeTrue
import java.util.UUID
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertNull

/**
 * A command can reach the engine more than once: a client retries while its first attempt is still in flight, or
 * after intake restarted. The engine then gives a second result for the same command id, at its own place in the
 * log. Storing it must not hold up the other commands, and must not change what the first result said.
 *
 * Every check runs against the in-memory store, the migrated database and the schema the service creates itself.
 */
class RepeatedCommandStorageTest {
    @Test
    fun aRefusedRepeatLeavesTheOrderAndItsNeighboursAlone() = onEveryStore { log ->
        log.store(log.accepted("c1", "o1"))
        log.store(log.accepted("c2", "o2"), log.refused("c1", "o1", "DUPLICATE_ORDER_ID"), log.accepted("c3", "o3"))

        log.assertFirstResult("c1", "accepted", "o1")
        log.assertStatuses("o1" to "OPEN", "o2" to "OPEN", "o3" to "OPEN")
    }

    @Test
    fun aRepeatInTheSameBatchIsStoredToo() = onEveryStore { log ->
        log.store(log.accepted("c1", "o1"), log.refused("c1", "o1", "DUPLICATE_ORDER_ID"), log.accepted("c2", "o2"))

        log.assertFirstResult("c1", "accepted", "o1")
        log.assertStatuses("o1" to "OPEN", "o2" to "OPEN")
    }

    @Test
    fun aRepeatedCancelLeavesTheOrderCancelled() = onEveryStore { log ->
        log.store(log.accepted("c1", "o1"), log.accepted("c2", "o1", type = "CancelOrder"))
        log.store(log.refused("c2", "o1", "INVALID_STATE", type = "CancelOrder"), log.accepted("c3", "o3"))

        log.assertFirstResult("c2", "accepted", "o1")
        log.assertStatuses("o1" to "CANCELLED", "o3" to "OPEN")
    }

    @Test
    fun anOrderTheEngineAcceptedUnderATakenIdIsNotLost() = onEveryStore { log ->
        log.store(log.accepted("c1", "o1"))
        log.store(log.accepted("c1", "o2", filled = 4), log.accepted("c3", "o3"))

        log.assertFirstResult("c1", "accepted", "o1")
        log.assertStatuses("o1" to "OPEN", "o2" to "PARTIALLY_FILLED", "o3" to "OPEN")
    }

    @Test
    fun unreadableCommandsWithoutAnIdDoNotCollide() = onEveryStore { log ->
        log.store(log.unreadable(), log.unreadable(), log.accepted("c1", "o1"))
        log.store(log.unreadable(), log.accepted("c2", "o2"))

        log.assertStatuses("o1" to "OPEN", "o2" to "OPEN")
    }

    @Test
    fun aSecondResultForTheSamePlaceInTheLogIsStillRefused() = onEveryStore { log ->
        val first = log.accepted("c1", "o1")
        val second = log.accepted("c2", "o2")
        log.store(first, second)

        // The engine crashed and published the second command again, in a batch with other bounds.
        val secondAgain = second.copy(resultStatus = "rejected", rejectCode = "DUPLICATE_ORDER_ID")
        val next = log.accepted("c3", "o3")
        assertFails { log.materialize(listOf(secondAgain, next)) }

        assertNull(log.persistence.canonicalCommandOutcome(log.id("c3")), "a refused batch leaves nothing behind")
        log.assertFirstResult("c2", "accepted", "o2")
        log.assertStatuses("o1" to "OPEN", "o2" to "OPEN")
    }

    @Test
    fun randomHistoriesWithTakenIdsAgreeWithTheModel() = onEveryStore(histories = 25) { log ->
        val random = Random(log.number)
        val status = mutableMapOf<String, String>()
        val firstResult = mutableMapOf<String, Pair<String, String>>()
        repeat(random.nextInt(1, 8)) {
            val batch = List(random.nextInt(1, 9)) {
                // A taken id may carry anything; a new id only what the engine accepts.
                val command = "c${random.nextInt(8)}"
                val cancel = random.nextInt(4) == 0 && (command in firstResult || "OPEN" in status.values)
                val open = status.filterValues { it == "OPEN" }.keys
                val order = when {
                    command in firstResult && random.nextBoolean() -> firstResult.getValue(command).second
                    cancel && open.isNotEmpty() -> open.random(random)
                    else -> "o${status.size}"
                }
                val works = if (cancel) status[order] == "OPEN" else order !in status
                if (works) status[order] = if (cancel) "CANCELLED" else "OPEN"
                firstResult.putIfAbsent(command, (if (works) "accepted" else "rejected") to order)
                val type = if (cancel) "CancelOrder" else "SubmitOrder"
                if (works) log.accepted(command, order, type) else log.refused(command, order, "REFUSED", type)
            }
            log.store(*batch.toTypedArray())
        }
        firstResult.forEach { (command, result) -> log.assertFirstResult(command, result.first, result.second) }
        log.assertStatuses(*status.toList().toTypedArray())
    }

    /** One partition of the command log, its results as the engine publishes them, and the store under test. */
    private class Log(val persistence: RuntimePersistence, val number: Int, private val staged: Boolean) {
        private val tag = UUID.randomUUID().toString().take(8)
        private val partition = number + 1
        private val firstPosition = partition.toLong() shl 48
        private var position = firstPosition
        private val time = "2026-10-01T00:00:00Z"

        fun id(name: String) = "$name-$tag"

        fun accepted(command: String, order: String, type: String = "SubmitOrder", filled: Int = 0): VenueCommandOutcomeFact {
            val fill = """{"eventId":"fill-${id(order)}","executionId":"fill-${id(order)}","orderId":"${id(order)}","instrumentId":"AAPL","quantityUnits":"$filled","executionPrice":"100","currency":"USD","occurredAt":"$time"}"""
            return result(command, order, type, "accepted", "", """"accepted":{"eventId":"evt-command-outcome-${id(command)}","orderId":"${id(order)}","engineOrderId":"eng-${id(order)}","occurredAt":"$time"},"executions":[${if (filled > 0) fill else ""}],"trades":[]""")
        }

        fun refused(command: String, order: String, code: String, type: String = "SubmitOrder") =
            result(command, order, type, "rejected", code, """"rejected":{"eventId":"evt-command-outcome-${id(command)}","orderId":"${id(order)}","code":"$code","reason":"refused","occurredAt":"$time"}""")

        fun unreadable() = VenueCommandOutcomeFact("", "SubmitOrder", ++position, 1, "hash", "AAPL", "", "failed", "DECODE_ERROR", """{"rejected":{"code":"DECODE_ERROR","reason":"unreadable"}}""")

        private fun result(command: String, order: String, type: String, status: String, code: String, body: String): VenueCommandOutcomeFact {
            val fact = if (type != "SubmitOrder") "" else ""","acceptedOrder":{"orderId":"${id(order)}","engineOrderId":"${if (status == "accepted") "eng-${id(order)}" else ""}","runId":"","venueSessionId":"session","instrumentId":"AAPL","participantId":"participant-$tag","accountId":"account","side":"BUY","orderType":"LIMIT","quantityUnits":"10","limitPrice":"100","currency":"USD","timeInForce":"DAY","acceptedAt":"$time"}"""
            return VenueCommandOutcomeFact(id(command), type, ++position, 1, "hash", "AAPL", id(order), status, code, "{$body$fact}")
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
            val stages = if (staged) listOf(ProjectionStage.CommandStatus, ProjectionStage.Timeline) else listOf(ProjectionStage.Full)
            for (stage in stages) {
                assertEquals(results.size.toLong(), persistence.projectCanonicalCommandOutcomes("views-$tag-$stage", 500, listOf(partition), true, "", stage), "every result reaches the $stage view")
            }
            while (persistence.projectOrderLifecycleState(500) > 0) Unit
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
                val state = persistence.orderLifecycleState(RuntimeOrderIdentity("", id(order)))
                assertEquals(status, state?.status, "status of $order in history $number")
                assertEquals("eng-${id(order)}", state?.engineOrderId, "engine id of $order")
            }
            assertEquals(expected.map { id(it.first) }.toSet(), persistence.ordersForParticipant("participant-$tag", false).map { it.orderId }.toSet())
        }
    }

    private fun onEveryStore(histories: Int = 1, check: (Log) -> Unit) {
        fun run(persistence: RuntimePersistence, staged: Boolean, offset: Int) =
            repeat(histories) { check(Log(persistence, offset + it, staged)) }

        run(InMemoryRuntimePersistence(), staged = false, offset = 0)
        run(InMemoryRuntimePersistence(), staged = true, offset = 0)
        val url = System.getenv("RUNTIME_POSTGRES_JDBC_URL_TEST")
        assumeTrue(url != null, "the in-memory store passed; the database checks need RUNTIME_POSTGRES_JDBC_URL_TEST")
        val source = RuntimeDataSources.dataSource(url!!, System.getenv("RUNTIME_POSTGRES_USER_TEST")!!, System.getenv("RUNTIME_POSTGRES_PASSWORD_TEST")!!, "repeated-${UUID.randomUUID()}")
        val schema = "repeated_${UUID.randomUUID().toString().replace("-", "")}"
        try {
            val migrated = PostgresRuntimePersistence(source, bootstrapMode = PostgresBootstrapMode.Validate)
            val start = Random.nextInt(1_000, 30_000) // the migrated schema is shared, so each test takes its own partitions
            run(migrated, staged = false, offset = start)
            run(migrated, staged = true, offset = start + histories)
            run(PostgresRuntimePersistence(source, PostgresRuntimeSqlNames(runtimeSchema = schema), PostgresBootstrapMode.Compat), staged = true, offset = 0)
        } finally {
            source.connection.use { c -> c.createStatement().use { it.execute("DROP SCHEMA IF EXISTS $schema CASCADE") } }
            (source as? AutoCloseable)?.close()
        }
    }
}
