package com.reef.platform.infrastructure.persistence

import kotlin.random.Random
import kotlin.test.Test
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
}
