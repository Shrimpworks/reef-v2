package com.reef.platform.infrastructure.persistence

import com.reef.platform.infrastructure.json.JsonCodec
import com.reef.platform.api.PlatformApi
import com.reef.platform.api.VenueEventBatchDelivery
import com.reef.platform.api.VenueEventBatchMaterializer
import com.reef.platform.api.VenueEventBatchMaterializerMetrics
import com.reef.platform.api.VenueEventBatchSource
import com.reef.platform.application.OrderApplicationService
import com.reef.platform.domain.RuntimeOrderIdentity
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The order views must show each order as the engine has it, whatever else was asked about that order. */
class OrderViewsTest {
    private val first = Terms(quantity = 10, price = 100, participant = "ann")
    private val other = Terms(quantity = 7, price = 90, participant = "bob")

    @Test
    fun aRefusedOrderWithATakenIdChangesNothing() = onEveryStore { log ->
        log.store(log.accepted("c1", "o1", terms = first), log.refused("c2", "o1", "DUPLICATE_ORDER_ID", terms = other))
        log.expect("o1", View("OPEN", first))

        log.store(log.refused("c3", "o1", "DUPLICATE_ORDER_ID", terms = other))
        log.expect("o1", View("OPEN", first))
    }

    @Test
    fun anOrderAcceptedAfterARefusalIsLive() = onEveryStore { log ->
        log.store(log.refused("c1", "o1", "PRICE_COLLAR", terms = other), log.accepted("c2", "o1", terms = first))
        log.expect("o1", View("OPEN", first))

        log.store(log.refused("c3", "o2", "PRICE_COLLAR", terms = other))
        log.expect("o2", View("REJECTED", other))
        log.store(log.accepted("c4", "o2", terms = first))
        log.expect("o2", View("OPEN", first))
    }

    @Test
    fun ofSeveralRefusalsTheLastIsShown() = onEveryStore { log ->
        log.store(log.refused("c1", "o1", "PRICE_COLLAR", terms = other), log.refused("c2", "o1", "PRICE_COLLAR", terms = first))
        log.expect("o1", View("REJECTED", first))
        log.store(log.refused("c3", "o1", "PRICE_COLLAR", terms = other))
        log.expect("o1", View("REJECTED", other))
    }

    @Test
    fun aRefusedCancelOrChangeLeavesTheOrderAsItWas() = onEveryStore { log ->
        log.store(log.accepted("c1", "o1", filled = 10, terms = first), log.accepted("c2", "o2", terms = first))
        log.store(log.refused("c3", "o1", "INVALID_STATE", "CancelOrder"), log.refused("c4", "o2", "VALIDATION_ERROR", "ModifyOrder"))

        log.expect("o1", View("FILLED", first, filled = 10))
        log.expect("o2", View("OPEN", first))
    }

    @Test
    fun cancelsAndChangesReachTheOrderOfTheirRun() = onEveryStore { log ->
        for (run in listOf("red", "blue")) log.store(log.accepted("c1-$run", "o1", run = run, terms = first), log.accepted("c2-$run", "o2", run = run, terms = first))
        log.store(log.accepted("c3", "o1", "CancelOrder", run = "red"))
        log.store(log.accepted("c4", "o2", "ModifyOrder", run = "red", filled = 3, terms = Terms(12, 105)))

        log.expect("o1", View("CANCELLED", first), run = "red")
        log.expect("o2", View("PARTIALLY_FILLED", first, quantity = 12, price = 105, filled = 3), run = "red")
        for (order in listOf("o1", "o2")) log.expect(order, View("OPEN", first), run = "blue")
    }

    /**
     * The engine decides in each partition on its own whether an order id is taken, as a partition is all it has to go by
     * when it starts again. So two partitions may each have an order with the same id.
     */
    @Test
    fun ordersOfTwoPartitionsWithOneIdAreTwoOrders() = onEveryStore { log ->
        log.store(log.accepted("c1", "o1", terms = first), log.accepted("c2", "o2", filled = 4, terms = first, against = "o1"))
        log.partition = 2
        log.store(log.accepted("c3", "o1", terms = other))
        log.store(log.accepted("c4", "o1", "ModifyOrder", terms = Terms(9, 95)), log.refused("c5", "o2", "NOT_FOUND", "CancelOrder"))
        log.expect("o1", View("OPEN", other, quantity = 9, price = 95))
        assertEquals(null, log.view("o2"))
        log.store(log.accepted("c6", "o1", "CancelOrder"))
        log.expect("o1", View("CANCELLED", other, quantity = 9, price = 95))

        log.partition = 1
        for (order in listOf("o1", "o2")) log.expect(order, View("PARTIALLY_FILLED", first, filled = 4))
        log.persistence.rebuildOrderLifecycleState()
        for (order in listOf("o1", "o2")) log.expect(order, View("PARTIALLY_FILLED", first, filled = 4))

        val fills = listOf(1, 2).map { log.persistence.executionsForOrder(RuntimeOrderIdentity("", log.id("o1"), it)).size }
        val trades = listOf(1, 2).map { log.persistence.tradesForOrder(RuntimeOrderIdentity("", log.id("o1"), it)).size }
        val events = listOf(1, 2).map { log.persistence.eventsForOrder(RuntimeOrderIdentity("", log.id("o1"), it)).size }
        assertEquals(listOf(listOf(1, 0), listOf(1, 0), listOf(1, 3)), listOf(fills, trades, events))
        assertEquals(1, log.persistence.executionsForParticipant(log.id("ann")).count { it.orderId == log.id("o1") })
        assertEquals(0, log.persistence.executionsForParticipant(log.id("bob")).size)
        assertEquals(null, log.persistence.acceptedOrder(log.id("o1"), ""), "the id alone does not say which of the two")
    }

    @Test
    fun aCommandOfAnUnknownTypeHoldsUpNothing() = onEveryStore { log ->
        log.store(log.unknown("c1"))
        log.store(log.accepted("c2", "o1"), log.unknown("c3"), log.accepted("c4", "o2"))

        log.assertStatuses("o1" to "OPEN", "o2" to "OPEN")
        for (command in listOf("c1", "c3")) {
            assertEquals(listOf("OrderRejected"), log.persistence.eventsForTrace(log.id(command)).map { it.eventType })
        }
    }

    @Test
    fun aRefusedOrderSavedOnItsOwnDoesNotReplaceTheRealOne() = onEveryStore { log ->
        log.store(log.accepted("c1", "o1", terms = first))
        val real = log.persistence.acceptedOrder(log.id("o1"), "")!!
        log.persistence.saveAcceptedOrder(real.copy(engineOrderId = "", participantId = "bob", quantityUnits = "7"))
        assertEquals(real, log.persistence.acceptedOrder(log.id("o1"), ""))

        val changed = real.copy(quantityUnits = "8")
        log.persistence.saveAcceptedOrder(changed)
        assertEquals(changed, log.persistence.acceptedOrder(log.id("o1"), ""))
    }

    @Test
    fun theLastOfSeveralChangesCounts() = onEveryStore { log ->
        log.store(log.accepted("c1", "o1", terms = first))
        for ((change, second) in listOf(5, 5, 2).withIndex()) {
            log.clock = { second }
            log.store(log.accepted("change$change", "o1", "ModifyOrder", terms = Terms(20 + change, 110 + change)))
            log.expect("o1", View("OPEN", first, quantity = 20 + change, price = 110 + change))
        }
        log.persistence.rebuildOrderLifecycleState()
        log.expect("o1", View("OPEN", first, quantity = 22, price = 112))
    }

    @Test
    fun randomHistoriesShowEveryOrderAsTheModelHasIt() = onEveryStore(histories = 40) { log ->
        val random = Random(FirstSeed + log.number)
        log.clock = { random.nextInt(3) }
        val views = Partitions.associateWith { mutableMapOf<Pair<String, String>, View>() }
        val story = mutableListOf<String>()
        var commands = 0
        repeat(random.nextInt(1, 8)) {
            log.partition = Partitions.random(random)
            val batch = List(random.nextInt(1, 10)) { step(log, random, views.getValue(log.partition), "c${commands++}", story) }
            log.store(*batch.toTypedArray())
            fun check(source: String) {
                for (partition in Partitions) for (run in Runs) for (order in Orders) {
                    log.partition = partition
                    val expected = views.getValue(partition)[run to order]?.let { log.shown(order, it) }
                    val shown = log.view(order, run)
                    assertTrue(shown == expected, "$order of run '$run' in partition $partition ($source) shows <$shown>, not <$expected>, with seed ${FirstSeed + log.number}:\n${story.joinToString("\n")}")
                }
            }
            check("kept up to date")
            if (it == 0) {
                log.persistence.rebuildOrderLifecycleState()
                check("rebuilt")
            }
        }
    }

    /** Batches the engine really published, with the orders it then held: services/matching-engine writes the file. */
    @Test
    fun realEngineResultsShowTheOrdersTheEngineHolds() = onEveryStore { log ->
        val sample = JsonCodec.parseObject(Files.readString(Path.of("../../contracts/samples/engine-results.json")))
        for (batch in sample.objectArray("batches")) {
            val source = OneBatch(batch)
            VenueEventBatchMaterializer(source, PlatformApi(OrderApplicationService(runtimePersistence = log.persistence))).processOnce()
            assertTrue(source.stored, VenueEventBatchMaterializerMetrics.snapshot().toString())
        }
        log.project(listOf(0))

        for (order in sample.objectDocuments("orders")) {
            val shown = log.persistence.orderLifecycleState(RuntimeOrderIdentity(order.string("runId"), order.string("orderId"), 0))
            assertEquals(
                listOf(order.string("status"), order.string("remaining"), order.string("limitPrice")),
                listOf(shown?.status, shown?.remainingQuantityUnits, shown?.limitPrice),
                "order ${order.string("orderId")} of ${order.string("runId")}"
            )
        }
    }

    private class OneBatch(private val json: String) : VenueEventBatchSource {
        var stored = false

        override fun fetch(batchSize: Int, timeout: Duration) = listOf(object : VenueEventBatchDelivery {
            override val subject = "reef.venue.events.v1.p00.VenueEventBatch"
            override val payloadJson = json
            override val streamSequence = 1L
            override val deliveredCount = 1L
            override fun ack() { stored = true }
            override fun nak() = Unit
        })
    }

    /** One random command: what the engine answers, and what the views should show from then on. */
    private fun step(log: CommandLog, random: Random, views: MutableMap<Pair<String, String>, View>, command: String, story: MutableList<String>): VenueCommandOutcomeFact {
        val run = Runs.random(random)
        val order = Orders.random(random)
        val key = run to order
        val view = views[key]
        val live = view != null && view.status in Live
        val terms = Terms(random.nextInt(1, 20) + (view?.filled ?: 0), random.nextInt(90, 110), listOf("ann", "bob", "cat").random(random))
        val type = listOf("SubmitOrder", "SubmitOrder", "CancelOrder", "ModifyOrder").random(random)
        val possible = if (type == "SubmitOrder") view == null || view.status == "REJECTED" else live
        if (!possible || random.nextInt(4) == 0) {
            val code = if (type == "SubmitOrder") listOf("PRICE_COLLAR", "AUTHORIZATION_ERROR").random(random) else "INVALID_STATE"
            story += "${log.partition}: $command $type $order of run '$run' $terms: refused $code"
            // A refused order is shown, as refused, unless the id belongs to a real one. Failed authorization never was an order.
            if (type == "SubmitOrder" && possible && code == "PRICE_COLLAR") views[key] = View("REJECTED", terms)
            return log.refused(command, order, code, type, run, terms)
        }
        if (type == "CancelOrder") {
            story += "${log.partition}: $command $type $order of run '$run': accepted"
            views[key] = view!!.copy(status = "CANCELLED")
            return log.accepted(command, order, type, run = run)
        }
        val before = if (type == "ModifyOrder") view!!.copy(quantity = terms.quantity, price = terms.price) else View("OPEN", terms)
        val partner = Orders.filter { it != order && views[run to it]?.status in Live }.randomOrNull(random)?.takeIf { random.nextBoolean() }
        val filled = partner?.let { random.nextInt(1, 1 + minOf(before.left(), views.getValue(run to it).left())) } ?: 0
        val after = before.fill(filled)
        val restCancelled = type == "SubmitOrder" && after.left() > 0 && random.nextInt(5) == 0
        views[key] = if (restCancelled) after.copy(status = "CANCELLED") else after
        if (partner != null) views[run to partner] = views.getValue(run to partner).fill(filled)
        story += "${log.partition}: $command $type $order of run '$run' $terms: accepted, $filled traded with $partner${if (restCancelled) ", rest cancelled" else ""}"
        return log.accepted(command, order, type, filled, run, terms, partner.orEmpty(), restCancelled)
    }

    private fun View.left() = quantity - filled

    private fun View.fill(units: Int) = copy(filled = filled + units).let {
        it.copy(status = if (it.left() == 0) "FILLED" else if (it.filled > 0) "PARTIALLY_FILLED" else "OPEN")
    }

    private fun CommandLog.expect(order: String, view: View, run: String = "") =
        assertEquals(shown(order, view), view(order, run), "$order of run '$run'")

    private companion object {
        val Partitions = listOf(1, 2)
        val Runs = listOf("", "red", "blue")
        val Orders = listOf("o1", "o2", "o3")
        val Live = setOf("OPEN", "PARTIALLY_FILLED")
        val FirstSeed = System.getenv("TEST_SEED")?.toInt() ?: 0
    }
}
