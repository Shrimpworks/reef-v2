package com.reef.platform.infrastructure.persistence

import com.reef.platform.api.JsonCodec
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

    @Test
    fun aRefusedOrderSavedOnItsOwnDoesNotReplaceTheRealOne() = onEveryStore { log ->
        log.store(log.accepted("c1", "o1", terms = first))
        val real = log.persistence.acceptedOrder(RuntimeOrderIdentity("", log.id("o1")))!!
        log.persistence.saveAcceptedOrder(real.copy(engineOrderId = "", participantId = "bob", quantityUnits = "7"))
        assertEquals(real, log.persistence.acceptedOrder(RuntimeOrderIdentity("", log.id("o1"))))

        val changed = real.copy(quantityUnits = "8")
        log.persistence.saveAcceptedOrder(changed)
        assertEquals(changed, log.persistence.acceptedOrder(RuntimeOrderIdentity("", log.id("o1"))))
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
        val views = mutableMapOf<Pair<String, String>, View>()
        val story = mutableListOf<String>()
        var commands = 0
        repeat(random.nextInt(1, 8)) {
            val batch = List(random.nextInt(1, 10)) { step(log, random, views, "c${commands++}", story) }
            log.store(*batch.toTypedArray())
            fun check(source: String) {
                for (run in Runs) for (order in Orders) {
                    val expected = views[run to order]?.let { log.shown(order, it) }
                    val shown = log.view(order, run)
                    assertTrue(shown == expected, "$order of run '$run' ($source) shows <$shown>, not <$expected>, with seed ${FirstSeed + log.number}:\n${story.joinToString("\n")}")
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
    fun realEngineResultsShowTheOrdersTheEngineHolds() = onEveryStore(once = true) { log ->
        val sample = JsonCodec.parseObject(Files.readString(Path.of("../../contracts/samples/engine-results.json")))
        for (batch in sample.objectArray("batches")) {
            val source = OneBatch(batch)
            VenueEventBatchMaterializer(source, PlatformApi(OrderApplicationService(runtimePersistence = log.persistence))).processOnce()
            assertTrue(source.stored, VenueEventBatchMaterializerMetrics.snapshot().toString())
        }
        log.project(listOf(0))

        for (order in sample.objectDocuments("orders")) {
            val shown = log.persistence.orderLifecycleState(RuntimeOrderIdentity(order.string("runId"), order.string("orderId")))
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
            override fun term() = Unit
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
            story += "$command $type $order of run '$run' $terms: refused $code"
            // A refused order is shown, as refused, unless the id belongs to a real one. Failed authorization never was an order.
            if (type == "SubmitOrder" && possible && code == "PRICE_COLLAR") views[key] = View("REJECTED", terms)
            return log.refused(command, order, code, type, run, terms)
        }
        if (type == "CancelOrder") {
            story += "$command $type $order of run '$run': accepted"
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
        story += "$command $type $order of run '$run' $terms: accepted, $filled traded with $partner${if (restCancelled) ", rest cancelled" else ""}"
        return log.accepted(command, order, type, filled, run, terms, partner.orEmpty(), restCancelled)
    }

    private fun View.left() = quantity - filled

    private fun View.fill(units: Int) = copy(filled = filled + units).let {
        it.copy(status = if (it.left() == 0) "FILLED" else if (it.filled > 0) "PARTIALLY_FILLED" else "OPEN")
    }

    private fun CommandLog.expect(order: String, view: View, run: String = "") =
        assertEquals(shown(order, view), view(order, run), "$order of run '$run'")

    private companion object {
        val Runs = listOf("", "red", "blue")
        val Orders = listOf("o1", "o2", "o3")
        val Live = setOf("OPEN", "PARTIALLY_FILLED")
        val FirstSeed = System.getenv("TEST_SEED")?.toInt() ?: 0
    }
}
