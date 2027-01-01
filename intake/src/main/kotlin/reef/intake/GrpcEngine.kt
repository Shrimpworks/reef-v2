package reef.intake

import io.grpc.ManagedChannelBuilder
import io.grpc.StatusRuntimeException
import java.util.concurrent.TimeUnit
import reef.contracts.orderexecution.v1.CancelOrder
import reef.contracts.orderexecution.v1.CommandMetadata
import reef.contracts.orderexecution.v1.ModifyOrder
import reef.contracts.orderexecution.v1.OrderExecutionServiceGrpc
import reef.contracts.orderexecution.v1.OrderQuantity
import reef.contracts.orderexecution.v1.OrderSide
import reef.contracts.orderexecution.v1.OrderType
import reef.contracts.orderexecution.v1.Price
import reef.contracts.orderexecution.v1.SubmitOrder
import reef.contracts.orderexecution.v1.SubmitOrderResult
import reef.contracts.orderexecution.v1.TimeInForce

class GrpcEngine(target: String, private val deadlineMillis: Long) : Engine, AutoCloseable {
    private val channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build()

    override fun send(command: Command): Response {
        val stub = OrderExecutionServiceGrpc.newBlockingStub(channel)
            .withWaitForReady()
            .withDeadlineAfter(deadlineMillis, TimeUnit.MILLISECONDS)
        val result = try {
            when (command.action) {
                Action.SUBMIT -> stub.submitOrder(submit(command))
                Action.CANCEL -> stub.cancelOrder(cancel(command))
                Action.MODIFY -> stub.modifyOrder(modify(command))
            }
        } catch (failure: StatusRuntimeException) {
            throw EngineUnavailable(failure)
        }
        return Response(200, json.writeValueAsString(toMap(result)))
    }

    private fun metadata(c: Command) = CommandMetadata.newBuilder()
        .setCommandId(c["commandId"]).setCorrelationId(c["correlationId"]).setActorId(c["actorId"])
        .setOccurredAt(c["occurredAt"]).setTraceId(c["traceId"]).setCausationId(c["causationId"])
        .setRunId(c["runId"]).setVenueSessionId(c["venueSessionId"]).setClientOrderId(c["clientOrderId"])

    private fun price(c: Command) = Price.newBuilder().setNanos(c["limitPrice"]).setCurrency(c["currency"])
    private fun quantity(c: Command) = OrderQuantity.newBuilder().setUnits(c["quantityUnits"])

    private fun submit(c: Command) = SubmitOrder.newBuilder().setMetadata(metadata(c))
        .setOrderId(c["orderId"]).setInstrumentId(c["instrumentId"])
        .setParticipantId(c["participantId"]).setAccountId(c["accountId"])
        .setSide(if (c["side"] == "BUY") OrderSide.ORDER_SIDE_BUY else OrderSide.ORDER_SIDE_SELL)
        .setOrderType(OrderType.ORDER_TYPE_LIMIT)
        .setQuantity(quantity(c)).setLimitPrice(price(c))
        .setTimeInForce(if (c["timeInForce"] == "IOC") TimeInForce.TIME_IN_FORCE_IOC else TimeInForce.TIME_IN_FORCE_DAY)
        .build()

    private fun cancel(c: Command) = CancelOrder.newBuilder().setMetadata(metadata(c))
        .setOrderId(c["orderId"]).setReason(c["reason"]).setInstrumentId(c["instrumentId"])
        .setParticipantId(c["participantId"]).setAccountId(c["accountId"])
        .build()

    private fun modify(c: Command) = ModifyOrder.newBuilder().setMetadata(metadata(c))
        .setOrderId(c["orderId"]).setQuantity(quantity(c)).setLimitPrice(price(c))
        .setInstrumentId(c["instrumentId"]).setParticipantId(c["participantId"]).setAccountId(c["accountId"])
        .build()

    private fun toMap(r: SubmitOrderResult): Map<String, Any> = buildMap {
        if (r.hasAccepted()) {
            val a = r.accepted
            put("accepted", mapOf("eventId" to a.eventId, "orderId" to a.orderId,
                "engineOrderId" to a.engineOrderId, "occurredAt" to a.occurredAt))
        } else {
            val x = r.rejected
            put("rejected", mapOf("eventId" to x.eventId, "orderId" to x.orderId, "code" to x.code,
                "reason" to x.reason, "occurredAt" to x.occurredAt))
        }
        put("executions", r.executionsList.map { e ->
            mapOf("eventId" to e.eventId, "executionId" to e.executionId, "orderId" to e.orderId,
                "instrumentId" to e.instrumentId, "quantityUnits" to e.quantity.units,
                "executionPrice" to e.executionPrice.nanos, "currency" to e.executionPrice.currency,
                "occurredAt" to e.occurredAt, "liquidityRole" to e.liquidityRole.name.removePrefix("LIQUIDITY_ROLE_"))
        })
        put("trades", r.tradesList.map { t ->
            mapOf("eventId" to t.eventId, "tradeId" to t.tradeId, "executionId" to t.executionId,
                "buyOrderId" to t.buyOrderId, "sellOrderId" to t.sellOrderId, "instrumentId" to t.instrumentId,
                "quantityUnits" to t.quantity.units, "price" to t.price.nanos, "currency" to t.price.currency,
                "occurredAt" to t.occurredAt)
        })
        if (r.hasCancelled()) {
            val c = r.cancelled
            put("cancelled", mapOf("eventId" to c.eventId, "orderId" to c.orderId,
                "cancelledQuantityUnits" to c.cancelledQuantity.units, "reason" to c.reason, "occurredAt" to c.occurredAt))
        }
    }

    override fun close() { channel.shutdownNow() }
}
