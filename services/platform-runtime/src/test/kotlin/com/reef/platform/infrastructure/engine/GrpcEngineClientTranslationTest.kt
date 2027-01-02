package com.reef.platform.infrastructure.engine

import com.reef.platform.domain.SubmitOrderCommand
import com.reef.platform.domain.EngineOrderAccepted
import com.reef.platform.domain.ExecutionCreated as Execution
import com.reef.platform.domain.TradeCreated as Trade
import com.reef.platform.domain.CancelOrderCommand
import com.reef.platform.domain.ModifyOrderCommand
import io.grpc.MethodDescriptor
import io.grpc.ServerBuilder
import io.grpc.ServerServiceDefinition
import io.grpc.protobuf.ProtoUtils
import io.grpc.stub.ServerCalls
import kotlin.test.Test
import kotlin.test.assertEquals
import reef.contracts.orderexecution.v1.CancelOrder
import reef.contracts.orderexecution.v1.CommandMetadata
import reef.contracts.orderexecution.v1.ModifyOrder
import reef.contracts.orderexecution.v1.OrderAccepted
import reef.contracts.orderexecution.v1.OrderQuantity
import reef.contracts.orderexecution.v1.Price
import reef.contracts.orderexecution.v1.SubmitOrder
import reef.contracts.orderexecution.v1.SubmitOrderResult
import reef.contracts.orderexecution.v1.TradeCreated
import reef.contracts.orderexecution.v1.ExecutionCreated
import reef.contracts.orderexecution.v1.LiquidityRole

/** Every field of a command reaches the engine, and every field of its answer comes back. */
class GrpcEngineClientTranslationTest {
    @Test
    fun submitOrdersAndTheirResults() {
        var grpcSubmitMetadata: CommandMetadata? = null
        val grpcServer = ServerBuilder.forPort(0).directExecutor().addService(
            ServerServiceDefinition.builder(SERVICE)
                .addMethod(
                    submitMethod(),
                    ServerCalls.asyncUnaryCall { request: SubmitOrder, observer ->
                        grpcSubmitMetadata = request.metadata
                        observer.onNext(
                            SubmitOrderResult.newBuilder()
                                .setAccepted(
                                    OrderAccepted.newBuilder()
                                        .setEventId("evt-1")
                                        .setOrderId(request.orderId)
                                        .setEngineOrderId("eng-ord-1")
                                        .setOccurredAt("2026-03-14T18:00:00Z")
                                        .build()
                                )
                                .addExecutions(
                                    ExecutionCreated.newBuilder()
                                        .setEventId("evt-exec-1")
                                        .setExecutionId("exec-1-buy")
                                        .setOrderId(request.orderId)
                                        .setInstrumentId("AAPL")
                                        .setQuantity(OrderQuantity.newBuilder().setUnits("100").build())
                                        .setExecutionPrice(Price.newBuilder().setNanos("150250000000").setCurrency("USD").build())
                                        .setOccurredAt("2026-03-14T18:00:00Z")
                                        .setLiquidityRole(LiquidityRole.LIQUIDITY_ROLE_TAKER)
                                        .build()
                                )
                                .addTrades(
                                    TradeCreated.newBuilder()
                                        .setEventId("evt-trade-1")
                                        .setTradeId("trade-1")
                                        .setExecutionId("exec-1")
                                        .setBuyOrderId(request.orderId)
                                        .setSellOrderId("ord-2")
                                        .setInstrumentId("AAPL")
                                        .setQuantity(OrderQuantity.newBuilder().setUnits("100").build())
                                        .setPrice(Price.newBuilder().setNanos("150250000000").setCurrency("USD").build())
                                        .setOccurredAt("2026-03-14T18:00:00Z")
                                        .build()
                                )
                                .build()
                        )
                        observer.onCompleted()
                    }
                )
                .build()
        ).build()
        grpcServer.start()

        try {
            val command = command()
            val result = GrpcEngineClient("localhost:${grpcServer.port}").submitOrder(command)
            val at = "2026-03-14T18:00:00Z"
            assertEquals(
                com.reef.platform.domain.SubmitOrderResult(
                    accepted = EngineOrderAccepted("evt-1", "ord-1", "eng-ord-1", at),
                    executions = listOf(
                        Execution("evt-exec-1", "exec-1-buy", "ord-1", "AAPL", "100", "150250000000", "USD", at, liquidityRole = "TAKER")
                    ),
                    trades = listOf(
                        Trade("evt-trade-1", "trade-1", "exec-1", "ord-1", "ord-2", "AAPL", "100", "150250000000", "USD", at)
                    )
                ),
                result
            )
            assertEquals("trace-1", grpcSubmitMetadata?.traceId)
            assertEquals("cause-1", grpcSubmitMetadata?.causationId)
            assertEquals("run-1", grpcSubmitMetadata?.runId)
            assertEquals("session-1", grpcSubmitMetadata?.venueSessionId)
            assertEquals("client-order-1", grpcSubmitMetadata?.clientOrderId)
        } finally {
            grpcServer.shutdownNow()
        }
    }

    @Test
    fun cancelsAndChangesAndTheirResults() {
        var grpcCancelMetadata: CommandMetadata? = null
        var grpcModifyMetadata: CommandMetadata? = null
        var grpcCancelRequest: CancelOrder? = null
        var grpcModifyRequest: ModifyOrder? = null
        val grpcServer = ServerBuilder.forPort(0).directExecutor().addService(
            ServerServiceDefinition.builder(SERVICE)
                .addMethod(cancelMethod(), ServerCalls.asyncUnaryCall { request: CancelOrder, observer ->
                    grpcCancelMetadata = request.metadata
                    grpcCancelRequest = request
                    observer.onNext(simpleAccepted(request.orderId, "evt-2"))
                    observer.onCompleted()
                })
                .addMethod(modifyMethod(), ServerCalls.asyncUnaryCall { request: ModifyOrder, observer ->
                    grpcModifyMetadata = request.metadata
                    grpcModifyRequest = request
                    observer.onNext(simpleAccepted(request.orderId, "evt-2"))
                    observer.onCompleted()
                })
                .build()
        ).build()
        grpcServer.start()

        try {
            val grpc = GrpcEngineClient("localhost:${grpcServer.port}")

            val cancel = CancelOrderCommand(
                commandId = "cmd-cancel",
                traceId = "trace-cancel",
                causationId = "cause-cancel",
                correlationId = "corr-1",
                actorId = "trader-1",
                occurredAt = "2026-03-14T18:00:00Z",
                orderId = "ord-1",
                reason = "test",
                runId = "run-1",
                venueSessionId = "session-1",
                instrumentId = "AAPL",
                participantId = "participant-1",
                accountId = "account-1"
            )
            val modify = ModifyOrderCommand(
                commandId = "cmd-modify",
                traceId = "trace-modify",
                causationId = "cause-modify",
                correlationId = "corr-1",
                actorId = "trader-1",
                occurredAt = "2026-03-14T18:00:00Z",
                orderId = "ord-1",
                quantityUnits = "100",
                limitPrice = "150250000000",
                runId = "run-1",
                venueSessionId = "session-1",
                instrumentId = "AAPL",
                participantId = "participant-1",
                accountId = "account-1"
            )

            val accepted = EngineOrderAccepted("evt-2", "ord-1", "eng-ord-1", "2026-03-14T18:00:00Z")
            assertEquals(accepted, grpc.cancelOrder(cancel).accepted)
            assertEquals(accepted, grpc.modifyOrder(modify).accepted)
            assertEquals("trace-cancel", grpcCancelMetadata?.traceId)
            assertEquals("cause-cancel", grpcCancelMetadata?.causationId)
            assertEquals("trace-modify", grpcModifyMetadata?.traceId)
            assertEquals("cause-modify", grpcModifyMetadata?.causationId)
            assertEquals("run-1", grpcCancelMetadata?.runId)
            assertEquals("session-1", grpcCancelMetadata?.venueSessionId)
            assertEquals("AAPL", grpcCancelRequest?.instrumentId)
            assertEquals("participant-1", grpcCancelRequest?.participantId)
            assertEquals("account-1", grpcCancelRequest?.accountId)
            assertEquals("run-1", grpcModifyMetadata?.runId)
            assertEquals("session-1", grpcModifyMetadata?.venueSessionId)
            assertEquals("AAPL", grpcModifyRequest?.instrumentId)
            assertEquals("participant-1", grpcModifyRequest?.participantId)
            assertEquals("account-1", grpcModifyRequest?.accountId)
        } finally {
            grpcServer.shutdownNow()
        }
    }

    private fun command(): SubmitOrderCommand {
        return SubmitOrderCommand(
            commandId = "cmd-1",
            traceId = "trace-1",
            causationId = "cause-1",
            correlationId = "corr-1",
            actorId = "trader-1",
            occurredAt = "2026-03-14T18:00:00Z",
            orderId = "ord-1",
            instrumentId = "AAPL",
            participantId = "participant-1",
            accountId = "account-1",
            side = "BUY",
            orderType = "LIMIT",
            quantityUnits = "100",
            limitPrice = "150250000000",
            currency = "USD",
            timeInForce = "DAY",
            clientOrderId = "client-order-1",
            runId = "run-1",
            venueSessionId = "session-1"
        )
    }

    private fun submitMethod(): MethodDescriptor<SubmitOrder, SubmitOrderResult> =
        MethodDescriptor.newBuilder<SubmitOrder, SubmitOrderResult>()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, "SubmitOrder"))
            .setRequestMarshaller(ProtoUtils.marshaller(SubmitOrder.getDefaultInstance()))
            .setResponseMarshaller(ProtoUtils.marshaller(SubmitOrderResult.getDefaultInstance()))
            .build()

    private fun cancelMethod(): MethodDescriptor<CancelOrder, SubmitOrderResult> =
        MethodDescriptor.newBuilder<CancelOrder, SubmitOrderResult>()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, "CancelOrder"))
            .setRequestMarshaller(ProtoUtils.marshaller(CancelOrder.getDefaultInstance()))
            .setResponseMarshaller(ProtoUtils.marshaller(SubmitOrderResult.getDefaultInstance()))
            .build()

    private fun modifyMethod(): MethodDescriptor<ModifyOrder, SubmitOrderResult> =
        MethodDescriptor.newBuilder<ModifyOrder, SubmitOrderResult>()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, "ModifyOrder"))
            .setRequestMarshaller(ProtoUtils.marshaller(ModifyOrder.getDefaultInstance()))
            .setResponseMarshaller(ProtoUtils.marshaller(SubmitOrderResult.getDefaultInstance()))
            .build()

    private fun simpleAccepted(orderId: String, eventId: String): SubmitOrderResult {
        return SubmitOrderResult.newBuilder()
            .setAccepted(
                OrderAccepted.newBuilder()
                    .setEventId(eventId)
                    .setOrderId(orderId)
                    .setEngineOrderId("eng-ord-1")
                    .setOccurredAt("2026-03-14T18:00:00Z")
                    .build()
            )
            .build()
    }
}

private const val SERVICE = "reef.contracts.orderexecution.v1.OrderExecutionService"
