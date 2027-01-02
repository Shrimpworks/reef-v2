package com.reef.platform.infrastructure.persistence

import com.reef.platform.infrastructure.json.JsonCodec
import com.reef.platform.domain.EngineOrderAccepted
import com.reef.platform.domain.EngineOrderRejected
import com.reef.platform.domain.NonLifecycleRejectCodes
import com.reef.platform.domain.PersistedOrder
import com.reef.platform.domain.RuntimeEvent
import com.reef.platform.domain.SubmitOrderResult

internal fun CanonicalCommandOutcome.toPersistableSubmitOutcome(includeFills: Boolean = true): PersistableSubmitOutcome {
    val resultPayload = JsonCodec.parseLegacyObjectOrEmpty(resultPayloadJson)
    val embeddedAcceptedOrder = resultPayload.obj("acceptedOrder")
    val runtimeRunId = embeddedAcceptedOrder.string("runId").ifBlank { resultPayload.string("runId") }
    val eventId = jsonString(resultPayloadJson, "eventId").ifBlank { "evt-$commandId" }
    val occurredAt = jsonString(resultPayloadJson, "occurredAt")
    val rejected = resultStatus == "rejected" || resultStatus == "failed"
    val result = if (rejected) {
        SubmitOrderResult(
            rejected = EngineOrderRejected(
                eventId = eventId,
                orderId = orderId,
                code = rejectCode.ifBlank { jsonString(resultPayloadJson, "code") },
                reason = jsonString(resultPayloadJson, "reason"),
                occurredAt = occurredAt
            ),
            executions = if (includeFills) executionsFromResultPayload(resultPayloadJson).map { it.copy(runId = runtimeRunId, partition = partition) } else emptyList(),
            trades = if (includeFills) tradesFromResultPayload(resultPayloadJson).map { it.copy(runId = runtimeRunId, partition = partition) } else emptyList()
        )
    } else {
        SubmitOrderResult(
            cancelled = cancellationFromResultPayload(resultPayloadJson),
            accepted = EngineOrderAccepted(
                eventId = eventId,
                orderId = orderId,
                engineOrderId = jsonString(resultPayloadJson, "engineOrderId"),
                occurredAt = occurredAt
            ),
            executions = if (includeFills) executionsFromResultPayload(resultPayloadJson).map { it.copy(runId = runtimeRunId, partition = partition) } else emptyList(),
            trades = if (includeFills) tradesFromResultPayload(resultPayloadJson).map { it.copy(runId = runtimeRunId, partition = partition) } else emptyList()
        )
    }
    val rejectCodeValue = rejectCode.ifBlank { jsonString(resultPayloadJson, "code") }
    val acceptedOrder = if (
        commandType == "SubmitOrder" &&
        (!rejected || rejectCodeValue !in NonLifecycleRejectCodes)
    ) {
        PersistedOrder(
            orderId = embeddedAcceptedOrder.string("orderId").ifBlank { orderId },
            engineOrderId = if (rejected) "" else embeddedAcceptedOrder.string("engineOrderId").ifBlank { jsonString(resultPayloadJson, "engineOrderId") },
            instrumentId = embeddedAcceptedOrder.string("instrumentId"),
            participantId = embeddedAcceptedOrder.string("participantId"),
            accountId = embeddedAcceptedOrder.string("accountId"),
            side = embeddedAcceptedOrder.string("side"),
            orderType = embeddedAcceptedOrder.string("orderType"),
            quantityUnits = embeddedAcceptedOrder.string("quantityUnits"),
            limitPrice = embeddedAcceptedOrder.string("limitPrice"),
            currency = embeddedAcceptedOrder.string("currency"),
            timeInForce = embeddedAcceptedOrder.string("timeInForce"),
            acceptedAt = embeddedAcceptedOrder.string("acceptedAt").ifBlank { occurredAt },
            clientOrderId = embeddedAcceptedOrder.string("clientOrderId"),
            runId = embeddedAcceptedOrder.string("runId"),
            venueSessionId = embeddedAcceptedOrder.string("venueSessionId"),
            partition = partition
        ).takeIf {
            it.orderId.isNotBlank() &&
            it.instrumentId.isNotBlank() &&
                it.participantId.isNotBlank() &&
                it.accountId.isNotBlank()
        }
    } else {
        null
    }
    return PersistableSubmitOutcome(
        commandId = commandId,
        result = result,
        acceptedOrder = acceptedOrder,
        lifecycleEvents = listOf(
            RuntimeEvent(
                eventId = eventId,
                eventType = lifecycleEventType(commandType, rejected),
                orderId = orderId,
                traceId = commandId,
                causationId = commandId,
                correlationId = commandId,
                actorId = "",
                producer = "venue-event-batch-projector",
                schemaVersion = "v1",
                occurredAt = occurredAt,
                payloadJson = resultPayloadJson.ifBlank { "{}" },
                runId = runtimeRunId,
                partition = partition
            )
        ).let { events ->
            result.cancelled?.let { events + cancellationEvent(it, events.first(), commandId) } ?: events
        },
        originalMatchingFactsJson = matchingFactsFromResultPayload(resultPayloadJson),
        streamSequence = streamSequence
    )
}

private fun lifecycleEventType(commandType: String, rejected: Boolean): String {
    if (rejected) return "OrderRejected"
    return when (commandType) {
        "CancelOrder" -> "OrderCancelled"
        "ModifyOrder" -> "OrderModified"
        else -> "OrderAccepted"
    }
}

private fun jsonString(json: String, key: String): String {
    val document = JsonCodec.parseLegacyObjectOrEmpty(json)
    return document.string(key)
        .ifBlank { document.obj("accepted").string(key) }
        .ifBlank { document.obj("rejected").string(key) }
}
