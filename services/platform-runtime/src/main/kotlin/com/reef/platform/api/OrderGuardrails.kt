package com.reef.platform.api

import com.reef.platform.infrastructure.json.JsonCodec
import com.reef.platform.infrastructure.json.JsonDocument
import java.security.MessageDigest

/** The limits an order must pass before it goes in: account risk, paused commands and price collars. */
internal class OrderGuardrails(
    private val accountRiskCheck: AccountRiskCheck,
    private val commandCircuitBreakerCheck: CommandCircuitBreakerCheck,
    private val instrumentPriceCollarCheck: InstrumentPriceCollarCheck,
    private val boundaryRejectionLog: BoundaryRejectionLog
) {
    fun accountRiskViolation(request: AccountRiskCheckRequest): BoundaryError? {
        return accountRiskCheck.evaluate(request).toBoundaryError()
    }

    fun commandCircuitBreakerViolation(request: AccountRiskCheckRequest): BoundaryError? {
        return commandCircuitBreakerCheck.evaluate(
            CommandCircuitBreakerRequest(
                clientId = request.clientId,
                route = request.route,
                commandType = request.commandType,
                commandId = request.commandId,
                correlationId = request.correlationId,
                venueSessionId = request.venueSessionId,
                instrumentId = request.instrumentId
            )
        )
    }

    fun instrumentPriceCollarViolation(request: AccountRiskCheckRequest): BoundaryError? {
        return instrumentPriceCollarCheck.evaluate(
            InstrumentPriceCollarRequest(
                clientId = request.clientId,
                route = request.route,
                commandType = request.commandType,
                commandId = request.commandId,
                correlationId = request.correlationId,
                instrumentId = request.instrumentId,
                limitPrice = request.limitPrice,
                currency = request.currency
            )
        )
    }

    fun recordGuardrailRejection(
        guardrailType: String,
        request: AccountRiskCheckRequest,
        error: BoundaryError
    ) {
        try {
            val scope = rejectionScope(guardrailType, request, error)
            boundaryRejectionLog.recordRejection(
                guardrailType = guardrailType,
                scopeType = scope.first,
                scopeId = scope.second,
                request = request,
                error = error
            )
        } catch (ex: Exception) {
            System.err.println(
                "boundary_rejection_audit_failed guardrailType=$guardrailType route=${request.route} clientId=${request.clientId} commandId=${JsonCodec.escapeString(request.commandId)} message=${JsonCodec.escapeString(ex.message ?: "unknown")}"
            )
        }
    }

    private fun rejectionScope(
        guardrailType: String,
        request: AccountRiskCheckRequest,
        error: BoundaryError
    ): Pair<String, String> {
        if (guardrailType == "instrument-price-collar") {
            return "INSTRUMENT" to request.instrumentId
        }
        if (guardrailType == "authorization") {
            return "ACTOR" to request.actorId
        }
        val match = Regex("for ([A-Z_]+):([^:]+)(:|$)").find(error.message)
        if (match != null) {
            return match.groupValues[1] to match.groupValues[2]
        }
        return when {
            request.instrumentId.isNotBlank() -> "INSTRUMENT" to request.instrumentId
            request.venueSessionId.isNotBlank() -> "VENUE_SESSION" to request.venueSessionId
            else -> "GLOBAL" to "*"
        }
    }

    fun accountRiskRequest(
        clientId: String,
        route: String,
        idempotencyKey: String,
        correlationId: String,
        body: String,
        envelope: StreamCommandEnvelope?,
        preParsedJson: JsonDocument? = null
    ): AccountRiskCheckRequest {
        val json = preParsedJson ?: JsonCodec.parseObject(body)
        val commandType = envelope?.commandType ?: commandType(route)
        return AccountRiskCheckRequest(
            clientId = clientId,
            route = route,
            commandType = commandType,
            commandId = envelope?.commandId ?: json.string("commandId"),
            idempotencyKey = idempotencyKey,
            correlationId = correlationId,
            actorId = envelope?.actorId ?: json.string("actorId"),
            participantId = json.string("participantId"),
            accountId = json.string("accountId"),
            runId = envelope?.runId ?: json.string("runId").ifBlank { json.string("scenarioRunId") },
            venueSessionId = envelope?.venueSessionId ?: json.string("venueSessionId"),
            instrumentId = envelope?.instrumentId ?: json.string("instrumentId"),
            orderId = envelope?.orderId ?: json.string("orderId"),
            quantityUnits = json.string("quantityUnits"),
            limitPrice = json.string("limitPrice"),
            currency = json.string("currency"),
            payloadHash = envelope?.payloadHash ?: sha256Hex(body)
        )
    }

    private fun commandType(route: String): String {
        return when {
            route.endsWith("/orders/submit") -> "SubmitOrder"
            route.endsWith("/orders/cancel") -> "CancelOrder"
            route.endsWith("/orders/modify") -> "ModifyOrder"
            else -> "UnknownCommand"
        }
    }

    private fun sha256Hex(value: String): String {
        val digest = MessageDigest.getInstance("SHA-256").digest(value.toByteArray(Charsets.UTF_8))
        return digest.joinToString("") { "%02x".format(it) }
    }
}
