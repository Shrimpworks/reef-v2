package com.reef.platform.api

import com.reef.platform.infrastructure.diagnostics.HotPathMetrics
import com.reef.platform.infrastructure.json.JsonCodec
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

internal fun streamCommandPublicationMarker(
    store: StreamCommandIntakeStore?,
    mode: String,
    runtimeRole: PlatformRuntimeRole
): StreamCommandPublicationMarker? {
    val marker = store ?: return null
    return when (mode.trim().lowercase()) {
        "async" -> if (runtimeRole == PlatformRuntimeRole.Api) AsyncStreamCommandPublicationMarker(marker) else marker
        "none", "disabled" -> null
        else -> marker
    }
}

/** Takes an order, a change or a cancel into the log, and answers once the log has it. */
internal class StreamAckIntake(
    private val api: PlatformApi,
    private val boundary: ExternalApiBoundary,
    private val guardrails: OrderGuardrails,
    private val abuseProtectionHook: AbuseProtectionHook,
    private val pressure: StreamIntakePressure,
    private val streamCommandIntakeStore: StreamCommandIntakeStore?,
    private val streamCommandPublisher: StreamCommandPublisher?,
    private val streamCommandConfig: StreamCommandConfig,
    private val streamCommandPublicationMarker: StreamCommandPublicationMarker?,
    private val streamCommandMarkPublishedMode: String,
    private val streamCommandPublishResponseTimeoutMs: Long
) {
    private companion object {
        val streamPublishTimeoutExecutor = ScheduledThreadPoolExecutor(1) { runnable ->
            Thread(runnable, "reef-stream-publish-timeout").apply { isDaemon = true }
        }.apply {
            removeOnCancelPolicy = true
        }
        val streamPublishFailureLogCount = AtomicLong(0L)
        val streamPublishFailureLastLogMs = AtomicLong(0L)
    }

    fun handleStreamAckMutationResponse(
        route: String,
        clientId: String,
        participantId: String,
        idempotencyKey: String,
        correlationId: String,
        body: String
    ): CompletableFuture<PlatformHotPathResponse> {
        val started = System.nanoTime()
        val intakeStore = streamCommandIntakeStore
        val publisher = streamCommandPublisher
        if (intakeStore == null || publisher == null) {
            return completedStreamAckResponse(started, PlatformHotPathResponse(503, simpleErrorJson("stream command intake unavailable")))
        }

        val envelopeResult = HotPathMetrics.time("api.streamAck.envelope") {
            StreamCommandEnvelopeBuilder.fromRequest(
                clientId = clientId,
                participantId = participantId,
                route = route,
                idempotencyKey = idempotencyKey,
                body = body,
                config = streamCommandConfig
            )
        }
        val envelope = when (envelopeResult) {
            is EitherBoundaryError.Error -> {
                return completedStreamAckResponse(
                    started,
                    PlatformHotPathResponse(envelopeResult.error.status, boundary.toErrorJson(envelopeResult.error, correlationId))
                )
            }
            is EitherBoundaryError.Envelope -> envelopeResult.envelope
        }

        val initialReference = envelope.reference(streamCommandConfig.streamName)
        fun refused(violation: BoundaryError): CompletableFuture<PlatformHotPathResponse> {
            // To a client, a refusal says that the command was not placed. One that came in before, under whatever key, may
            // be in the log.
            val response = try {
                if (intakeStore.findByCommandId(envelope.commandId) != null) {
                    outcomeUnknownResponse(envelope.commandId, correlationId)
                } else {
                    PlatformHotPathResponse(violation.status, boundary.toErrorJson(violation, correlationId))
                }
            } catch (ex: Exception) {
                intakeUnavailableResponse(ex, route, clientId, idempotencyKey, correlationId)
            }
            return completedStreamAckResponse(started, response)
        }

        val json = JsonCodec.parseObject(body)
        val riskRequest = guardrails.accountRiskRequest(clientId, route, idempotencyKey, correlationId, body, envelope, json)
        val breakerViolation = HotPathMetrics.time("api.streamAck.commandCircuitBreaker") {
            guardrails.commandCircuitBreakerViolation(riskRequest)
        }
        if (breakerViolation != null) {
            guardrails.recordGuardrailRejection("command-circuit-breaker", riskRequest, breakerViolation)
            return refused(breakerViolation)
        }

        val collarViolation = HotPathMetrics.time("api.streamAck.instrumentPriceCollar") {
            guardrails.instrumentPriceCollarViolation(riskRequest)
        }
        if (collarViolation != null) {
            guardrails.recordGuardrailRejection("instrument-price-collar", riskRequest, collarViolation)
            return refused(collarViolation)
        }

        val riskViolation = HotPathMetrics.time("api.streamAck.accountRisk") {
            guardrails.accountRiskViolation(riskRequest)
        }
        if (riskViolation != null) return refused(riskViolation)

        val abuseViolation = HotPathMetrics.time("api.streamAck.abuse") {
            abuseProtectionHook.allow(clientId, route)
        }
        if (abuseViolation != null) return refused(abuseViolation)

        val streamBackpressure = HotPathMetrics.time("api.streamAck.backpressure") {
            pressure.streamCommandBackpressure()
        }
        if (streamBackpressure != null) return refused(streamBackpressure)

        val reservation = try {
            val refusal = HotPathMetrics.time("api.streamAck.refusal") {
                api.refusal(route, json)
            }
            // A repeat was allowed the first time and may be in the log, so it gets the first answer.
            if (refusal != null && !isReserved(intakeStore, initialReference)) {
                val unauthorized = refusal.code == "AUTHORIZATION_ERROR"
                val violation = BoundaryError(if (unauthorized) 403 else 400, refusal.code, refusal.reason)
                guardrails.recordGuardrailRejection(if (unauthorized) "authorization" else "reference-data", riskRequest, violation)
                return refused(violation)
            }
            HotPathMetrics.time("api.streamAck.reserve") {
                intakeStore.reserve(envelope, initialReference)
            }
        } catch (ex: Exception) {
            return completedStreamAckResponse(
                started, intakeUnavailableResponse(ex, route, clientId, idempotencyKey, correlationId)
            )
        }

        when (reservation) {
            is StreamCommandReservation.Conflict -> {
                return completedStreamAckResponse(
                    started,
                    PlatformHotPathResponse(
                        409,
                        boundary.toErrorJson(
                            BoundaryError(
                                409,
                                "IDEMPOTENCY_PAYLOAD_CONFLICT",
                                "idempotency key was already used with a different command payload"
                            ),
                            correlationId
                        )
                    )
                )
            }
            is StreamCommandReservation.Replay -> {
                if (reservation.reference.streamSequence > 0L) {
                    return completedStreamAckResponse(
                        started,
                        PlatformHotPathResponse(202, StreamCommandResponse.acceptedJson(reservation.reference))
                    )
                }
            }
            is StreamCommandReservation.Reserved -> {
            }
        }

        val publishStarted = System.nanoTime()
        val publishFuture = publishStreamCommand(publisher, envelope)
        val responseTimedOut = AtomicBoolean(false)
        val responseFuture = publishResponseFuture(publishFuture, responseTimedOut)
        publishFuture.whenComplete { ack, failure ->
            if (failure == null && responseTimedOut.get()) {
                markStreamCommandPublished(envelope.commandId, ack.streamSequence)
            }
        }
        return responseFuture.handle { ack, failure ->
            HotPathMetrics.record("api.streamAck.publishAck", System.nanoTime() - publishStarted)
            if (failure != null) {
                val cause = rootCause(failure)
                val errorMessage = cause.message ?: "unknown"
                logStreamCommandPublishFailure(route, clientId, idempotencyKey, correlationId, envelope.subject, errorMessage)
                // An earlier copy may have reached the log, whatever became of this one.
                val neverSent = cause is StreamCommandPublishBackpressureException || cause is StreamCommandNotSentException
                if (neverSent && reservation is StreamCommandReservation.Reserved) {
                    notPlacedResponse(if (cause is StreamCommandPublishBackpressureException) 429 else 503, envelope.commandId, correlationId)
                } else {
                    outcomeUnknownResponse(envelope.commandId, correlationId)
                }
            } else {
                markStreamCommandPublished(envelope.commandId, ack.streamSequence)
                val publishedReference = envelope.reference(ack.streamName, ack.streamSequence)
                PlatformHotPathResponse(202, StreamCommandResponse.acceptedJson(publishedReference))
            }
        }.whenComplete { _, _ ->
            HotPathMetrics.record("api.streamAck.total", System.nanoTime() - started)
        }
    }

    private fun notPlacedResponse(status: Int, commandId: String, correlationId: String) = unconfirmedResponse(
        status, "COMMAND_NOT_PLACED", "the command log did not take the command; it was not placed", commandId, correlationId
    )

    private fun outcomeUnknownResponse(commandId: String, correlationId: String) = unconfirmedResponse(
        503, "COMMAND_OUTCOME_UNKNOWN",
        "the command may have been placed; ask for its status, or send it again with the same idempotency key",
        commandId, correlationId
    )

    private fun unconfirmedResponse(status: Int, code: String, message: String, commandId: String, correlationId: String) =
        PlatformHotPathResponse(
            status,
            JsonCodec.writeObject(
                "code" to code,
                "message" to message,
                "correlationId" to correlationId,
                "commandId" to commandId,
                "statusUrl" to "/api/v1/commands/$commandId"
            )
        )

    private fun intakeUnavailableResponse(
        failure: Exception,
        route: String,
        clientId: String,
        idempotencyKey: String,
        correlationId: String
    ): PlatformHotPathResponse {
        val errorMessage = failure.message ?: "unknown"
        System.err.println(
            "stream_command_intake_unavailable route=$route clientId=$clientId idempotencyKey=$idempotencyKey correlationId=$correlationId message=${JsonCodec.escapeString(errorMessage)}"
        )
        return PlatformHotPathResponse(503, simpleErrorJson("stream command intake unavailable", errorMessage))
    }

    private fun isReserved(store: StreamCommandIntakeStore, request: StreamCommandReference): Boolean {
        val reserved = store.findByCommandId(request.commandId) ?: return false
        return reserved.clientId == request.clientId && reserved.route == request.route &&
            reserved.idempotencyKey == request.idempotencyKey
    }

    private fun publishResponseFuture(
        publishFuture: CompletableFuture<StreamPublishAck>,
        responseTimedOut: AtomicBoolean
    ): CompletableFuture<StreamPublishAck> {
        if (streamCommandPublishResponseTimeoutMs <= 0L) return publishFuture
        val bounded = CompletableFuture<StreamPublishAck>()
        val timeoutTask = streamPublishTimeoutExecutor.schedule({
            responseTimedOut.set(true)
            bounded.completeExceptionally(
                StreamCommandPublishTimeoutException("timed out waiting ${streamCommandPublishResponseTimeoutMs}ms for stream command publish ack")
            )
        }, streamCommandPublishResponseTimeoutMs, TimeUnit.MILLISECONDS)
        publishFuture.whenComplete { ack, failure ->
            timeoutTask.cancel(false)
            if (failure != null) {
                bounded.completeExceptionally(failure)
            } else {
                bounded.complete(ack)
            }
        }
        return bounded
    }

    private fun logStreamCommandPublishFailure(
        route: String,
        clientId: String,
        idempotencyKey: String,
        correlationId: String,
        subject: String,
        errorMessage: String
    ) {
        val count = streamPublishFailureLogCount.incrementAndGet()
        val now = System.currentTimeMillis()
        val previous = streamPublishFailureLastLogMs.get()
        val shouldLog = count <= 10L ||
            count % 1_000L == 0L ||
            (now - previous >= 1_000L && streamPublishFailureLastLogMs.compareAndSet(previous, now))
        if (!shouldLog) return
        System.err.println(
            "stream_command_publish_failed count=$count route=$route clientId=$clientId idempotencyKey=$idempotencyKey correlationId=$correlationId subject=$subject message=${JsonCodec.escapeString(errorMessage)}"
        )
    }

    private fun publishStreamCommand(
        publisher: StreamCommandPublisher,
        envelope: StreamCommandEnvelope
    ): CompletableFuture<StreamPublishAck> {
        return if (publisher is AsyncStreamCommandPublisher) {
            publisher.publishAsync(envelope)
        } else {
            try {
                CompletableFuture.completedFuture(publisher.publish(envelope))
            } catch (ex: Exception) {
                CompletableFuture.failedFuture(ex)
            }
        }
    }

    private fun completedStreamAckResponse(
        started: Long,
        response: PlatformHotPathResponse
    ): CompletableFuture<PlatformHotPathResponse> {
        HotPathMetrics.record("api.streamAck.total", System.nanoTime() - started)
        return CompletableFuture.completedFuture(response)
    }

    /** The log has the command. If that cannot be noted, a repeat is sent on, and matching recognises it. */
    private fun markStreamCommandPublished(commandId: String, streamSequence: Long) {
        try {
            notePublished(commandId, streamSequence)
        } catch (ex: Exception) {
            System.err.println("stream_command_mark_published_failed commandId=$commandId message=${JsonCodec.escapeString(ex.message ?: "unknown")}")
        }
    }

    private fun notePublished(commandId: String, streamSequence: Long) {
        val marker = streamCommandPublicationMarker ?: return
        if (streamCommandMarkPublishedMode.trim().lowercase() == "async") {
            HotPathMetrics.time("api.streamAck.enqueuePublished") {
                marker.markPublishedByCommandId(commandId, streamSequence)
            }
            return
        }
        HotPathMetrics.time("api.streamAck.markPublished") {
            marker.markPublishedByCommandId(commandId, streamSequence)
        }
    }
}
