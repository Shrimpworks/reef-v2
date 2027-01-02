package com.reef.platform.api

import com.sun.net.httpserver.Headers

/** What became of a command: from the results if they are in, else from what intake knows of it. */
internal class CommandStatusReads(
    private val api: PlatformApi,
    private val boundary: ExternalApiBoundary,
    private val commandProcessingMode: CommandProcessingMode,
    private val commandStatusLookup: CommandStatusLookup?,
    private val streamCommandIntakeStore: StreamCommandIntakeStore?,
    private val streamCommandPublicationMarker: StreamCommandPublicationMarker?
) {
    private fun commandStatusReadScopeError(headers: Headers, status: CommandStatusView): BoundaryError? {
        val clientId = boundary.clientId(headers).orEmpty()
        if (status.clientId.isBlank() && status.participantId.isBlank()) {
            return BoundaryError(403, "OBJECT_AUTH_REQUIRED", "command status scope is unavailable")
        }
        if (status.clientId.isNotBlank() && status.clientId != clientId) {
            return BoundaryError(403, "OBJECT_AUTH_DENIED", "command scope does not match authenticated client")
        }
        if (status.participantId.isBlank()) {
            return null
        }
        return boundary.checkParticipantScope(headers, status.participantId)
    }

    fun commandStatusLookupResponse(request: PlatformHotPathRequest): PlatformHotPathResponse {
        if (request.method != "GET") {
            return methodNotAllowedResponse()
        }
        val readError = boundary.apiV1ReadErrorResponse(request, "/api/v1/commands/{commandId}")
        if (readError != null) {
            return readError
        }
        val commandId = request.path.removePrefix("/api/v1/commands/").trim('/')
        if (commandId.isBlank()) {
            return PlatformHotPathResponse(404, simpleErrorJson("command not found"))
        }
        val status = commandStatus(commandId)
            ?: return PlatformHotPathResponse(404, simpleErrorJson("command not found"))
        val scopeError = commandStatusReadScopeError(request.headers, status)
        if (scopeError != null) {
            return PlatformHotPathResponse(
                scopeError.status,
                boundary.toErrorJson(scopeError, correlationId(request.headers))
            )
        }
        return PlatformHotPathResponse(200, CommandStatusResponse.statusJson(status))
    }

    private fun commandStatus(commandId: String): CommandStatusView? {
        val streamReferenceStatus = streamCommandReferenceStatus(commandId)
        val capturedStatus = commandStatusLookup
            ?.findCommandStatus(commandId)
            ?.withReadScopeFrom(streamReferenceStatus)
            ?: streamReferenceStatus
        try {
            api.canonicalCommandOutcome(commandId)?.let { outcome ->
                return outcome.toStatusView().withReadScopeFrom(capturedStatus)
            }
            api.venueEventBatchCommandReference(commandId)?.let { reference ->
                return reference.toStatusView().withReadScopeFrom(capturedStatus)
            }
        } catch (ex: Exception) {
            System.err.println("canonical_command_status_lookup_failed commandId=$commandId message=${ex.message ?: "unknown"}")
        }
        capturedStatus?.let { return it }
        return null
    }

    private fun streamCommandReferenceStatus(commandId: String): CommandStatusView? {
        if (commandProcessingMode != CommandProcessingMode.StreamAck) return null
        val reference = streamCommandIntakeStore?.findByCommandId(commandId) ?: return null
        // Without a marker, intake never notes that the log took a command, and has nothing to say about it.
        if (reference.streamSequence <= 0L && streamCommandPublicationMarker == null) return null
        return reference.toStatusView()
    }

    private fun CommandStatusView.withReadScopeFrom(fallback: CommandStatusView?): CommandStatusView {
        if (fallback == null) return this
        return copy(
            clientId = clientId.ifBlank { fallback.clientId },
            route = route.ifBlank { fallback.route },
            idempotencyKey = idempotencyKey.ifBlank { fallback.idempotencyKey },
            participantId = participantId.ifBlank { fallback.participantId }
        )
    }
}
