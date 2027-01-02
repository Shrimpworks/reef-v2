package com.reef.platform.api

import com.reef.platform.infrastructure.json.JsonCodec
import com.reef.platform.infrastructure.json.JsonDocument
import com.sun.net.httpserver.Headers

internal data class PlatformHotPathRequest(
    val method: String,
    val path: String,
    val query: String?,
    val headers: Headers,
    val remoteAddress: String? = null,
    val body: String = ""
) {
    fun parameter(name: String): String = queryValue(query, name)

    fun pathBelow(route: String): String = path.removePrefix(route).trimEnd('/')
}

data class PlatformHotPathResponse(
    val status: Int,
    val body: String = "",
    val contentType: String? = "application/json",
    val headers: Map<String, String> = emptyMap()
)

fun notFoundResponse() = PlatformHotPathResponse(404, JsonCodec.writeObject("error" to "not found"))

fun requestTooLargeResponse(maxBytes: Int) =
    PlatformHotPathResponse(413, JsonCodec.writeObject("error" to "request body too large", "maxBytes" to maxBytes))

/** The last resort of both web servers. */
internal fun requestFailedResponse(failure: Throwable): PlatformHotPathResponse {
    System.err.println("request_failed error=${failure.javaClass.name} message=${failure.message}")
    failure.printStackTrace()
    return PlatformHotPathResponse(
        500, JsonCodec.writeObject("error" to "runtime unavailable", "message" to (failure.message ?: "unknown"))
    )
}

fun parseGatewayJson(body: String): JsonDocument? {
    return try {
        JsonCodec.parseObject(body)
    } catch (_: IllegalArgumentException) {
        null
    }
}

fun invalidJsonPayloadResponse(): PlatformHotPathResponse {
    return PlatformHotPathResponse(400, JsonCodec.writeObject("error" to "invalid json payload"))
}

internal fun simpleErrorJson(error: String, message: String? = null): String {
    return if (message == null) {
        JsonCodec.writeObject("error" to error)
    } else {
        JsonCodec.writeObject("error" to error, "message" to message)
    }
}

internal fun runtimeUnavailableJson(ex: Exception): String {
    return simpleErrorJson("runtime unavailable", ex.message ?: "unknown")
}

internal fun correlationId(headers: Headers): String {
    return headers["X-Correlation-Id"]?.firstOrNull() ?: ""
}

internal fun participantId(headers: Headers): String {
    return headers["X-Participant-Id"]?.firstOrNull() ?: ""
}

internal fun ExternalApiBoundary.apiV1ReadErrorResponse(request: PlatformHotPathRequest, route: String): PlatformHotPathResponse? {
    val boundaryError = checkRead(request.headers, route) ?: return null
    return PlatformHotPathResponse(
        boundaryError.status,
        toErrorJson(boundaryError, correlationId(request.headers))
    )
}
