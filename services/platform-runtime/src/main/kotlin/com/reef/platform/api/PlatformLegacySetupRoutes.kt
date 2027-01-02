package com.reef.platform.api

import com.reef.platform.infrastructure.json.JsonCodec

internal const val LEGACY_INTERNAL_ROUTE_HEADER = "X-Reef-Internal-Route"

internal class PlatformLegacySetupRoutes(
    private val legacyMutationRoutesEnabled: Boolean,
    private val createInstrument: (String) -> String,
    private val instruments: () -> String,
    private val createParticipant: (String) -> String,
    private val participants: () -> String,
    private val createAccount: (String) -> String,
    private val accounts: () -> String,
    private val createRole: (String) -> String,
    private val roles: () -> String,
    private val assignRole: (String) -> String,
    private val actorRoles: (String) -> String,
    private val isLoopback: (String?) -> Boolean,
    private val internalHttpExposureMode: InternalHttpExposureMode
) {
    val paths = listOf("/reference/instruments", "/reference/participants", "/reference/accounts", "/auth/roles", "/auth/actor-roles")

    fun handle(request: PlatformHotPathRequest): PlatformHotPathResponse {
        return when (request.path) {
            "/reference/instruments" -> handleSetupRequest(request, createInstrument, instruments)
            "/reference/participants" -> handleSetupRequest(request, createParticipant, participants)
            "/reference/accounts" -> handleSetupRequest(request, createAccount, accounts)
            "/auth/roles" -> handleSetupRequest(request, createRole, roles)
            "/auth/actor-roles" -> handleSetupRequest(
                request,
                assignRole,
                getOperation = { actorRoles(queryValue(request.query, "actorId")) }
            )
            else -> notFoundResponse()
        }
    }

    private fun handleSetupRequest(
        request: PlatformHotPathRequest,
        postOperation: (String) -> String,
        getOperation: (() -> String)? = null
    ): PlatformHotPathResponse {
        return when (request.method) {
            "POST" -> post(request, postOperation)
            "GET" -> handleGet(request, getOperation)
            else -> methodNotAllowedResponse()
        }
    }

    fun post(
        request: PlatformHotPathRequest,
        postOperation: (String) -> String
    ): PlatformHotPathResponse {
        refusal(request)?.let { return it }
        return try {
            PlatformHotPathResponse(200, postOperation(request.body))
        } catch (ex: Exception) {
            PlatformHotPathResponse(503, runtimeUnavailableJson(ex))
        }
    }

    private fun handleGet(
        request: PlatformHotPathRequest,
        getOperation: (() -> String)?
    ): PlatformHotPathResponse {
        val operation = getOperation ?: return methodNotAllowedResponse()
        refusal(request)?.let { return it }
        return try {
            PlatformHotPathResponse(200, operation())
        } catch (ex: Exception) {
            PlatformHotPathResponse(503, runtimeUnavailableJson(ex))
        }
    }

    /** Why this request may not use such a route, or null. */
    fun refusal(request: PlatformHotPathRequest): PlatformHotPathResponse? {
        if (!legacyMutationRoutesEnabled) {
            return PlatformHotPathResponse(403, simpleErrorJson("legacy route disabled"))
        }
        when (internalHttpExposureMode) {
            InternalHttpExposureMode.Disabled -> return PlatformHotPathResponse(404, "")
            InternalHttpExposureMode.LocalOnly -> {
                if (!isLoopback(request.remoteAddress)) {
                    return PlatformHotPathResponse(
                        403,
                        JsonCodec.writeObject(
                            "error" to "legacy route requires loopback access",
                            "mode" to "local"
                        )
                    )
                }
            }
            InternalHttpExposureMode.Enabled -> Unit
        }
        val internalMarker = request.headers[LEGACY_INTERNAL_ROUTE_HEADER]?.firstOrNull()
        if (internalMarker != "true") {
            return PlatformHotPathResponse(
                403,
                JsonCodec.writeObject(
                    "error" to "legacy route requires internal marker",
                    "header" to LEGACY_INTERNAL_ROUTE_HEADER
                )
            )
        }
        return null
    }
}
