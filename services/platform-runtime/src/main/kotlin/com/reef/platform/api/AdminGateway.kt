package com.reef.platform.api

import com.reef.platform.application.admin.AdminIdentityService
import com.reef.platform.application.admin.AdminServiceTokenFamily
import com.reef.platform.infrastructure.json.JsonCodec

internal data class AdminGatewayRoute(
    val internalPath: String,
    val fallbackTokenFamily: String,
    val serviceTokenFamilies: Set<AdminServiceTokenFamily>,
    val sessionRoles: Set<String>
)

private val adminGatewayPlatformAdminRoles = setOf(AdminIdentityService.RolePlatformAdmin)
private val adminGatewayOperatorRoles = setOf(
    AdminIdentityService.RoleOperator,
    AdminIdentityService.RolePlatformAdmin
)

internal fun adminGatewayRouteFor(path: String, method: String = "POST"): AdminGatewayRoute? {
    return when (path) {
    "/admin/v1/reference/instruments" -> if (method in setOf("GET", "POST")) {
        AdminGatewayRoute("/reference/instruments", "admin", setOf(AdminServiceTokenFamily.Admin), adminGatewayOperatorRoles)
    } else {
        null
    }
    "/admin/v1/reference/participants" -> if (method in setOf("GET", "POST")) {
        AdminGatewayRoute("/reference/participants", "admin", setOf(AdminServiceTokenFamily.Admin), adminGatewayOperatorRoles)
    } else {
        null
    }
    "/admin/v1/reference/accounts" -> if (method in setOf("GET", "POST")) {
        AdminGatewayRoute("/reference/accounts", "admin", setOf(AdminServiceTokenFamily.Admin), adminGatewayOperatorRoles)
    } else {
        null
    }
    "/admin/v1/auth/roles" -> if (method in setOf("GET", "POST")) {
        AdminGatewayRoute("/auth/roles", "admin", setOf(AdminServiceTokenFamily.Admin), adminGatewayPlatformAdminRoles)
    } else {
        null
    }
    "/admin/v1/auth/actor-roles" -> if (method in setOf("GET", "POST")) {
        AdminGatewayRoute("/auth/actor-roles", "admin", setOf(AdminServiceTokenFamily.Admin), adminGatewayPlatformAdminRoles)
    } else {
        null
    }
    "/admin/v1/access/users" -> if (method == "GET") {
        AdminGatewayRoute(
            "/internal/admin/access/users",
            "admin",
            setOf(AdminServiceTokenFamily.Admin),
            adminGatewayOperatorRoles
        )
    } else {
        null
    }
    "/admin/v1/access/roles" -> if (method == "GET") {
        AdminGatewayRoute(
            "/internal/admin/access/roles",
            "admin",
            setOf(AdminServiceTokenFamily.Admin),
            adminGatewayOperatorRoles
        )
    } else {
        null
    }
    "/admin/v1/access/users/trust-state" -> if (method == "POST") {
        AdminGatewayRoute(
            "/internal/admin/access/users/trust-state",
            "admin",
            setOf(AdminServiceTokenFamily.Admin),
            adminGatewayOperatorRoles
        )
    } else {
        null
    }
    "/admin/v1/access/users/roles" -> if (method == "POST") {
        AdminGatewayRoute(
            "/internal/admin/access/users/roles",
            "admin",
            setOf(AdminServiceTokenFamily.Admin),
            adminGatewayOperatorRoles
        )
    } else {
        null
    }
    "/admin/v1/access/users/roles/revoke" -> if (method == "POST") {
        AdminGatewayRoute(
            "/internal/admin/access/users/roles/revoke",
            "admin",
            setOf(AdminServiceTokenFamily.Admin),
            adminGatewayOperatorRoles
        )
    } else {
        null
    }
    // GET reads the boundary's read-only mirror; POST writes through the admin
    // mutation path. Same public path, two different internal targets.
    "/admin/v1/risk/account-controls" -> AdminGatewayRoute(
        if (method == "GET") "/internal/boundary/account-risk/controls" else "/internal/admin/account-risk/controls",
        "admin",
        setOf(AdminServiceTokenFamily.Admin),
        adminGatewayPlatformAdminRoles
    )
    "/admin/v1/risk/circuit-breakers" -> AdminGatewayRoute(
        if (method == "GET") "/internal/boundary/circuit-breakers" else "/internal/admin/circuit-breakers",
        "admin",
        setOf(AdminServiceTokenFamily.Admin),
        adminGatewayPlatformAdminRoles
    )
    "/admin/v1/risk/price-collars" -> AdminGatewayRoute(
        if (method == "GET") "/internal/boundary/price-collars" else "/internal/admin/price-collars",
        "admin",
        setOf(AdminServiceTokenFamily.Admin),
        adminGatewayPlatformAdminRoles
    )
    "/admin/v1/projections/order-lifecycle/rebuild", "/admin/v1/projections/market-data/rebuild" -> if (method == "POST") {
        AdminGatewayRoute(
            path.replace("/admin/v1/", "/internal/admin/"),
            "admin",
            setOf(AdminServiceTokenFamily.Admin),
            adminGatewayOperatorRoles
        )
    } else {
        null
    }
    else -> null
    }
}

/** Serves /admin/v1, for whoever may use it. */
internal class AdminGateway(
    private val api: PlatformApi,
    private val adminSessionAuth: AdminSessionAuth,
    private val adminAccessGateway: AdminAccessGateway,
    private val adminDataRoutes: PlatformAdminDataRoutes
) {
    fun handleAdminGatewayRequest(request: PlatformHotPathRequest): PlatformHotPathResponse {
        val route = adminGatewayRouteFor(request.path, request.method)
            ?: return PlatformHotPathResponse(404, JsonCodec.writeObject("error" to "admin route not found"))
        val principal = when (val access = adminSessionAuth.authorizeGateway(request, route)) {
            is AdminGatewayAccess.Granted -> access.principal
            is AdminGatewayAccess.Refused -> return access.response
        }
        val body = if (request.method in setOf("POST", "PUT", "PATCH")) request.body else ""
        return adminSessionAuth.withPrincipal(principal) {
            adminSetupGatewayResponse(request.method, route.internalPath, request.query, body)
                ?: adminAccessGatewayResponse(request.method, route.internalPath, request.query, body)
                ?: adminDataRoutes.handle(
                    method = request.method,
                    path = route.internalPath,
                    query = request.query,
                    body = body
                )
                ?: PlatformHotPathResponse(404, JsonCodec.writeObject("error" to "admin route not found"))
        }
    }

    private fun adminAccessGatewayResponse(
        method: String,
        path: String,
        query: String?,
        body: String
    ): PlatformHotPathResponse? {
        if (!path.startsWith("/internal/admin/access/")) return null
        return when (path) {
            "/internal/admin/access/users" -> if (method == "GET") {
                adminAccessGateway.usersResponse(query)
            } else {
                methodNotAllowedResponse()
            }
            "/internal/admin/access/roles" -> if (method == "GET") {
                adminAccessGateway.rolesResponse()
            } else {
                methodNotAllowedResponse()
            }
            "/internal/admin/access/users/trust-state" -> if (method == "POST") {
                adminAccessGateway.updateTrustStateResponse(body)
            } else {
                methodNotAllowedResponse()
            }
            "/internal/admin/access/users/roles" -> if (method == "POST") {
                adminAccessGateway.assignRoleResponse(body)
            } else {
                methodNotAllowedResponse()
            }
            "/internal/admin/access/users/roles/revoke" -> if (method == "POST") {
                adminAccessGateway.revokeRoleResponse(body)
            } else {
                methodNotAllowedResponse()
            }
            else -> null
        }
    }

    private fun adminSetupGatewayResponse(
        method: String,
        path: String,
        query: String?,
        body: String
    ): PlatformHotPathResponse? {
        return when (path) {
            "/reference/instruments" -> getOrPostSetupGateway(method, { api.instruments() }, { api.createInstrument(body) })
            "/reference/participants" -> getOrPostSetupGateway(method, { api.participants() }, { api.createParticipant(body) })
            "/reference/accounts" -> getOrPostSetupGateway(method, { api.accounts() }, { api.createAccount(body) })
            "/auth/roles" -> getOrPostSetupGateway(method, { api.roles() }, { api.createRole(body) })
            "/auth/actor-roles" -> getOrPostSetupGateway(
                method,
                { api.actorRoles(queryValue(query, "actorId")) },
                { api.assignRole(body) }
            )
            "/internal/admin/projections/order-lifecycle/rebuild" -> adminSetupGatewayOperation { api.rebuildOrderLifecycleState() }
            "/internal/admin/projections/market-data/rebuild" -> adminSetupGatewayOperation {
                api.refreshMarketDataSnapshots(
                    queryValue(query, "projectionName").ifBlank { "market-data-top-of-book" },
                    queryValue(query, "sourceProjectionName").ifBlank { "runtime-normalized-venue-outcomes" }
                )
            }
            else -> null
        }
    }

    private fun getOrPostSetupGateway(
        method: String,
        getOperation: () -> String,
        postOperation: () -> String
    ): PlatformHotPathResponse {
        return when (method) {
            "GET" -> adminSetupGatewayOperation(getOperation)
            "POST" -> adminSetupGatewayOperation(postOperation)
            else -> methodNotAllowedResponse()
        }
    }

    private fun adminSetupGatewayOperation(operation: () -> String): PlatformHotPathResponse {
        return try {
            PlatformHotPathResponse(200, operation())
        } catch (ex: Exception) {
            PlatformHotPathResponse(503, runtimeUnavailableJson(ex))
        }
    }
}
