package com.reef.platform.api

import com.reef.platform.application.admin.AdminAuthService
import com.reef.platform.application.admin.AdminGitHubOAuthClient
import com.reef.platform.application.admin.AdminIdentityService
import com.reef.platform.application.admin.AdminTrustState
import com.reef.platform.application.admin.AuthorizationException
import com.reef.platform.infrastructure.config.RuntimeEnv
import com.reef.platform.infrastructure.json.JsonCodec
import com.sun.net.httpserver.Headers
import java.net.InetAddress
import java.net.URI
import java.time.Instant

data class AdminRequestPrincipal(
    val actorId: String,
    val correlationId: String,
    val occurredAt: String
)

internal sealed class AdminGatewayAccess {
    data class Granted(val principal: AdminRequestPrincipal) : AdminGatewayAccess()
    data class Refused(val response: PlatformHotPathResponse) : AdminGatewayAccess()
}

private const val localDevAdminActorId = "admin-cli"

enum class InternalHttpExposureMode {
    Disabled,
    LocalOnly,
    Enabled;

    companion object {
        fun fromEnv(lookup: (String) -> String? = System::getenv): InternalHttpExposureMode {
            return when (RuntimeEnv.string("PLATFORM_INTERNAL_HTTP_MODE", "local", lookup).trim().lowercase()) {
                "disabled", "off", "false", "0" -> Disabled
                "enabled", "all", "raw-external" -> Enabled
                else -> LocalOnly
            }
        }
    }
}

/**
 * Owns admin session/cookie state, GitHub OAuth login, and the auth decision for
 * internal admin-gateway routes (session cookie, service token, or static bearer token).
 * Callers thread the resolved [AdminRequestPrincipal] through [withPrincipal] for the
 * duration of a request so downstream gateways can read it via [currentPrincipal].
 */
internal class AdminSessionAuth(
    private val adminAuthService: AdminAuthService?,
    private val adminIdentityService: AdminIdentityService?,
    private val adminGitHubOAuthClient: AdminGitHubOAuthClient?,
    private val adminSessionCookieName: String,
    private val adminSessionCookieSecure: Boolean,
    private val localDevAdminAuthBypass: Boolean,
    private val internalHttpExposureMode: InternalHttpExposureMode,
    private val envLookup: (String) -> String? = System::getenv,
    private val localDevAdminUiBaseUrl: String? = localDevAdminUiBaseUrl(envLookup)
) {
    private val adminRequestPrincipal = ThreadLocal<AdminRequestPrincipal?>()

    fun handle(request: PlatformHotPathRequest): PlatformHotPathResponse {
        val answer = when (request.path) {
            "/admin/auth/github/start" -> if (request.method == "GET") ::startGitHubSignIn else null
            "/admin/auth/github/callback" -> if (request.method == "GET") ::finishGitHubSignIn else null
            "/admin/auth/session" -> if (request.method == "GET") ::currentSession else null
            "/admin/auth/logout" -> if (request.method == "POST") ::signOut else null
            else -> return notFoundResponse()
        }
        return answer?.invoke(request) ?: methodNotAllowedResponse()
    }

    private fun startGitHubSignIn(request: PlatformHotPathRequest): PlatformHotPathResponse {
        val auth = adminAuthService
        val github = adminGitHubOAuthClient
        if (auth == null || github == null) return adminAuthUnavailableResponse()
        return try {
            val redirectPath = request.parameter("redirectPath")
                .ifBlank { request.parameter("redirect") }
                .ifBlank { "/" }
            val start = auth.beginGitHubOAuth(redirectPath)
            redirect(github.authorizationUrl(start.stateToken))
        } catch (ex: IllegalArgumentException) {
            PlatformHotPathResponse(400, JsonCodec.writeObject("error" to (ex.message ?: "invalid admin auth start")))
        }
    }

    private fun finishGitHubSignIn(request: PlatformHotPathRequest): PlatformHotPathResponse {
        val auth = adminAuthService
        val identity = adminIdentityService
        val github = adminGitHubOAuthClient
        if (auth == null || identity == null || github == null) return adminAuthUnavailableResponse()
        if (request.parameter("error").isNotBlank()) {
            return PlatformHotPathResponse(400, JsonCodec.writeObject("error" to "GitHub OAuth rejected request"))
        }
        val code = request.parameter("code")
        val stateToken = request.parameter("state")
        if (code.isBlank() || stateToken.isBlank()) {
            return PlatformHotPathResponse(400, JsonCodec.writeObject("error" to "code and state are required"))
        }
        return try {
            val state = auth.consumeGitHubOAuthState(stateToken)
            val githubIdentity = github.exchangeCode(code)
            val user = identity.ensureGitHubUser(githubIdentity)
            val session = auth.createSession(user.reefUserId)
            redirect(adminUiRedirectLocation(state.redirectPath), sessionCookie(session.token, maxAgeSeconds = 43_200))
        } catch (ex: IllegalArgumentException) {
            PlatformHotPathResponse(401, JsonCodec.writeObject("error" to "admin auth failed"))
        } catch (ex: Exception) {
            System.err.println("admin_github_oauth_callback_failed error=${ex.javaClass.simpleName} message=${ex.message.orEmpty()}")
            PlatformHotPathResponse(502, JsonCodec.writeObject("error" to "admin auth upstream failed"))
        }
    }

    private fun currentSession(request: PlatformHotPathRequest): PlatformHotPathResponse {
        if (allowLocalDevAdminAuthBypass(request)) return localDevAdminSession()
        val auth = adminAuthService ?: return adminAuthUnavailableResponse()
        val token = adminSessionCookie(request.headers)
        if (token.isBlank()) return unauthorizedResponse()
        return try {
            val session = auth.authenticateSession(token)
            val user = adminIdentityService?.user(session.reefUserId)
            val identityRoles = adminIdentityService
                ?.rolesForUser(session.reefUserId)
                ?.map { it.roleId }
                .orEmpty()
            val roles = identityRoles.distinct().sorted()
            PlatformHotPathResponse(
                200,
                JsonCodec.writeObject(
                    "status" to "ok",
                    "reefUserId" to session.reefUserId,
                    "githubLogin" to (user?.githubLogin ?: ""),
                    "displayName" to (user?.displayName ?: ""),
                    "trustState" to (user?.trustState?.dbValue ?: ""),
                    "roles" to roles,
                    "authProvider" to session.authProvider.dbValue,
                    "expiresAt" to session.expiresAt.toString()
                )
            )
        } catch (ex: IllegalArgumentException) {
            unauthorizedResponse().copy(headers = clearedSessionCookie())
        }
    }

    private fun signOut(request: PlatformHotPathRequest): PlatformHotPathResponse {
        val auth = adminAuthService ?: return adminAuthUnavailableResponse()
        val token = adminSessionCookie(request.headers)
        if (token.isNotBlank()) {
            try {
                auth.revokeSession(token)
            } catch (_: IllegalArgumentException) {
                // Logout is idempotent from the browser perspective.
            }
        }
        return PlatformHotPathResponse(200, JsonCodec.writeObject("status" to "ok"), headers = clearedSessionCookie())
    }

    /** Lets the admin pages of a local set-up, which come from another port, use these routes from the browser. */
    fun withLocalDevAdminUiCors(request: PlatformHotPathRequest, answer: () -> PlatformHotPathResponse): PlatformHotPathResponse {
        val baseUrl = localDevAdminUiBaseUrl
        if (baseUrl == null || headerValue(request.headers, "Origin").trim() != baseUrl) return answer()
        val allowed = mapOf(
            "Vary" to "Origin",
            "Access-Control-Allow-Origin" to baseUrl,
            "Access-Control-Allow-Credentials" to "true"
        )
        if (request.method != "OPTIONS") return answer().let { it.copy(headers = it.headers + allowed) }
        val requestedHeaders = headerValue(request.headers, "Access-Control-Request-Headers").trim()
        return PlatformHotPathResponse(
            204,
            contentType = null,
            headers = allowed + mapOf(
                "Access-Control-Allow-Methods" to "GET,POST,PUT,PATCH,OPTIONS",
                "Access-Control-Allow-Headers" to
                    requestedHeaders.ifBlank { "authorization,content-type,x-client-id,x-correlation-id,x-reef-actor-id" },
                "Access-Control-Max-Age" to "600"
            )
        )
    }

    fun isLoopback(address: String?): Boolean {
        if (address.isNullOrBlank()) return false
        return try {
            InetAddress.getByName(address).isLoopbackAddress
        } catch (_: Exception) {
            false
        }
    }

    fun <T> withPrincipal(principal: AdminRequestPrincipal, block: () -> T): T {
        val prior = adminRequestPrincipal.get()
        adminRequestPrincipal.set(principal)
        try {
            return block()
        } finally {
            adminRequestPrincipal.set(prior)
        }
    }

    fun principal(headers: Headers): AdminRequestPrincipal {
        return AdminRequestPrincipal(
            actorId = headerValue(headers, "X-Reef-Actor-Id").ifBlank { "admin-cli" },
            correlationId = headerValue(headers, "X-Correlation-Id").ifBlank {
                headerValue(headers, "X-Reef-Correlation-Id").ifBlank { "internal-admin" }
            },
            occurredAt = headerValue(headers, "X-Reef-Occurred-At").ifBlank { Instant.now().toString() }
        )
    }

    fun currentPrincipal(): AdminRequestPrincipal {
        return adminRequestPrincipal.get() ?: AdminRequestPrincipal(
            actorId = "admin-cli",
            correlationId = "internal-admin",
            occurredAt = Instant.now().toString()
        )
    }

    fun authorizeGateway(request: PlatformHotPathRequest, route: AdminGatewayRoute): AdminGatewayAccess {
        if (allowLocalDevAdminAuthBypass(request)) {
            return AdminGatewayAccess.Granted(adminPrincipalForActor(request.headers, localDevAdminActorId))
        }

        val auth = adminAuthService
        if (auth != null) {
            val sessionToken = adminSessionCookie(request.headers)
            if (sessionToken.isNotBlank()) {
                try {
                    val session = auth.authenticateSession(sessionToken)
                    sessionRouteAuthorizationError(session.reefUserId, route)?.let { return AdminGatewayAccess.Refused(it) }
                    return AdminGatewayAccess.Granted(adminPrincipalForActor(request.headers, session.reefUserId))
                } catch (_: IllegalArgumentException) {
                    return AdminGatewayAccess.Refused(unauthorizedResponse().copy(headers = clearedSessionCookie()))
                }
            }
            bearerToken(request.headers)?.let { token ->
                route.serviceTokenFamilies.forEach { family ->
                    try {
                        val serviceToken = auth.authenticateServiceToken(token, family)
                        return AdminGatewayAccess.Granted(adminPrincipalForActor(request.headers, serviceToken.subjectActorId))
                    } catch (_: AuthorizationException) {
                        // Unknown DB-issued service tokens may still be valid
                        // static gateway fallback tokens configured in env.
                    } catch (_: IllegalArgumentException) {
                        // Try the next permitted service-token family for this route.
                    }
                }
            }
        }

        val envName = adminGatewayFallbackTokenEnv(route)
        val token = RuntimeEnv.string(envName, "", envLookup)
        val expected = "Bearer $token"
        if (token.isNotBlank() && headerValue(request.headers, "Authorization") == expected) {
            return AdminGatewayAccess.Granted(staticFallbackPrincipal(request.headers, route))
        }
        if (auth == null && token.isBlank()) {
            return AdminGatewayAccess.Refused(
                PlatformHotPathResponse(503, JsonCodec.writeObject("error" to "$envName is not configured"))
            )
        }
        return AdminGatewayAccess.Refused(unauthorizedResponse())
    }

    private fun staticFallbackPrincipal(headers: Headers, route: AdminGatewayRoute): AdminRequestPrincipal {
        return adminPrincipalForActor(headers, staticFallbackActorId(route))
    }

    private fun staticFallbackActorId(route: AdminGatewayRoute): String {
        val familyActorEnv = when (route.fallbackTokenFamily) {
            "admin" -> "ADMIN_API_ACTOR_ID"
            else -> error("no fallback actor for ${route.fallbackTokenFamily}")
        }
        return RuntimeEnv.string(
            familyActorEnv,
            RuntimeEnv.string("ADMIN_ACTOR_ID", localDevAdminActorId, envLookup),
            envLookup
        ).trim().ifBlank { localDevAdminActorId }
    }

    private fun adminGatewayFallbackTokenEnv(route: AdminGatewayRoute): String {
        return when (route.fallbackTokenFamily) {
            "admin" -> "ADMIN_API_TOKEN"
            else -> error("no fallback token for ${route.fallbackTokenFamily}")
        }
    }

    private fun sessionRouteAuthorizationError(
        reefUserId: String,
        route: AdminGatewayRoute
    ): PlatformHotPathResponse? {
        val identity = adminIdentityService
            ?: return PlatformHotPathResponse(403, JsonCodec.writeObject("error" to "admin identity service is required"))
        val user = identity.user(reefUserId)
            ?: return PlatformHotPathResponse(403, JsonCodec.writeObject("error" to "admin identity is required"))
        if (user.trustState != AdminTrustState.Trusted) {
            return PlatformHotPathResponse(403, JsonCodec.writeObject("error" to "trusted admin identity is required"))
        }
        val roles = identity.rolesForUser(reefUserId).map { it.roleId }.toSet()
        if (roles.any { it in route.sessionRoles }) return null
        return PlatformHotPathResponse(
            403,
            JsonCodec.writeObject(
                "error" to "admin role required",
                "requiredRoles" to route.sessionRoles.sorted()
            )
        )
    }

    private fun bearerToken(headers: Headers): String? {
        val authorization = headerValue(headers, "Authorization")
        if (!authorization.startsWith("Bearer ")) return null
        return authorization.removePrefix("Bearer ").trim().ifBlank { null }
    }

    private fun adminPrincipalForActor(headers: Headers, actorId: String): AdminRequestPrincipal {
        val headerPrincipal = principal(headers)
        return headerPrincipal.copy(actorId = actorId)
    }

    private fun adminAuthUnavailableResponse(): PlatformHotPathResponse {
        return PlatformHotPathResponse(503, JsonCodec.writeObject("error" to "admin auth is not configured"))
    }

    private fun allowLocalDevAdminAuthBypass(request: PlatformHotPathRequest): Boolean {
        return localDevAdminAuthBypass && isLoopback(request.remoteAddress)
    }

    private fun localDevAdminSession() = PlatformHotPathResponse(
        200,
        JsonCodec.writeObject(
            "status" to "ok",
            "reefUserId" to localDevAdminActorId,
            "githubLogin" to "local-dev-admin",
            "displayName" to "Local Dev Admin",
            "trustState" to "trusted",
            "roles" to listOf("operator", "participant"),
            "authProvider" to "local-dev",
            "expiresAt" to ""
        )
    )

    private fun adminSessionCookie(headers: Headers): String {
        return headerValue(headers, "Cookie")
            .split(";")
            .asSequence()
            .map { it.trim() }
            .firstOrNull { it.startsWith("$adminSessionCookieName=") }
            ?.substringAfter("=")
            .orEmpty()
    }

    private fun sessionCookie(token: String, maxAgeSeconds: Int): Map<String, String> {
        val secure = if (adminSessionCookieSecure) "; Secure" else ""
        return mapOf(
            "Set-Cookie" to "$adminSessionCookieName=$token; Max-Age=$maxAgeSeconds; Path=/; HttpOnly; SameSite=Lax$secure"
        )
    }

    private fun clearedSessionCookie(): Map<String, String> = sessionCookie("", maxAgeSeconds = 0)

    private fun adminUiRedirectLocation(redirectPath: String): String {
        val path = com.reef.platform.application.admin.AdminAuthTokenCodec.redirectPath(redirectPath)
        return localDevAdminUiBaseUrl?.let { baseUrl -> "$baseUrl$path" } ?: path
    }

    private fun headerValue(headers: Headers, name: String): String {
        return headers[name]?.firstOrNull().orEmpty()
    }

    private fun unauthorizedResponse() = PlatformHotPathResponse(401, JsonCodec.writeObject("error" to "unauthorized"))

    private fun redirect(location: String, headers: Map<String, String> = emptyMap()) =
        PlatformHotPathResponse(302, contentType = null, headers = headers + ("Location" to location))
}

internal fun localDevAdminUiBaseUrl(lookup: (String) -> String? = System::getenv): String? {
    val reefEnv = RuntimeEnv.string("REEF_ENV", "", lookup).trim().lowercase()
    if (reefEnv != "local") return null
    val raw = RuntimeEnv.string("LOCAL_DEV_ADMIN_UI_BASE_URL", "", lookup).trim().trimEnd('/')
    if (raw.isBlank()) return null
    val uri = URI(raw)
    require(uri.scheme == "http") { "LOCAL_DEV_ADMIN_UI_BASE_URL must use http in local dev" }
    val host = uri.host?.lowercase().orEmpty()
    require(host == "localhost" || host == "127.0.0.1" || host == "::1") {
        "LOCAL_DEV_ADMIN_UI_BASE_URL must be a loopback host"
    }
    require(uri.rawPath.isNullOrBlank() || uri.rawPath == "/") {
        "LOCAL_DEV_ADMIN_UI_BASE_URL must not include a path"
    }
    require(uri.rawQuery == null && uri.rawFragment == null) {
        "LOCAL_DEV_ADMIN_UI_BASE_URL must not include query or fragment"
    }
    require(uri.port > 0) { "LOCAL_DEV_ADMIN_UI_BASE_URL must include a port" }
    return raw
}
