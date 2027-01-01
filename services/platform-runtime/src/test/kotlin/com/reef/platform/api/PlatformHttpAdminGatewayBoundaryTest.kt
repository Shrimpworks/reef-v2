package com.reef.platform.api

import com.reef.platform.application.admin.AdminIdentityService
import com.reef.platform.application.admin.AdminServiceTokenFamily
import com.reef.platform.application.admin.AdminTrustState
import com.reef.platform.application.admin.GitHubUserIdentity
import com.reef.platform.application.settlement.InMemorySettlementFactStore
import com.reef.platform.domain.Participant
import com.sun.net.httpserver.Headers
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class PlatformHttpAdminGatewayBoundaryTest : PlatformHttpBoundaryTestSupport() {
    @Test
    fun adminGatewayRouteMapIncludesCoreAliasesAndNothingElse() {
        assertEquals(
            AdminGatewayRoute(
                "/reference/instruments",
                "admin",
                setOf(AdminServiceTokenFamily.Admin),
                setOf(AdminIdentityService.RoleOperator, AdminIdentityService.RolePlatformAdmin)
            ),
            adminGatewayRouteFor("/admin/v1/reference/instruments", "POST")
        )
        assertEquals(
            AdminGatewayRoute(
                "/internal/admin/access/users",
                "admin",
                setOf(AdminServiceTokenFamily.Admin),
                setOf(AdminIdentityService.RoleOperator, AdminIdentityService.RolePlatformAdmin)
            ),
            adminGatewayRouteFor("/admin/v1/access/users", "GET")
        )
        assertEquals(
            "/internal/admin/account-risk/controls",
            adminGatewayRouteFor("/admin/v1/risk/account-controls", "POST")?.internalPath
        )
        assertEquals(
            "/internal/boundary/account-risk/controls",
            adminGatewayRouteFor("/admin/v1/risk/account-controls", "GET")?.internalPath
        )
        assertEquals(
            "/internal/admin/settlement/facts",
            adminGatewayRouteFor("/admin/v1/settlement/facts", "POST")?.internalPath
        )
        assertEquals(null, adminGatewayRouteFor("/admin/v1/unknown", "GET"))
        assertEquals(null, adminGatewayRouteFor("/admin/v1/analytics/run-exports", "GET"))
    }

    @Test
    fun adminGitHubOAuthCallbackIssuesSessionCookie() {
        val auth = testAdminAuth()
        val github = FakeAdminGitHubOAuthClient()
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = github
        )
        try {
            val start = get(server.address.port, "/admin/auth/github/start?redirectPath=/admin")
            assertEquals(302, start.status)
            val location = responseHeader(start, "Location")
            assertContains(location, "https://github.test/oauth?")
            val state = location.substringAfter("state=").substringBefore("&")
            assertTrue(state.isNotBlank())

            val callback = get(server.address.port, "/admin/auth/github/callback?code=github-code&state=$state")

            assertEquals(302, callback.status)
            assertEquals("/admin", responseHeader(callback, "Location"))
            val cookie = responseHeader(callback, "Set-Cookie")
            assertTrue(cookie.isNotBlank())
            assertContains(cookie, "reef_admin_session=")
            assertContains(cookie, "HttpOnly")
            assertContains(cookie, "SameSite=Lax")

            val session = get(
                server.address.port,
                "/admin/auth/session",
                headers = mapOf("Cookie" to cookie.substringBefore(";"))
            )
            assertEquals(200, session.status)
            assertContains(session.body, "\"reefUserId\":\"user-gh-12345\"")
            assertContains(session.body, "\"githubLogin\":\"octo\"")
            assertContains(session.body, "\"displayName\":\"Octo User\"")
            assertContains(session.body, "\"trustState\":\"new\"")
            assertContains(session.body, "\"roles\":[\"participant\"]")
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun adminGitHubOAuthCallbackCanRedirectToLocalDevAdminUi() {
        val auth = testAdminAuth()
        val github = FakeAdminGitHubOAuthClient()
        val localUiBase = localDevAdminUiBaseUrl(
            envLookup(
                "REEF_ENV" to "local",
                "LOCAL_DEV_ADMIN_UI_BASE_URL" to "http://localhost:5174"
            )
        )
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = github,
            localDevAdminUiBaseUrl = localUiBase
        )
        try {
            val start = get(server.address.port, "/admin/auth/github/start?redirectPath=/admin")
            val state = responseHeader(start, "Location").substringAfter("state=").substringBefore("&")

            val callback = get(server.address.port, "/admin/auth/github/callback?code=github-code&state=$state")

            assertEquals(302, callback.status)
            assertEquals("http://localhost:5174/admin", responseHeader(callback, "Location"))
            assertContains(responseHeader(callback, "Set-Cookie"), "reef_admin_session=")
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun localDevAdminUiCorsAllowsConfiguredLoopbackOriginOnly() {
        val localUiBase = localDevAdminUiBaseUrl(
            envLookup(
                "REEF_ENV" to "local",
                "LOCAL_DEV_ADMIN_UI_BASE_URL" to "http://localhost:5174"
            )
        )
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            localDevAdminUiBaseUrl = localUiBase
        )
        try {
            val preflight = options(
                server.address.port,
                "/admin/v1/access/roles",
                headers = mapOf(
                    "Origin" to "http://localhost:5174",
                    "Access-Control-Request-Headers" to "content-type"
                )
            )
            assertEquals(204, preflight.status)
            assertEquals("http://localhost:5174", responseHeader(preflight, "Access-Control-Allow-Origin"))
            assertEquals("true", responseHeader(preflight, "Access-Control-Allow-Credentials"))
            assertEquals("content-type", responseHeader(preflight, "Access-Control-Allow-Headers"))

            val authSession = requestWithHeaders(
                "GET",
                server.address.port,
                "/admin/auth/session",
                headers = mapOf("Origin" to "http://localhost:5174")
            )
            assertEquals("http://localhost:5174", responseHeader(authSession, "Access-Control-Allow-Origin"))
            assertEquals("true", responseHeader(authSession, "Access-Control-Allow-Credentials"))

            val deniedOrigin = requestWithHeaders(
                "GET",
                server.address.port,
                "/admin/auth/session",
                headers = mapOf("Origin" to "https://reef.example")
            )
            assertEquals("", responseHeader(deniedOrigin, "Access-Control-Allow-Origin"))
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun localDevAdminUiBaseUrlIsIgnoredOutsideLocalProfile() {
        assertEquals(
            null,
            localDevAdminUiBaseUrl(
                envLookup(
                    "REEF_ENV" to "prod",
                    "LOCAL_DEV_ADMIN_UI_BASE_URL" to "http://localhost:5174"
                )
            )
        )
    }

    @Test
    fun adminGitHubOAuthCallbackReturnsGatewayErrorForExchangeFailure() {
        val auth = testAdminAuth()
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = ThrowingAdminGitHubOAuthClient()
        )
        try {
            val start = get(server.address.port, "/admin/auth/github/start?redirectPath=/admin")
            val state = responseHeader(start, "Location").substringAfter("state=").substringBefore("&")

            val callback = get(server.address.port, "/admin/auth/github/callback?code=github-code&state=$state")

            assertEquals(502, callback.status)
            assertContains(callback.body, "admin auth upstream failed")
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun localDevAdminAuthBypassRequiresFlagAndLocalProfile() {
        assertFalse(localDevAdminAuthBypassEnabled { null })
        assertFalse(
            localDevAdminAuthBypassEnabled(
                envLookup(
                    "LOCAL_DEV_ADMIN_AUTH_BYPASS" to "true",
                    "REEF_ENV" to "prod"
                )
            )
        )
        assertTrue(
            localDevAdminAuthBypassEnabled(
                envLookup(
                    "LOCAL_DEV_ADMIN_AUTH_BYPASS" to "true",
                    "REEF_ENV" to "local"
                )
            )
        )
    }

    @Test
    fun localDevAdminAuthSessionReturnsFakeLoopbackUserWhenEnabled() {
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            localDevAdminAuthBypass = true
        )
        try {
            val response = get(server.address.port, "/admin/auth/session")

            assertEquals(200, response.status)
            assertContains(response.body, "\"reefUserId\":\"admin-cli\"")
            assertContains(response.body, "\"githubLogin\":\"local-dev-admin\"")
            assertContains(response.body, "\"roles\":[\"operator\",\"participant\"]")
            assertContains(response.body, "\"authProvider\":\"local-dev\"")
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun localDevAdminAuthBypassAllowsAdminGatewayWithoutCookie() {
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            localDevAdminAuthBypass = true
        )
        try {
            val response = post(
                server.address.port,
                "/admin/v1/reference/instruments",
                emptyMap(),
                """{"instrumentId":"LOCAL","symbol":"LOCAL"}"""
            )

            assertEquals(200, response.status)
            assertContains(response.body, "\"instrumentId\":\"LOCAL\"")
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun adminGatewayAcceptsSessionCookieAndServiceToken() {
        val auth = testAdminAuth()
        val user = auth.identityService.ensureGitHubUser(GitHubUserIdentity(12345, "octo"))
        grantTrustedPlatformAdmin(auth, user.reefUserId)
        val session = auth.authService.createSession(user.reefUserId)
        val serviceToken = auth.authService.issueServiceToken(
            tokenFamily = AdminServiceTokenFamily.Admin,
            subjectActorId = "ci-admin",
            ttl = null
        )
        val wrongFamilyToken = auth.authService.issueServiceToken(
            tokenFamily = AdminServiceTokenFamily.Ci,
            subjectActorId = "ci-arena",
            ttl = null
        )
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = FakeAdminGitHubOAuthClient()
        )
        try {
            val denied = post(server.address.port, "/admin/v1/risk/account-controls", emptyMap(), "{}")
            val allowedByCookie = post(
                server.address.port,
                "/admin/v1/risk/account-controls",
                headers = mapOf("Cookie" to "reef_admin_session=${session.token}"),
                body = "{}"
            )
            val allowedByServiceToken = post(
                server.address.port,
                "/admin/v1/risk/account-controls",
                headers = mapOf("Authorization" to "Bearer ${serviceToken.token}"),
                body = "{}"
            )
            val deniedByWrongFamily = post(
                server.address.port,
                "/admin/v1/risk/account-controls",
                headers = mapOf("Authorization" to "Bearer ${wrongFamilyToken.token}"),
                body = "{}"
            )

            assertEquals(401, denied.status)
            assertEquals(503, allowedByCookie.status)
            assertContains(allowedByCookie.body, "account risk control store unavailable")
            assertEquals(503, allowedByServiceToken.status)
            assertContains(allowedByServiceToken.body, "account risk control store unavailable")
            assertEquals(401, deniedByWrongFamily.status)
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun adminAccessGatewayListsUsersAndLetsTrustedOperatorAssignReviewerRole() {
        val auth = testAdminAuth()
        val operator = auth.identityService.ensureGitHubUser(GitHubUserIdentity(12345, "octo"))
        val target = auth.identityService.ensureGitHubUser(GitHubUserIdentity(67890, "mona"))
        grantTrustedOperator(auth, operator.reefUserId)
        val session = auth.authService.createSession(operator.reefUserId)
        val headers = mapOf("Cookie" to "reef_admin_session=${session.token}")
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = FakeAdminGitHubOAuthClient()
        )
        try {
            val users = get(server.address.port, "/admin/v1/access/users", headers)
            val roles = get(server.address.port, "/admin/v1/access/roles", headers)
            val assigned = post(
                server.address.port,
                "/admin/v1/access/users/roles",
                headers,
                JsonCodec.writeObject(
                    "reefUserId" to target.reefUserId,
                    "roleId" to AdminIdentityService.RoleReviewer,
                    "reason" to "ready to review submissions"
                )
            )
            val limited = post(
                server.address.port,
                "/admin/v1/access/users/trust-state",
                headers,
                JsonCodec.writeObject(
                    "reefUserId" to target.reefUserId,
                    "trustState" to AdminTrustState.Limited.dbValue,
                    "reason" to "temporary moderation"
                )
            )

            assertEquals(200, users.status)
            assertContains(users.body, "\"reefUserId\":\"${operator.reefUserId}\"")
            assertContains(users.body, "\"githubLogin\":\"mona\"")
            assertContains(users.body, "\"roles\":[")
            assertEquals(200, roles.status)
            assertContains(roles.body, "\"roleId\":\"operator\"")
            assertEquals(200, assigned.status)
            assertContains(assigned.body, "\"roleId\":\"reviewer\"")
            assertEquals(200, limited.status)
            assertContains(limited.body, "\"trustState\":\"limited\"")
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun adminAccessGatewayLeavesPrivilegedRoleChangesToPlatformAdmins() {
        val auth = testAdminAuth()
        val operator = auth.identityService.ensureGitHubUser(GitHubUserIdentity(20001, "operator"))
        val platformAdmin = auth.identityService.ensureGitHubUser(GitHubUserIdentity(20002, "platform-admin"))
        val target = auth.identityService.ensureGitHubUser(GitHubUserIdentity(20003, "target-user"))
        grantTrustedOperator(auth, operator.reefUserId)
        grantTrustedPlatformAdmin(auth, platformAdmin.reefUserId)
        val operatorHeaders = mapOf("Cookie" to "reef_admin_session=${auth.authService.createSession(operator.reefUserId).token}")
        val platformHeaders = mapOf(
            "Cookie" to "reef_admin_session=${auth.authService.createSession(platformAdmin.reefUserId).token}"
        )
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = FakeAdminGitHubOAuthClient()
        )
        try {
            val body = JsonCodec.writeObject(
                "reefUserId" to target.reefUserId,
                "roleId" to AdminIdentityService.RoleOperator,
                "reason" to "promote to operator"
            )
            val denied = post(server.address.port, "/admin/v1/access/users/roles", operatorHeaders, body)
            val allowed = post(server.address.port, "/admin/v1/access/users/roles", platformHeaders, body)
            val banned = post(
                server.address.port,
                "/admin/v1/access/users/trust-state",
                platformHeaders,
                JsonCodec.writeObject(
                    "reefUserId" to target.reefUserId,
                    "trustState" to AdminTrustState.Banned.dbValue,
                    "reason" to "account compromise"
                )
            )

            assertEquals(400, denied.status)
            assertContains(denied.body, "trusted platform-admin role required")
            assertEquals(200, allowed.status)
            assertContains(allowed.body, "\"roleId\":\"operator\"")
            assertEquals(200, banned.status)
            assertContains(banned.body, "\"trustState\":\"banned\"")
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun adminGatewayReferenceAndAuthSetupBypassesLegacyMutationRouteGate() {
        val auth = testAdminAuth()
        val serviceToken = auth.authService.issueServiceToken(
            tokenFamily = AdminServiceTokenFamily.Admin,
            subjectActorId = "setup-admin",
            ttl = null
        )
        val headers = mapOf("Authorization" to "Bearer ${serviceToken.token}")
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = FakeAdminGitHubOAuthClient(),
            legacyMutationRoutesEnabled = false
        )
        try {
            val legacyReference = post(
                port = server.address.port,
                path = "/reference/instruments",
                headers = mapOf("X-Reef-Internal-Route" to "true"),
                body = """{"instrumentId":"MSFT","symbol":"MSFT"}"""
            )
            val instrument = post(
                server.address.port,
                "/admin/v1/reference/instruments",
                headers,
                """{"instrumentId":"MSFT","symbol":"MSFT","assetClass":"US_EQ","currency":"USD"}"""
            )
            val participant = post(
                server.address.port,
                "/admin/v1/reference/participants",
                headers,
                """{"participantId":"participant-gateway","name":"Gateway Participant"}"""
            )
            val account = post(
                server.address.port,
                "/admin/v1/reference/accounts",
                headers,
                """{"accountId":"account-gateway","participantId":"participant-gateway","accountType":"HOUSE"}"""
            )
            val role = post(
                server.address.port,
                "/admin/v1/auth/roles",
                headers,
                """{"roleId":"gateway_trader","permissions":"order.submit"}"""
            )
            val actorRole = post(
                server.address.port,
                "/admin/v1/auth/actor-roles",
                headers,
                """{"actorId":"gateway-user","roleId":"gateway_trader"}"""
            )
            val instruments = get(server.address.port, "/admin/v1/reference/instruments", headers)
            val actorRoles = get(server.address.port, "/admin/v1/auth/actor-roles?actorId=gateway-user", headers)

            assertEquals(403, legacyReference.status)
            assertEquals(200, instrument.status)
            assertEquals(200, participant.status)
            assertEquals(200, account.status)
            assertEquals(200, role.status)
            assertEquals(200, actorRole.status)
            assertContains(instruments.body, "\"instrumentId\":\"MSFT\"")
            assertContains(actorRoles.body, "\"actorId\":\"gateway-user\"")
            assertContains(actorRoles.body, "\"roleId\":\"gateway_trader\"")
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun adminGatewayStaticFallbackTokenBindsActorFromConfig() {
        val route = adminGatewayRouteFor("/admin/v1/reference/instruments", "POST")
            ?: error("expected reference-data admin gateway route")
        val auth = AdminSessionAuth(
            adminAuthService = null,
            adminIdentityService = null,
            adminGitHubOAuthClient = null,
            adminSessionCookieName = "reef_admin_session",
            adminSessionCookieSecure = true,
            localDevAdminAuthBypass = false,
            internalHttpExposureMode = InternalHttpExposureMode.LocalOnly,
            envLookup = mapOf(
                "ADMIN_API_TOKEN" to "admin-token",
                "ADMIN_ACTOR_ID" to "setup-admin"
            )::get
        )
        val headers = Headers().apply {
            add("Authorization", "Bearer admin-token")
            add("X-Reef-Actor-Id", "admin-cli")
            add("X-Correlation-Id", "corr-static-token")
        }

        val principal = auth.authorizeGateway(
            PlatformHotPathRequest(
                method = "POST",
                path = "/admin/v1/reference/instruments",
                query = null,
                headers = headers,
                remoteAddress = "203.0.113.10",
                body = "{}"
            ),
            route
        )

        assertEquals("setup-admin", principal?.actorId)
        assertEquals("corr-static-token", principal?.correlationId)
    }

    @Test
    fun adminGatewaySensitiveSessionRoutesRequireTrustedRouteRole() {
        val auth = testAdminAuth()
        val user = auth.identityService.ensureGitHubUser(GitHubUserIdentity(12345, "octo"))
        val session = auth.authService.createSession(user.reefUserId)
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = FakeAdminGitHubOAuthClient(),
            settlementFactStore = InMemorySettlementFactStore()
        )
        try {
            val headers = mapOf("Cookie" to "reef_admin_session=${session.token}")
            val accountRisk = post(server.address.port, "/admin/v1/risk/account-controls", headers, "{}")
            val priceCollar = post(server.address.port, "/admin/v1/risk/price-collars", headers, "{}")
            val circuitBreaker = post(server.address.port, "/admin/v1/risk/circuit-breakers", headers, "{}")
            val settlementFacts = post(
                server.address.port,
                "/admin/v1/settlement/facts",
                headers,
                p2SettlementFactsBody("p2-denied-admin-gateway")
            )
            val settlementMaterialize = post(
                server.address.port,
                "/admin/v1/settlement/obligations/materialize",
                headers,
                """{"scenarioRunId":"p2-denied-admin-gateway"}"""
            )
            listOf(accountRisk, priceCollar, circuitBreaker, settlementFacts, settlementMaterialize).forEach { response ->
                assertEquals(403, response.status, response.body)
                assertContains(response.body, "trusted admin identity is required")
            }

            auth.identityService.updateTrustState("admin-cli", user.reefUserId, AdminTrustState.Trusted)
            val trustedWithoutRole = post(server.address.port, "/admin/v1/risk/account-controls", headers, "{}")
            assertEquals(403, trustedWithoutRole.status, trustedWithoutRole.body)
            assertContains(trustedWithoutRole.body, "admin role required")
        } finally {
            server.stop(0)
        }
    }

    /** Anybody with a GitHub account can sign in. What they may do depends on their role. */
    @Test
    fun setupThroughASessionNeedsTheRightRole() {
        val reference = mapOf(
            "/admin/v1/reference/instruments" to """{"instrumentId":"MSFT","symbol":"MSFT","assetClass":"US_EQ","currency":"USD"}""",
            "/admin/v1/reference/participants" to """{"participantId":"participant-new","name":"New"}""",
            "/admin/v1/reference/accounts" to """{"accountId":"account-new","participantId":"participant-new","accountType":"HOUSE"}"""
        )
        val rights = mapOf(
            "/admin/v1/auth/roles" to """{"roleId":"new_role","permissions":"order.submit"}""",
            "/admin/v1/auth/actor-roles" to """{"actorId":"somebody","roleId":"new_role"}"""
        )
        val auth = testAdminAuth()
        fun session(id: Long, name: String, prepare: (String) -> Unit): Map<String, String> {
            val user = auth.identityService.ensureGitHubUser(GitHubUserIdentity(id, name))
            prepare(user.reefUserId)
            return mapOf("Cookie" to "reef_admin_session=${auth.authService.createSession(user.reefUserId).token}")
        }
        val stranger = session(1, "stranger") {}
        val trusted = session(2, "trusted") { auth.identityService.updateTrustState("admin-cli", it, AdminTrustState.Trusted) }
        val operator = session(3, "operator") { grantTrustedOperator(auth, it) }
        val platformAdmin = session(4, "platform-admin") { grantTrustedPlatformAdmin(auth, it) }
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = FakeAdminGitHubOAuthClient()
        )
        try {
            fun expect(status: Int, who: Map<String, String>, routes: Map<String, String>) = routes.forEach { (path, body) ->
                assertEquals(status, post(server.address.port, path, who, body).status, "POST $path")
                assertEquals(status, get(server.address.port, path, who).status, "GET $path")
            }
            expect(403, stranger, reference + rights)
            expect(403, trusted, reference + rights)
            expect(200, operator, reference)
            expect(403, operator, rights)
            expect(200, platformAdmin, reference + rights)
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun rebuildingTheViewsIsForOperatorsOnly() {
        val rebuilds = listOf("/admin/v1/projections/order-lifecycle/rebuild", "/admin/v1/projections/market-data/rebuild")
        val auth = testAdminAuth()
        val stranger = auth.identityService.ensureGitHubUser(GitHubUserIdentity(1, "stranger"))
        val session = auth.authService.createSession(stranger.reefUserId)
        val token = auth.authService.issueServiceToken(AdminServiceTokenFamily.Admin, "setup-admin", ttl = null)
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = FakeAdminGitHubOAuthClient()
        )
        try {
            val port = server.address.port
            rebuilds.forEach { path ->
                assertEquals(401, post(port, path, emptyMap(), "").status, path)
                assertEquals(403, post(port, path, mapOf("Cookie" to "reef_admin_session=${session.token}"), "").status, path)
                assertEquals(404, get(port, path, mapOf("Authorization" to "Bearer ${token.token}")).status, path)
                val done = post(port, path, mapOf("Authorization" to "Bearer ${token.token}"), "")
                assertEquals(200, done.status, done.body)
            }
            val market = post(
                port,
                "${rebuilds.last()}?projectionName=mine&sourceProjectionName=theirs",
                mapOf("Authorization" to "Bearer ${token.token}"),
                ""
            )
            assertContains(market.body, "\"projectionName\":\"mine\",\"sourceProjectionName\":\"theirs\"")

            // Any client could start these before.
            val client = mapOf("X-Client-Id" to "client-1", "Idempotency-Key" to "idem-rebuild")
            listOf("/api/v1/orders/lifecycle-state", "/api/v1/market-data/snapshots").forEach { path ->
                assertEquals(404, post(port, path, client, "").status, path)
            }
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun adminGatewayUnknownBearerTokenReturnsCleanUnauthorizedWhenAdminAuthEnabled() {
        val auth = testAdminAuth()
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = FakeAdminGitHubOAuthClient()
        )
        try {
            val response = get(
                server.address.port,
                "/admin/v1/reference/instruments",
                headers = mapOf("Authorization" to "Bearer static-fallback-token")
            )

            assertEquals(401, response.status)
            assertContains(response.body, "unauthorized")
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun adminGatewaySettlementFactsAliasAppendsFacts() {
        val auth = testAdminAuth()
        val serviceToken = auth.authService.issueServiceToken(
            tokenFamily = AdminServiceTokenFamily.Admin,
            subjectActorId = "settlement-admin",
            ttl = null
        )
        val settlementStore = InMemorySettlementFactStore()
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            settlementFactStore = settlementStore
        )
        try {
            val denied = post(
                server.address.port,
                "/admin/v1/settlement/facts",
                emptyMap(),
                p2SettlementFactsBody("p2-admin-gateway")
            )
            val posted = post(
                server.address.port,
                "/admin/v1/settlement/facts",
                headers = mapOf("Authorization" to "Bearer ${serviceToken.token}"),
                body = p2SettlementFactsBody("p2-admin-gateway")
            )
            val fetched = apiGet(server.address.port, "/api/v1/settlement/facts/p2-admin-gateway")

            assertEquals(401, denied.status)
            assertEquals(200, posted.status)
            assertContains(posted.body, "\"status\":\"ok\"")
            assertEquals(200, fetched.status)
            assertContains(fetched.body, "\"settlementObligationId\":\"obl-1\"")
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun adminGatewayRiskAccountControlsGetReturnsCurrentState() {
        val auth = testAdminAuth()
        val user = auth.identityService.ensureGitHubUser(GitHubUserIdentity(12345, "octo"))
        grantTrustedPlatformAdmin(auth, user.reefUserId)
        val session = auth.authService.createSession(user.reefUserId)
        val accountRiskStore = RecordingAccountRiskStore()
        accountRiskStore.upsertControl(
            scopeType = "ACCOUNT",
            scopeId = "account-1",
            decision = AccountRiskDecision.REJECT,
            reason = "operator disabled",
            maxQuantityUnits = "",
            maxNotional = "",
            currency = "USD"
        )
        val server = testServerWithGateway(
            gateway = StaticAcceptedEngineGateway(),
            accountRiskCheck = accountRiskStore,
            adminAuthService = auth.authService,
            adminIdentityService = auth.identityService,
            adminGitHubOAuthClient = FakeAdminGitHubOAuthClient()
        )
        try {
            val response = get(
                server.address.port,
                "/admin/v1/risk/account-controls",
                headers = mapOf("Cookie" to "reef_admin_session=${session.token}")
            )

            assertEquals(200, response.status)
            assertContains(response.body, "\"scopeId\":\"account-1\"")
            assertContains(response.body, "\"decision\":\"REJECT\"")
        } finally {
            server.stop(0)
        }
    }
}
