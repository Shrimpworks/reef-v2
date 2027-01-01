package com.reef.platform.api

import com.reef.platform.application.admin.AdminAuthService
import com.reef.platform.application.admin.AdminGitHubOAuthClient
import com.reef.platform.application.admin.AdminIdentityService
import com.reef.platform.application.admin.AdminServiceTokenFamily
import com.reef.platform.application.settlement.DefaultPostTradePolicyVersion
import com.reef.platform.application.settlement.DefaultPostTradeProfileId
import com.reef.platform.application.settlement.PostTradeProfileResolver
import com.reef.platform.application.settlement.SettlementFactStore
import com.reef.platform.application.settlement.TradeSettlementObligationMaterializer
import com.reef.platform.infrastructure.config.RuntimeEnv
import com.reef.platform.infrastructure.diagnostics.HotPathMetrics
import com.reef.platform.infrastructure.persistence.ProjectionLag
import com.reef.platform.infrastructure.persistence.ProjectionStage
import com.reef.platform.infrastructure.persistence.RuntimeDataSources
import com.sun.net.httpserver.Headers
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.io.ByteArrayOutputStream
import java.net.InetSocketAddress
import java.security.MessageDigest
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

private class StreamHealthSampling(val startedAtMs: Long) {
    val result = CompletableFuture<StreamCommandHealthSnapshot>()
}

private data class CachedStreamCommandHealthSnapshot(
    val sampledAtMs: Long,
    val snapshot: StreamCommandHealthSnapshot
)

private data class CachedStreamCommandDrainBackpressureSnapshot(
    val sampledAtMs: Long,
    val snapshot: StreamCommandDrainBackpressureSnapshot
)

internal data class AdminGatewayRoute(
    val internalPath: String,
    val fallbackTokenFamily: String,
    val serviceTokenFamilies: Set<AdminServiceTokenFamily>,
    val sessionRoles: Set<String> = emptySet()
)

private val adminGatewayPlatformAdminRoles = setOf(AdminIdentityService.RolePlatformAdmin)
private val adminGatewayOperatorRoles = setOf(
    AdminIdentityService.RoleOperator,
    AdminIdentityService.RolePlatformAdmin
)

internal fun adminGatewayRouteFor(path: String, method: String = "POST"): AdminGatewayRoute? {
    return when (path) {
    "/admin/v1/reference/instruments" -> if (method in setOf("GET", "POST")) {
        AdminGatewayRoute("/reference/instruments", "admin", setOf(AdminServiceTokenFamily.Admin))
    } else {
        null
    }
    "/admin/v1/reference/participants" -> if (method in setOf("GET", "POST")) {
        AdminGatewayRoute("/reference/participants", "admin", setOf(AdminServiceTokenFamily.Admin))
    } else {
        null
    }
    "/admin/v1/reference/accounts" -> if (method in setOf("GET", "POST")) {
        AdminGatewayRoute("/reference/accounts", "admin", setOf(AdminServiceTokenFamily.Admin))
    } else {
        null
    }
    "/admin/v1/auth/roles" -> if (method in setOf("GET", "POST")) {
        AdminGatewayRoute("/auth/roles", "admin", setOf(AdminServiceTokenFamily.Admin))
    } else {
        null
    }
    "/admin/v1/auth/actor-roles" -> if (method in setOf("GET", "POST")) {
        AdminGatewayRoute("/auth/actor-roles", "admin", setOf(AdminServiceTokenFamily.Admin))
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
    "/admin/v1/settlement/facts" -> AdminGatewayRoute(
        "/internal/admin/settlement/facts",
        "admin",
        setOf(AdminServiceTokenFamily.Admin),
        adminGatewayPlatformAdminRoles
    )
    "/admin/v1/settlement/repairs/cash" -> AdminGatewayRoute(
        "/internal/admin/settlement/repairs/cash",
        "admin",
        setOf(AdminServiceTokenFamily.Admin),
        adminGatewayPlatformAdminRoles
    )
    "/admin/v1/settlement/repairs/security" -> AdminGatewayRoute(
        "/internal/admin/settlement/repairs/security",
        "admin",
        setOf(AdminServiceTokenFamily.Admin),
        adminGatewayPlatformAdminRoles
    )
    "/admin/v1/settlement/force-settle" -> AdminGatewayRoute(
        "/internal/admin/settlement/force-settle",
        "admin",
        setOf(AdminServiceTokenFamily.Admin),
        adminGatewayPlatformAdminRoles
    )
    "/admin/v1/settlement/reverse-ledger-entry" -> AdminGatewayRoute(
        "/internal/admin/settlement/reverse-ledger-entry",
        "admin",
        setOf(AdminServiceTokenFamily.Admin),
        adminGatewayPlatformAdminRoles
    )
    "/admin/v1/settlement/obligations/materialize" -> AdminGatewayRoute(
        "/internal/admin/settlement/obligations/materialize",
        "admin",
        setOf(AdminServiceTokenFamily.Admin),
        adminGatewayPlatformAdminRoles
    )
    else -> null
    }
}

private data class PreparedApiV1Mutation(
    val route: String,
    val clientId: String,
    val participantId: String,
    val idempotencyKey: String,
    val correlationId: String,
    val body: String,
    val parsedBody: JsonDocument
)

private sealed class PreparedApiV1MutationResult {
    data class Prepared(val request: PreparedApiV1Mutation) : PreparedApiV1MutationResult()
    data class Rejected(val response: PlatformHotPathResponse) : PreparedApiV1MutationResult()
}

// AdminRequestPrincipal, InternalHttpExposureMode, and admin session/cookie/OAuth
// handling live in AdminSessionAuth.kt (see adminSessionAuth field below).
private val localDeploymentProfiles = setOf("", "local", "dev", "development", "test", "ci")



internal val apiV1OrderMutationRoutes = setOf(
    "/api/v1/orders/submit",
    "/api/v1/orders/modify",
    "/api/v1/orders/cancel"
)

private fun streamCommandPublicationMarker(
    store: StreamCommandIntakeStore?,
    mode: String,
    runtimeRole: PlatformRuntimeRole
): StreamCommandPublicationMarker? {
    val marker = store ?: return null
    return when (mode.trim().lowercase()) {
        "async" -> if (runtimeRole == PlatformRuntimeRole.Api) AsyncStreamCommandPublicationMarker(marker) else marker
        "worker", "defer-to-worker", "worker-only" -> if (runtimeRole == PlatformRuntimeRole.Api) null else marker
        "none", "disabled" -> null
        else -> marker
    }
}

class PlatformHttpServer(
    private val port: Int = RuntimeEnv.int("PLATFORM_RUNTIME_PORT", 8080),
    private val runtimeRole: PlatformRuntimeRole = PlatformRuntimeRole.fromEnv(),
    private val api: PlatformApi = PlatformApi(),
    private val boundary: ExternalApiBoundary,
    private val abuseProtectionHook: AbuseProtectionHook = AllowAllAbuseProtectionHook(),
    private val accountRiskCheck: AccountRiskCheck = AllowAllAccountRiskCheck(),
    private val accountRiskControlStore: AccountRiskControlStore? = accountRiskCheck as? AccountRiskControlStore,
    private val accountRiskDecisionLog: AccountRiskDecisionLog? = accountRiskCheck as? AccountRiskDecisionLog,
    private val commandCircuitBreakerCheck: CommandCircuitBreakerCheck = AllowAllCommandCircuitBreakerCheck(),
    private val commandCircuitBreakerStore: CommandCircuitBreakerStore? = commandCircuitBreakerCheck as? CommandCircuitBreakerStore,
    private val instrumentPriceCollarCheck: InstrumentPriceCollarCheck = AllowAllInstrumentPriceCollarCheck(),
    private val instrumentPriceCollarStore: InstrumentPriceCollarStore? = instrumentPriceCollarCheck as? InstrumentPriceCollarStore,
    private val adminAuthService: AdminAuthService? = null,
    private val adminIdentityService: AdminIdentityService? = null,
    private val adminGitHubOAuthClient: AdminGitHubOAuthClient? = null,
    private val settlementFactStore: SettlementFactStore? = null,
    private val settlementObligationMaterializer: TradeSettlementObligationMaterializer? = null,
    private val defaultPostTradeProfileId: String =
        RuntimeEnv.string("POST_TRADE_PROFILE", DefaultPostTradeProfileId).trim().ifBlank { DefaultPostTradeProfileId },
    private val defaultPostTradePolicyVersion: Int =
        RuntimeEnv.int("POST_TRADE_POLICY_VERSION", DefaultPostTradePolicyVersion, min = 1),
    private val postTradeProfileResolver: PostTradeProfileResolver =
        PostTradeProfileResolver.envOnly(defaultPostTradeProfileId, defaultPostTradePolicyVersion),
    private val scenarioRunPostTradeProfileLookup: (String) -> String? = { null },
    private val venueSessionPostTradeProfileLookup: (String) -> String? = { null },
    private val boundaryRejectionLog: BoundaryRejectionLog = NoopBoundaryRejectionLog(),
    private val idempotencyStore: IdempotencyStore,
    private val idempotencyRetentionPolicy: IdempotencyRetentionPolicy,
    private val commandCaptureStore: CommandCaptureStore = NoopCommandCaptureStore(),
    private val commandStatusLookup: CommandStatusLookup? = commandCaptureStore as? CommandStatusLookup,
    private val streamCommandIntakeStore: StreamCommandIntakeStore? = null,
    private val streamCommandPublisher: StreamCommandPublisher? = null,
    private val streamCommandHealthCheck: StreamCommandHealthCheck? = streamCommandPublisher as? StreamCommandHealthCheck,
    private val streamCommandConfig: StreamCommandConfig = StreamCommandConfig(),
    private val streamCommandMarkPublishedMode: String = RuntimeEnv.string("STREAM_ACK_MARK_PUBLISHED_MODE", "sync"),
    private val streamCommandMaxStorageUtilization: Double =
        RuntimeEnv.string("STREAM_ACK_MAX_STORAGE_UTILIZATION", "0.95").toDoubleOrNull()?.coerceIn(0.0, 1.0) ?: 0.95,
    private val streamCommandBackpressureSampleMs: Long =
        RuntimeEnv.long("STREAM_ACK_BACKPRESSURE_SAMPLE_MS", 100L, min = 0L),
    private val streamCommandMaxWorkerStreamLag: Long =
        RuntimeEnv.long("STREAM_ACK_MAX_WORKER_STREAM_LAG", 0L, min = 0L),
    private val streamCommandMaxProjectorLag: Long =
        RuntimeEnv.long("STREAM_ACK_MAX_PROJECTOR_LAG", 0L, min = 0L),
    private val streamCommandDrainBackpressurePolicy: StreamCommandDrainBackpressurePolicy =
        StreamCommandDrainBackpressurePolicy.fromConfig(
            RuntimeEnv.string(
                "STREAM_ACK_DRAIN_BACKPRESSURE_POLICY",
                StreamCommandDrainBackpressurePolicy.ControlRoomFresh.configValue
            )
        ),
    private val streamCommandDrainBackpressureSampleMs: Long =
        RuntimeEnv.long("STREAM_ACK_DRAIN_BACKPRESSURE_SAMPLE_MS", 500L, min = 0L),
    private val streamCommandBackpressureWorkerDurables: String =
        RuntimeEnv.string("STREAM_ACK_BACKPRESSURE_WORKER_DURABLES", ""),
    private val streamCommandBackpressureWorkerCount: Int =
        RuntimeEnv.int(
            "STREAM_ACK_BACKPRESSURE_WORKER_COUNT",
            RuntimeEnv.int("STREAM_ACK_MARK_PUBLISHED_WORKERS", 1, min = 1),
            min = 1
        ),
    private val streamCommandBackpressureWorkerPrefixRoot: String =
        RuntimeEnv.string("STREAM_ACK_BACKPRESSURE_WORKER_PREFIX_ROOT", "reef-stream-worker-w"),
    private val streamCommandPublishResponseTimeoutMs: Long =
        RuntimeEnv.long(
            "STREAM_ACK_PUBLISH_RESPONSE_TIMEOUT_MS",
            RuntimeEnv.long("STREAM_ACK_PUBLISH_ACK_TIMEOUT_MS", 2_000L, min = 1L),
            min = 1L
        ),
    private val streamCommandWorkerEnabled: Boolean = RuntimeEnv.bool("STREAM_ACK_WORKER_ENABLED", false),
    private val streamCommandWorkerPartitions: String = RuntimeEnv.string("STREAM_ACK_WORKER_PARTITIONS", "0"),
    private val streamCommandWorkerBatchSize: Int = RuntimeEnv.int("STREAM_ACK_WORKER_BATCH_SIZE", 100, min = 1),
    private val streamCommandWorkerPollMs: Long = RuntimeEnv.long("STREAM_ACK_WORKER_POLL_MS", 25L, min = 1L),
    private val streamCommandWorkerFetchTimeoutMs: Long = RuntimeEnv.long("STREAM_ACK_WORKER_FETCH_TIMEOUT_MS", 200L, min = 1L),
    private val streamCommandWorkerDedicatedRuntimePoolEnabled: Boolean =
        RuntimeEnv.bool("STREAM_ACK_WORKER_DEDICATED_RUNTIME_POOL_ENABLED", false),
    private val streamAckProjectorEnabled: Boolean = RuntimeEnv.bool("STREAM_ACK_PROJECTOR_ENABLED", true),
    private val streamAckProjectionName: String = RuntimeEnv.string("STREAM_ACK_PROJECTION_NAME", "runtime-normalized-submit"),
    private val streamAckProjectionSource: CanonicalProjectionSource =
        CanonicalProjectionSource.fromConfig(RuntimeEnv.string("STREAM_ACK_PROJECTION_SOURCE", CanonicalProjectionSource.CanonicalSubmit.configValue)),
    private val streamAckProjectionEventStream: String = RuntimeEnv.string("STREAM_ACK_PROJECTION_EVENT_STREAM", ""),
    private val streamAckProjectionStage: ProjectionStage =
        ProjectionStage.fromConfig(RuntimeEnv.string("STREAM_ACK_PROJECTION_STAGE", ProjectionStage.Full.configValue)),
    private val streamAckProjectorPartitions: String = RuntimeEnv.string("STREAM_ACK_PROJECTOR_PARTITIONS", "all"),
    private val streamAckProjectorBatchSize: Int = RuntimeEnv.int("STREAM_ACK_PROJECTOR_BATCH_SIZE", 250, min = 1),
    private val streamAckProjectorPollMs: Long = RuntimeEnv.long("STREAM_ACK_PROJECTOR_POLL_MS", 50L, min = 1L),
    private val venueEventMaterializerEnabled: Boolean = RuntimeEnv.bool("VENUE_EVENT_MATERIALIZER_ENABLED", false),
    private val venueEventMaterializerBatchSize: Int = RuntimeEnv.int("VENUE_EVENT_MATERIALIZER_BATCH_SIZE", 100, min = 1),
    private val venueEventMaterializerPollMs: Long = RuntimeEnv.long("VENUE_EVENT_MATERIALIZER_POLL_MS", 25L, min = 1L),
    private val venueEventMaterializerFetchTimeoutMs: Long =
        RuntimeEnv.long("VENUE_EVENT_MATERIALIZER_FETCH_TIMEOUT_MS", 200L, min = 1L),
    private val marketDataProjectorEnabled: Boolean = RuntimeEnv.bool("MARKET_DATA_PROJECTOR_ENABLED", false),
    private val marketDataProjectorProjectionName: String =
        RuntimeEnv.string("MARKET_DATA_PROJECTOR_PROJECTION_NAME", "market-data-top-of-book"),
    private val marketDataProjectorSourceProjectionName: String =
        RuntimeEnv.string("MARKET_DATA_PROJECTOR_SOURCE_PROJECTION_NAME", "runtime-normalized-venue-outcomes"),
    private val marketDataProjectorPollMs: Long =
        RuntimeEnv.long("MARKET_DATA_PROJECTOR_POLL_MS", 250L, min = 1L),
    private val marketDataProjectorBatchSize: Int =
        RuntimeEnv.int("MARKET_DATA_PROJECTOR_BATCH_SIZE", 500, min = 1),
    private val orderLifecycleProjectorEnabled: Boolean = RuntimeEnv.bool("ORDER_LIFECYCLE_PROJECTOR_ENABLED", false),
    private val downstreamProjectionInstrumentationEnabled: Boolean =
        RuntimeEnv.bool("PROJECTION_DOWNSTREAM_INSTRUMENTATION_ENABLED", false),
    private val orderLifecycleProjectorPollMs: Long =
        RuntimeEnv.long("ORDER_LIFECYCLE_PROJECTOR_POLL_MS", 250L, min = 1L),
    private val orderLifecycleProjectorBatchSize: Int =
        RuntimeEnv.int("ORDER_LIFECYCLE_PROJECTOR_BATCH_SIZE", 500, min = 1),
    private val orderLifecycleProjectorWorkers: Int =
        RuntimeEnv.int("ORDER_LIFECYCLE_PROJECTOR_WORKERS", 1, min = 1),
    private val commandProcessingMode: CommandProcessingMode = CommandProcessingMode.SyncResult,
    private val legacyMutationRoutesEnabled: Boolean = RuntimeEnv.bool("PLATFORM_LEGACY_MUTATION_ROUTES_ENABLED", false),
    private val localDevAdminAuthBypass: Boolean = localDevAdminAuthBypassEnabled(),
    private val internalHttpExposureMode: InternalHttpExposureMode = InternalHttpExposureMode.fromEnv(),
    private val localDevAdminUiBaseUrl: String? = localDevAdminUiBaseUrl()
) {
    companion object {
        private val streamPublishTimeoutExecutor = ScheduledThreadPoolExecutor(1) { runnable ->
            Thread(runnable, "reef-stream-publish-timeout").apply { isDaemon = true }
        }.apply {
            removeOnCancelPolicy = true
        }
        private val streamHealthExecutor = Executors.newCachedThreadPool { runnable ->
            Thread(runnable, "reef-stream-health").apply { isDaemon = true }
        }
        private const val STREAM_HEALTH_GRACE_MS = 1_000L
        private const val STREAM_HEALTH_PATIENCE_MS = 2_000L
        private val streamPublishFailureLogCount = AtomicLong(0L)
        private val streamPublishFailureLastLogMs = AtomicLong(0L)
    }

    private val maxRequestBodyBytes: Int =
        RuntimeEnv.int("PLATFORM_HTTP_MAX_REQUEST_BYTES", 1024 * 1024, min = 1024)
    private val adminSessionCookieName: String =
        RuntimeEnv.string("ADMIN_SESSION_COOKIE_NAME", "reef_admin_session").trim().ifBlank { "reef_admin_session" }
    private val adminSessionCookieSecure: Boolean = RuntimeEnv.bool("ADMIN_SESSION_COOKIE_SECURE", true)
    private val adminSessionAuth = AdminSessionAuth(
        adminAuthService = adminAuthService,
        adminIdentityService = adminIdentityService,
        adminGitHubOAuthClient = adminGitHubOAuthClient,
        adminSessionCookieName = adminSessionCookieName,
        adminSessionCookieSecure = adminSessionCookieSecure,
        localDevAdminAuthBypass = localDevAdminAuthBypass,
        internalHttpExposureMode = internalHttpExposureMode,
        localDevAdminUiBaseUrl = localDevAdminUiBaseUrl
    )

    private val settlementAdminGateway = SettlementAdminGateway(
        settlementFactStore = settlementFactStore,
        settlementObligationMaterializer = settlementObligationMaterializer,
        postTradeProfileResolver = postTradeProfileResolver,
        scenarioRunPostTradeProfileLookup = scenarioRunPostTradeProfileLookup,
        venueSessionPostTradeProfileLookup = venueSessionPostTradeProfileLookup,
        adminSessionAuth = adminSessionAuth
    )
    private val adminAccessGateway = AdminAccessGateway(
        adminIdentityService = adminIdentityService,
        adminSessionAuth = adminSessionAuth
    )
    private val riskGuardrailGateway = RiskGuardrailGateway(
        api = api,
        accountRiskControlStore = accountRiskControlStore,
        accountRiskDecisionLog = accountRiskDecisionLog,
        commandCircuitBreakerStore = commandCircuitBreakerStore,
        instrumentPriceCollarStore = instrumentPriceCollarStore,
        adminSessionAuth = adminSessionAuth
    )
    @Volatile
    private var streamBackpressureSnapshot: CachedStreamCommandHealthSnapshot? = null
    private val streamHealthSampling = AtomicReference<StreamHealthSampling?>()
    @Volatile
    private var streamDrainBackpressureSnapshot: CachedStreamCommandDrainBackpressureSnapshot? = null
    private val streamDrainBackpressureSamplerStarted = AtomicBoolean(false)
    private val streamCommandPublicationMarker: StreamCommandPublicationMarker? =
        streamCommandPublicationMarker(streamCommandIntakeStore, streamCommandMarkPublishedMode, runtimeRole)
    init {
        (commandCaptureStore as? CapturedCommandPayloadLookup)?.let { source ->
            api.bindCapturedCommandPayloadLookup(source::capturedCommandPayloadJson)
        }
    }

    private val runtimeLoopStarter = RuntimeLoopStarter(
        api = api,
        runtimeRole = runtimeRole,
        commandProcessingMode = commandProcessingMode,
        streamCommandConfig = streamCommandConfig,
        streamCommandIntakeStore = streamCommandIntakeStore,
        streamCommandWorkerBatchSize = streamCommandWorkerBatchSize,
        streamCommandWorkerPollMs = streamCommandWorkerPollMs,
        streamCommandWorkerFetchTimeoutMs = streamCommandWorkerFetchTimeoutMs,
        streamCommandWorkerDedicatedRuntimePoolEnabled = streamCommandWorkerDedicatedRuntimePoolEnabled,
        streamCommandWorkerPartitions = streamCommandWorkerPartitions,
        streamAckProjectorPartitions = streamAckProjectorPartitions,
        streamAckProjectionName = streamAckProjectionName,
        streamAckProjectionSource = streamAckProjectionSource,
        streamAckProjectionEventStream = streamAckProjectionEventStream,
        streamAckProjectionStage = streamAckProjectionStage,
        streamAckProjectorBatchSize = streamAckProjectorBatchSize,
        streamAckProjectorPollMs = streamAckProjectorPollMs,
        marketDataProjectorEnabled = marketDataProjectorEnabled,
        marketDataProjectorProjectionName = marketDataProjectorProjectionName,
        marketDataProjectorSourceProjectionName = marketDataProjectorSourceProjectionName,
        marketDataProjectorPollMs = marketDataProjectorPollMs,
        marketDataProjectorBatchSize = marketDataProjectorBatchSize,
        orderLifecycleProjectorEnabled = orderLifecycleProjectorEnabled,
        orderLifecycleProjectorPollMs = orderLifecycleProjectorPollMs,
        orderLifecycleProjectorBatchSize = orderLifecycleProjectorBatchSize,
        orderLifecycleProjectorWorkers = orderLifecycleProjectorWorkers,
        venueEventMaterializerEnabled = venueEventMaterializerEnabled,
        venueEventMaterializerBatchSize = venueEventMaterializerBatchSize,
        venueEventMaterializerPollMs = venueEventMaterializerPollMs,
        venueEventMaterializerFetchTimeoutMs = venueEventMaterializerFetchTimeoutMs
    )
    private val diagnosticsGateway = DiagnosticsGateway(
        runtimeRole = runtimeRole,
        commandProcessingMode = commandProcessingMode,
        streamCommandHealthCheck = streamCommandHealthCheck,
        streamCommandConfig = streamCommandConfig,
        streamCommandMaxStorageUtilization = streamCommandMaxStorageUtilization,
        streamCommandBackpressureSampleMs = streamCommandBackpressureSampleMs,
        streamCommandDrainBackpressurePolicy = streamCommandDrainBackpressurePolicy,
        streamCommandMaxWorkerStreamLag = streamCommandMaxWorkerStreamLag,
        streamCommandMaxProjectorLag = streamCommandMaxProjectorLag,
        streamCommandDrainBackpressureSampleMs = streamCommandDrainBackpressureSampleMs,
        streamCommandMarkPublishedMode = streamCommandMarkPublishedMode,
        streamCommandBackpressureWorkerDurables = streamCommandBackpressureWorkerDurables,
        streamCommandWorkerEnabled = streamCommandWorkerEnabled,
        streamCommandWorkerBatchSize = streamCommandWorkerBatchSize,
        streamCommandWorkerPollMs = streamCommandWorkerPollMs,
        streamCommandWorkerFetchTimeoutMs = streamCommandWorkerFetchTimeoutMs,
        streamCommandWorkerDedicatedRuntimePoolEnabled = streamCommandWorkerDedicatedRuntimePoolEnabled,
        projectionConfig = ProjectionDiagnosticsConfig(
            venueEventMaterializerBatchSize = venueEventMaterializerBatchSize,
            venueEventMaterializerPollMs = venueEventMaterializerPollMs,
            venueEventMaterializerFetchTimeoutMs = venueEventMaterializerFetchTimeoutMs,
            marketDataProjectorProjectionName = marketDataProjectorProjectionName,
            marketDataProjectorSourceProjectionName = marketDataProjectorSourceProjectionName,
            marketDataProjectorPollMs = marketDataProjectorPollMs,
            marketDataProjectorBatchSize = marketDataProjectorBatchSize,
            marketDataProjectorEnabled = marketDataProjectorEnabled,
            orderLifecycleProjectorPollMs = orderLifecycleProjectorPollMs,
            orderLifecycleProjectorBatchSize = orderLifecycleProjectorBatchSize,
            orderLifecycleProjectorWorkers = orderLifecycleProjectorWorkers,
            orderLifecycleProjectorEnabled = orderLifecycleProjectorEnabled,
            downstreamProjectionInstrumentationEnabled = downstreamProjectionInstrumentationEnabled,
            streamAckProjectorEnabled = streamAckProjectorEnabled,
            streamAckProjectionName = streamAckProjectionName,
            streamAckProjectionSource = streamAckProjectionSource,
            streamAckProjectionEventStream = streamAckProjectionEventStream,
            streamAckProjectionStage = streamAckProjectionStage
        ),
        api = api,
        runtimeLoopStarter = runtimeLoopStarter
    )
    private val streamCommandDrainBackpressureSampler: StreamCommandDrainBackpressureSampler? by lazy {
        buildStreamCommandDrainBackpressureSampler()
    }
    private val streamIngressSubmitHandler: StreamIngressSubmitHandler by lazy {
        StreamIngressSubmitHandler(
            maxRequestBodyBytes = maxRequestBodyBytes,
            commandProcessingMode = commandProcessingMode
        ) { route, clientId, idempotencyKey, correlationId, body ->
            handleStreamAckMutationResponse(route, clientId, "", idempotencyKey, correlationId, body)
        }
    }
    private val legacySetupRoutes: PlatformLegacySetupRoutes by lazy {
        PlatformLegacySetupRoutes(
            maxRequestBodyBytes = maxRequestBodyBytes,
            legacyMutationRoutesEnabled = legacyMutationRoutesEnabled,
            createInstrument = { body -> api.createInstrument(body) },
            instruments = { api.instruments() },
            createParticipant = { body -> api.createParticipant(body) },
            participants = { api.participants() },
            createAccount = { body -> api.createAccount(body) },
            accounts = { api.accounts() },
            createRole = { body -> api.createRole(body) },
            roles = { api.roles() },
            assignRole = { body -> api.assignRole(body) },
            actorRoles = { actorId -> api.actorRoles(actorId) },
            isLoopback = { address -> isLoopback(address) },
            internalHttpExposureMode = internalHttpExposureMode
        )
    }
    private val adminDataRoutes: PlatformAdminDataRoutes by lazy {
        PlatformAdminDataRoutes(
            settlementAdminGateway = settlementAdminGateway,
            riskGuardrailGateway = riskGuardrailGateway,
            diagnosticsGateway = diagnosticsGateway,
            healthJson = { api.health() },
            readiness = ::readiness,
            abuseStatsJson = { riskGuardrailGateway.abuseStatsJson(abuseProtectionHook.stats()) }
        )
    }

    constructor(
        port: Int = RuntimeEnv.int("PLATFORM_RUNTIME_PORT", 8080),
        api: PlatformApi = PlatformApi(),
        deps: ServerBoundaryDeps = defaultBoundary()
    ) : this(
        port = port,
        api = api,
        boundary = deps.boundary,
        abuseProtectionHook = deps.abuseProtectionHook,
        accountRiskCheck = deps.accountRiskCheck,
        accountRiskControlStore = deps.accountRiskControlStore,
        accountRiskDecisionLog = deps.accountRiskDecisionLog,
        commandCircuitBreakerCheck = deps.commandCircuitBreakerCheck,
        commandCircuitBreakerStore = deps.commandCircuitBreakerStore,
        instrumentPriceCollarCheck = deps.instrumentPriceCollarCheck,
        instrumentPriceCollarStore = deps.instrumentPriceCollarStore,
        adminAuthService = deps.adminAuthService,
        adminIdentityService = deps.adminIdentityService,
        adminGitHubOAuthClient = deps.adminGitHubOAuthClient,
        settlementFactStore = deps.settlementFactStore,
        settlementObligationMaterializer = deps.settlementObligationMaterializer,
        postTradeProfileResolver = deps.postTradeProfileResolver,
        scenarioRunPostTradeProfileLookup = deps.scenarioRunPostTradeProfileLookup,
        venueSessionPostTradeProfileLookup = deps.venueSessionPostTradeProfileLookup,
        boundaryRejectionLog = deps.boundaryRejectionLog,
        idempotencyStore = deps.idempotencyStore,
        idempotencyRetentionPolicy = deps.idempotencyRetentionPolicy,
        commandCaptureStore = deps.commandCaptureStore,
        commandStatusLookup = deps.commandStatusLookup,
        streamCommandIntakeStore = deps.streamCommandIntakeStore,
        streamCommandPublisher = deps.streamCommandPublisher,
        streamCommandHealthCheck = deps.streamCommandHealthCheck,
        streamCommandConfig = deps.streamCommandConfig,
        streamCommandMarkPublishedMode = deps.streamCommandMarkPublishedMode,
        streamCommandMaxStorageUtilization = deps.streamCommandMaxStorageUtilization,
        streamCommandBackpressureSampleMs = deps.streamCommandBackpressureSampleMs,
        streamCommandMaxWorkerStreamLag = deps.streamCommandMaxWorkerStreamLag,
        streamCommandMaxProjectorLag = deps.streamCommandMaxProjectorLag,
        streamCommandDrainBackpressurePolicy = deps.streamCommandDrainBackpressurePolicy,
        streamCommandDrainBackpressureSampleMs = deps.streamCommandDrainBackpressureSampleMs,
        streamCommandBackpressureWorkerDurables = deps.streamCommandBackpressureWorkerDurables,
        commandProcessingMode = deps.commandProcessingMode
    )

    /** Before the door opens: the first orders would otherwise be refused while the publisher gets to know its stream. */
    internal fun prepareIntake(patience: Duration = Duration.ofSeconds(30)) {
        val publisher = streamCommandPublisher as? StreamCommandPublisherPreparation ?: return
        if (!runtimeRole.publicHttpEnabled || commandProcessingMode != CommandProcessingMode.StreamAck) return
        val deadline = System.nanoTime() + patience.toNanos()
        while (true) {
            try {
                return publisher.prepare()
            } catch (ex: Exception) {
                if (System.nanoTime() - deadline >= 0) {
                    System.err.println("stream_command_publisher_not_ready message=${JsonCodec.escapeString(ex.message ?: "unknown")}")
                    return
                }
                Thread.sleep(100)
            }
        }
    }

    fun start(): HttpServer {
        prepareIntake()
        val backlog = RuntimeEnv.int("PLATFORM_HTTP_BACKLOG", 1024, min = 64)
        val server = HttpServer.create(InetSocketAddress(port), backlog)
        val workerThreads = RuntimeEnv.int("PLATFORM_HTTP_THREADS", 32, min = 4)
        server.executor = Executors.newFixedThreadPool(workerThreads)

        registerDiagnosticRoutes(server)
        registerAdminAuthRoutes(server)

        server.createContext("/internal/admin/settlement/facts") { exchange ->
            if (!allowInternalHttpRoute(exchange)) return@createContext
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            val body = readRequestBody(exchange) ?: return@createContext
            withAdminRequestPrincipal(exchange) {
                writeHotPathResponse(exchange, settlementAdminGateway.appendSettlementFactsResponse(body))
            }
        }

        server.createContext("/internal/admin/settlement/repairs/cash") { exchange ->
            if (!allowInternalHttpRoute(exchange)) return@createContext
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            val body = readRequestBody(exchange) ?: return@createContext
            withAdminRequestPrincipal(exchange) {
                writeHotPathResponse(exchange, settlementAdminGateway.postCashSettlementRepairResponse(body))
            }
        }

        server.createContext("/internal/admin/settlement/repairs/security") { exchange ->
            if (!allowInternalHttpRoute(exchange)) return@createContext
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            val body = readRequestBody(exchange) ?: return@createContext
            withAdminRequestPrincipal(exchange) {
                writeHotPathResponse(exchange, settlementAdminGateway.postSecuritySettlementRepairResponse(body))
            }
        }

        server.createContext("/internal/admin/settlement/force-settle") { exchange ->
            if (!allowInternalHttpRoute(exchange)) return@createContext
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            val body = readRequestBody(exchange) ?: return@createContext
            withAdminRequestPrincipal(exchange) {
                writeHotPathResponse(exchange, settlementAdminGateway.forceSettleResponse(body))
            }
        }

        server.createContext("/internal/admin/settlement/reverse-ledger-entry") { exchange ->
            if (!allowInternalHttpRoute(exchange)) return@createContext
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            val body = readRequestBody(exchange) ?: return@createContext
            withAdminRequestPrincipal(exchange) {
                writeHotPathResponse(exchange, settlementAdminGateway.reverseSettlementLedgerEntryResponse(body))
            }
        }

        server.createContext("/internal/admin/settlement/obligations/materialize") { exchange ->
            if (!allowInternalHttpRoute(exchange)) return@createContext
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            val body = readRequestBody(exchange) ?: return@createContext
            withAdminRequestPrincipal(exchange) {
                writeHotPathResponse(exchange, settlementAdminGateway.materializeSettlementObligationsResponse(body))
            }
        }

        val adminGatewayPaths = listOf(
            "/admin/v1/reference/instruments",
            "/admin/v1/reference/participants",
            "/admin/v1/reference/accounts",
            "/admin/v1/auth/roles",
            "/admin/v1/auth/actor-roles",
            "/admin/v1/access/users",
            "/admin/v1/access/roles",
            "/admin/v1/access/users/trust-state",
            "/admin/v1/access/users/roles",
            "/admin/v1/access/users/roles/revoke",
            "/admin/v1/risk/account-controls",
            "/admin/v1/risk/circuit-breakers",
            "/admin/v1/risk/price-collars",
            "/admin/v1/settlement/facts",
            "/admin/v1/settlement/repairs/cash",
            "/admin/v1/settlement/repairs/security",
            "/admin/v1/settlement/force-settle",
            "/admin/v1/settlement/reverse-ledger-entry",
            "/admin/v1/settlement/obligations/materialize"
        )
        for (path in adminGatewayPaths.distinct()) {
            server.createContext(path) { exchange ->
                if (adminSessionAuth.handleLocalDevAdminUiCorsPreflight(exchange)) return@createContext
                handleAdminGatewayRoute(exchange)
            }
        }

        if (runtimeRole.publicHttpEnabled) {
        server.createContext("/api/v1/commands/") { exchange ->
            handleCommandStatusLookup(exchange)
        }

        server.createContext("/orders/submit") { exchange ->
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowDirectOrderRoute(exchange)) return@createContext
            try {
                val body = readRequestBody(exchange) ?: return@createContext
                adminSessionAuth.writeJson(exchange, 200, api.submitOrder(body))
            } catch (ex: Exception) {
                adminSessionAuth.writeJson(exchange, 503, runtimeUnavailableJson(ex))
            }
        }

        server.createContext("/api/v1/orders/submit") { exchange ->
            handleApiV1Mutation(exchange, "/api/v1/orders/submit") { body ->
                api.submitOrder(body)
            }
        }

        server.createContext("/reference/instruments") { exchange ->
            when (exchange.requestMethod) {
                "POST" -> {
                    if (!allowLegacyMutationRoute(exchange)) return@createContext
                    val body = readRequestBody(exchange) ?: return@createContext
                    adminSessionAuth.writeJson(exchange, 200, api.createInstrument(body))
                }
                "GET" -> adminSessionAuth.writeJson(exchange, 200, api.instruments())
                else -> adminSessionAuth.methodNotAllowed(exchange)
            }
        }

        server.createContext("/reference/participants") { exchange ->
            when (exchange.requestMethod) {
                "POST" -> {
                    if (!allowLegacyMutationRoute(exchange)) return@createContext
                    val body = readRequestBody(exchange) ?: return@createContext
                    adminSessionAuth.writeJson(exchange, 200, api.createParticipant(body))
                }
                "GET" -> adminSessionAuth.writeJson(exchange, 200, api.participants())
                else -> adminSessionAuth.methodNotAllowed(exchange)
            }
        }

        server.createContext("/reference/accounts") { exchange ->
            when (exchange.requestMethod) {
                "POST" -> {
                    if (!allowLegacyMutationRoute(exchange)) return@createContext
                    val body = readRequestBody(exchange) ?: return@createContext
                    adminSessionAuth.writeJson(exchange, 200, api.createAccount(body))
                }
                "GET" -> adminSessionAuth.writeJson(exchange, 200, api.accounts())
                else -> adminSessionAuth.methodNotAllowed(exchange)
            }
        }

        server.createContext("/auth/roles") { exchange ->
            when (exchange.requestMethod) {
                "POST" -> {
                    if (!allowLegacyMutationRoute(exchange)) return@createContext
                    val body = readRequestBody(exchange) ?: return@createContext
                    adminSessionAuth.writeJson(exchange, 200, api.createRole(body))
                }
                "GET" -> {
                    if (!allowLegacyMutationRoute(exchange)) return@createContext
                    adminSessionAuth.writeJson(exchange, 200, api.roles())
                }
                else -> adminSessionAuth.methodNotAllowed(exchange)
            }
        }

        server.createContext("/auth/actor-roles") { exchange ->
            when (exchange.requestMethod) {
                "POST" -> {
                    if (!allowLegacyMutationRoute(exchange)) return@createContext
                    val body = readRequestBody(exchange) ?: return@createContext
                    adminSessionAuth.writeJson(exchange, 200, api.assignRole(body))
                }
                "GET" -> {
                    if (!allowLegacyMutationRoute(exchange)) return@createContext
                    val actorId = exchange.queryValue("actorId")
                    adminSessionAuth.writeJson(exchange, 200, api.actorRoles(actorId))
                }
                else -> adminSessionAuth.methodNotAllowed(exchange)
            }
        }

        server.createContext("/orders/cancel") { exchange ->
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowDirectOrderRoute(exchange)) return@createContext
            try {
                val body = readRequestBody(exchange) ?: return@createContext
                adminSessionAuth.writeJson(exchange, 200, api.cancelOrder(body))
            } catch (ex: Exception) {
                adminSessionAuth.writeJson(exchange, 503, runtimeUnavailableJson(ex))
            }
        }

        server.createContext("/api/v1/orders/cancel") { exchange ->
            handleApiV1Mutation(exchange, "/api/v1/orders/cancel") { body ->
                api.cancelOrder(body)
            }
        }

        server.createContext("/api/v1/orders/cancel-by-client-order") { exchange ->
            handleCancelByClientOrder(exchange)
        }

        server.createContext("/orders/modify") { exchange ->
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowDirectOrderRoute(exchange)) return@createContext
            try {
                val body = readRequestBody(exchange) ?: return@createContext
                adminSessionAuth.writeJson(exchange, 200, api.modifyOrder(body))
            } catch (ex: Exception) {
                adminSessionAuth.writeJson(exchange, 503, runtimeUnavailableJson(ex))
            }
        }

        server.createContext("/api/v1/orders/modify") { exchange ->
            handleApiV1Mutation(exchange, "/api/v1/orders/modify") { body ->
                api.modifyOrder(body)
            }
        }

        server.createContext("/orders/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/orders/{orderId}")) {
                return@createContext
            }

            val path = exchange.requestURI.path.removePrefix("/orders/")
            if (path.endsWith("/events")) {
                val orderId = path.removeSuffix("/events").trimEnd('/')
                adminSessionAuth.writeJson(exchange, 200, api.orderEvents(orderId, exchange.queryValue("runId").ifBlank { null }))
                return@createContext
            }

            val orderId = path.trimEnd('/')
            val result = api.orderWithStatus(orderId, exchange.queryValue("runId").ifBlank { null })
            adminSessionAuth.writeJson(exchange, if (result.found) 200 else 404, result.body)
        }

        server.createContext("/orders") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/orders")) {
                return@createContext
            }
            adminSessionAuth.writeJson(exchange, 200, api.orders())
        }

        server.createContext("/api/v1/orders/lifecycle-state") { exchange ->
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Write(exchange, "/api/v1/orders/lifecycle-state")) {
                return@createContext
            }
            adminSessionAuth.writeJson(exchange, 200, api.rebuildOrderLifecycleState())
        }

        server.createContext("/api/v1/market-data/snapshots/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/market-data/snapshots/{instrumentId}")) {
                return@createContext
            }
            val instrumentId = exchange.requestURI.path.removePrefix("/api/v1/market-data/snapshots/").trimEnd('/')
            val projectionName = exchange.queryValue("projectionName").ifBlank { "market-data-top-of-book" }
            val result = api.marketDataSnapshotWithStatus(instrumentId, projectionName)
            adminSessionAuth.writeJson(exchange, if (result.found) 200 else 404, result.body)
        }

        server.createContext("/api/v1/market-data/snapshots") { exchange ->
            if (exchange.requestMethod != "POST") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Write(exchange, "/api/v1/market-data/snapshots")) {
                return@createContext
            }
            val projectionName = exchange.queryValue("projectionName").ifBlank { "market-data-top-of-book" }
            val sourceProjectionName = exchange.queryValue("sourceProjectionName").ifBlank { "runtime-normalized-venue-outcomes" }
            adminSessionAuth.writeJson(exchange, 200, api.refreshMarketDataSnapshots(projectionName, sourceProjectionName))
        }

        server.createContext("/api/v1/data/availability") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/data/availability")) {
                return@createContext
            }
            val venueProjectionName = exchange.queryValue("venueProjectionName").ifBlank { "runtime-normalized-venue-outcomes" }
            val marketDataProjectionName = exchange.queryValue("marketDataProjectionName").ifBlank { "market-data-top-of-book" }
            val source = exchange.queryValue("source").ifBlank { "venue-event-batch" }
            adminSessionAuth.writeJson(exchange, 200, api.dataAvailability(venueProjectionName, marketDataProjectionName, source))
        }

        server.createContext("/api/v1/settlement/facts/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/settlement/facts/{scenarioRunId}")) {
                return@createContext
            }
            val scenarioRunId = exchange.requestURI.path.removePrefix("/api/v1/settlement/facts/").trimEnd('/')
            writeHotPathResponse(exchange, settlementAdminGateway.settlementFactsResponse(scenarioRunId))
        }

        server.createContext("/api/v1/settlement/obligations/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/settlement/obligations/{scenarioRunId}")) {
                return@createContext
            }
            val scenarioRunId = exchange.requestURI.path.removePrefix("/api/v1/settlement/obligations/").trimEnd('/')
            writeHotPathResponse(exchange, settlementAdminGateway.settlementObligationsResponse(scenarioRunId))
        }

        server.createContext("/api/v1/settlement/ledger/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/settlement/ledger/{scenarioRunId}")) {
                return@createContext
            }
            val scenarioRunId = exchange.requestURI.path.removePrefix("/api/v1/settlement/ledger/").trimEnd('/')
            writeHotPathResponse(exchange, settlementAdminGateway.settlementLedgerResponse(scenarioRunId))
        }

        server.createContext("/api/v1/settlement/exceptions/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/settlement/exceptions/{scenarioRunId}")) {
                return@createContext
            }
            val scenarioRunId = exchange.requestURI.path.removePrefix("/api/v1/settlement/exceptions/").trimEnd('/')
            writeHotPathResponse(exchange, settlementAdminGateway.settlementExceptionsResponse(scenarioRunId))
        }

        server.createContext("/api/v1/settlement/proof/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/settlement/proof/{scenarioRunId}")) {
                return@createContext
            }
            val scenarioRunId = exchange.requestURI.path.removePrefix("/api/v1/settlement/proof/").trimEnd('/')
            writeHotPathResponse(exchange, settlementAdminGateway.settlementProofResponse(scenarioRunId))
        }

        server.createContext("/api/v1/settlement/score/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/settlement/score/{scenarioRunId}")) {
                return@createContext
            }
            val scenarioRunId = exchange.requestURI.path.removePrefix("/api/v1/settlement/score/").trimEnd('/')
            writeHotPathResponse(exchange, settlementAdminGateway.settlementScoreResponse(exchange, scenarioRunId))
        }

        server.createContext("/api/v1/market-data/depth/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/market-data/depth/{instrumentId}")) {
                return@createContext
            }
            val instrumentId = exchange.requestURI.path.removePrefix("/api/v1/market-data/depth/").trimEnd('/')
            val levels = exchange.queryValue("levels").toIntOrNull() ?: 5
            val projectionName = exchange.queryValue("projectionName").ifBlank { "market-data-depth" }
            val sourceProjectionName = exchange.queryValue("sourceProjectionName").ifBlank { "runtime-normalized-venue-outcomes" }
            val result = api.marketDataDepthSnapshotWithStatus(instrumentId, levels, projectionName, sourceProjectionName)
            adminSessionAuth.writeJson(exchange, if (result.found) 200 else 404, result.body)
        }

        server.createContext("/api/v1/market-data/trades/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/market-data/trades/{instrumentId}")) {
                return@createContext
            }
            val instrumentId = exchange.requestURI.path.removePrefix("/api/v1/market-data/trades/").trimEnd('/')
            val limit = exchange.queryValue("limit").toIntOrNull() ?: 50
            val beforeSequence = exchange.queryValue("before").toLongOrNull()
            adminSessionAuth.writeJson(exchange, 200, api.tradeTape(instrumentId, limit, beforeSequence))
        }

        server.createContext("/api/v1/market-data/bars/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/api/v1/market-data/bars/{instrumentId}")) {
                return@createContext
            }
            val instrumentId = exchange.requestURI.path.removePrefix("/api/v1/market-data/bars/").trimEnd('/')
            val interval = exchange.queryValue("interval")
            val start = exchange.queryValue("start")
            val end = exchange.queryValue("end")
            val result = api.intradayBarsWithStatus(instrumentId, interval, start, end)
            adminSessionAuth.writeJson(exchange, if (result.found) 200 else 400, result.body)
        }

        server.createContext("/api/v1/orders/current") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            val participantId = exchange.queryValue("participantId")
            val boundaryError = boundary.checkParticipantRead(exchange.requestHeaders, "/api/v1/orders/current", participantId)
            if (boundaryError != null) {
                adminSessionAuth.writeJson(exchange, boundaryError.status, boundary.toErrorJson(boundaryError, correlationId(exchange.requestHeaders)))
                return@createContext
            }
            val instrumentId = exchange.queryValue("instrumentId")
            val limit = boundedQueryLimit(exchange.queryValue("limit"), defaultValue = 50)
            adminSessionAuth.writeJson(exchange, 200, api.ownOrders(participantId, openOnly = true, instrumentId = instrumentId, limit = limit))
        }

        server.createContext("/api/v1/orders/history") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            val participantId = exchange.queryValue("participantId")
            val boundaryError = boundary.checkParticipantRead(exchange.requestHeaders, "/api/v1/orders/history", participantId)
            if (boundaryError != null) {
                adminSessionAuth.writeJson(exchange, boundaryError.status, boundary.toErrorJson(boundaryError, correlationId(exchange.requestHeaders)))
                return@createContext
            }
            val instrumentId = exchange.queryValue("instrumentId")
            val limit = boundedQueryLimit(exchange.queryValue("limit"), defaultValue = 50)
            adminSessionAuth.writeJson(exchange, 200, api.ownOrders(participantId, openOnly = false, instrumentId = instrumentId, limit = limit))
        }

        server.createContext("/api/v1/orders/fills") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            val participantId = exchange.queryValue("participantId")
            val boundaryError = boundary.checkParticipantRead(exchange.requestHeaders, "/api/v1/orders/fills", participantId)
            if (boundaryError != null) {
                adminSessionAuth.writeJson(exchange, boundaryError.status, boundary.toErrorJson(boundaryError, correlationId(exchange.requestHeaders)))
                return@createContext
            }
            val instrumentId = exchange.queryValue("instrumentId")
            val runId = exchange.queryValue("runId")
            val limit = boundedQueryLimit(exchange.queryValue("limit"), defaultValue = 50)
            adminSessionAuth.writeJson(exchange, 200, api.ownExecutions(participantId, instrumentId = instrumentId, runId = runId, limit = limit))
        }

        server.createContext("/trades") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/trades")) {
                return@createContext
            }
            val limit = boundedQueryLimit(exchange.queryValue("limit"), defaultValue = 50)
            adminSessionAuth.writeJson(exchange, 200, api.recentTrades(limit))
        }

        server.createContext("/events") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }
            if (!allowApiV1Read(exchange, "/events")) {
                return@createContext
            }
            val limit = boundedQueryLimit(exchange.queryValue("limit"), defaultValue = 50)
            adminSessionAuth.writeJson(exchange, 200, api.recentEvents(limit))
        }

        server.createContext("/traces/") { exchange ->
            if (exchange.requestMethod != "GET") {
                adminSessionAuth.methodNotAllowed(exchange)
                return@createContext
            }

            val path = exchange.requestURI.path.removePrefix("/traces/")
            if (!path.endsWith("/events")) {
                exchange.sendResponseHeaders(404, -1)
                exchange.close()
                return@createContext
            }

            val traceId = path.removeSuffix("/events").trimEnd('/')
            adminSessionAuth.writeJson(exchange, 200, api.traceEvents(traceId))
        }
        }

        server.start()
        startRuntimeLoops()
        println("platform-runtime role=${runtimeRole.configValue} listening on :$port")
        return server
    }

    internal fun startRuntimeLoops() {
        if (runtimeRole.backgroundWorkersEnabled && streamCommandWorkerEnabled && commandProcessingMode == CommandProcessingMode.StreamAck) {
            runtimeLoopStarter.startStreamCommandWorkers()
        }
        if (runtimeRole == PlatformRuntimeRole.Projector && streamAckProjectorEnabled && commandProcessingMode == CommandProcessingMode.StreamAck) {
            runtimeLoopStarter.startCanonicalProjector()
        }
        if (runtimeLoopStarter.venueEventMaterializerShouldStart()) {
            runtimeLoopStarter.startVenueEventMaterializer()
        }
        if (runtimeLoopStarter.marketDataProjectorShouldStart()) {
            runtimeLoopStarter.startMarketDataProjector()
        }
        if (runtimeLoopStarter.orderLifecycleProjectorShouldStart()) {
            runtimeLoopStarter.startOrderLifecycleProjector()
        }
        if (runtimeRole == PlatformRuntimeRole.Api && commandProcessingMode == CommandProcessingMode.StreamAck) {
            startStreamCommandDrainBackpressureSampler()
        }
    }

    private fun writeHotPathResponse(exchange: HttpExchange, response: PlatformHotPathResponse) {
        adminSessionAuth.applyLocalDevAdminUiCors(exchange)
        if (response.body.isEmpty() && response.contentType == null) {
            exchange.sendResponseHeaders(response.status, -1)
            exchange.close()
            return
        }
        val bytes = response.body.toByteArray()
        response.contentType?.let { exchange.responseHeaders.add("Content-Type", it) }
        exchange.sendResponseHeaders(response.status, bytes.size.toLong())
        exchange.responseBody.use { output ->
            output.write(bytes)
        }
    }

    private fun readiness(): PlatformHotPathResponse {
        val dbPoolSnapshots = RuntimeDataSources.snapshots()
        val dbPoolsReady = dbPoolSnapshots.all { it.threadsAwaitingConnection == 0 }
        val streamSnapshot = try {
            streamCommandHealthCheck?.snapshot()
        } catch (ex: Exception) {
            System.err.println("readiness_stream_health_check_failed message=${ex.message ?: "unknown"}")
            null
        }
        val streamAckRequired = commandProcessingMode == CommandProcessingMode.StreamAck
        val streamPipelineConfigured = !streamAckRequired ||
            (streamCommandIntakeStore != null && streamCommandPublisher != null && streamCommandHealthCheck != null)
        val streamHealthReady = if (streamCommandHealthCheck == null) {
            !streamAckRequired
        } else {
            streamSnapshot?.available == true
        }
        val streamReady = streamPipelineConfigured && streamHealthReady
        fun readinessDetail(enabled: Boolean, ready: Boolean, reason: String = ""): Map<String, Any> {
            return mapOf(
                "enabled" to enabled,
                "ready" to (!enabled || ready),
                "reason" to if (!enabled || ready) "" else reason
            )
        }
        val streamWorkerRequired = runtimeRole.backgroundWorkersEnabled &&
            streamCommandWorkerEnabled &&
            commandProcessingMode == CommandProcessingMode.StreamAck
        val streamWorkerReady = streamCommandIntakeStore != null &&
            streamCommandHealthCheck != null &&
            runtimeLoopStarter.streamWorkerPartitions().isNotEmpty()
        val canonicalProjectorRequired = runtimeRole == PlatformRuntimeRole.Projector &&
            streamAckProjectorEnabled &&
            commandProcessingMode == CommandProcessingMode.StreamAck
        val canonicalProjectorReady = runtimeLoopStarter.projectorPartitions().isNotEmpty()
        val venueEventMaterializerRequired = runtimeLoopStarter.venueEventMaterializerShouldStart()
        val venueEventMaterializerReady = try {
            StreamCommandLogProvider.fromEnv() == StreamCommandLogProvider.Kafka
        } catch (_: IllegalArgumentException) {
            false
        }
        val marketDataProjectorRequired = runtimeLoopStarter.marketDataProjectorShouldStart()
        val orderLifecycleProjectorRequired = runtimeLoopStarter.orderLifecycleProjectorShouldStart()
        val adminStoreRequired = runtimeRole.publicHttpEnabled && (
                settlementFactStore != null ||
                accountRiskControlStore != null ||
                commandCircuitBreakerStore != null ||
                instrumentPriceCollarStore != null
            )
        val adminStoreReady = !adminStoreRequired || dbPoolsReady
        val workerProblems = runtimeLoopStarter.workerHealth.problems()
        val enabledDependencies = mapOf(
            "dbPools" to readinessDetail(true, dbPoolsReady, "database pool has waiting threads"),
            "streamIngress" to readinessDetail(streamAckRequired, streamReady, "stream-ack pipeline is not fully configured or healthy"),
            "streamWorker" to readinessDetail(streamWorkerRequired, streamWorkerReady, "stream worker requires intake store, stream health, and partitions"),
            "venueEventMaterializer" to readinessDetail(venueEventMaterializerRequired, venueEventMaterializerReady, "venue event materializer requires Kafka log provider"),
            "canonicalProjector" to readinessDetail(canonicalProjectorRequired, canonicalProjectorReady, "canonical projector has no configured partitions"),
            "orderLifecycleProjector" to readinessDetail(orderLifecycleProjectorRequired, true),
            "marketDataProjector" to readinessDetail(marketDataProjectorRequired, true),
            "adminStore" to readinessDetail(adminStoreRequired, adminStoreReady, "admin/data gateway stores require ready database pools"),
            "backgroundWorkers" to readinessDetail(true, workerProblems.isEmpty(), workerProblems.entries.joinToString("; ") { "${it.key} ${it.value}" })
        )
        val enabledDependenciesReady = enabledDependencies.values.all { it["ready"] == true }
        val status = if (enabledDependenciesReady) "ok" else "degraded"
        val report = JsonCodec.writeObject(
            "status" to status,
            "role" to runtimeRole.configValue,
            "internalHttpMode" to internalHttpExposureMode.name.lowercase(),
            "pipeline" to mapOf(
                "commandProcessingMode" to commandProcessingMode.configValue,
                "streamAckRequired" to streamAckRequired,
                "streamPipelineConfigured" to streamPipelineConfigured,
                "streamCommandStream" to streamCommandConfig.streamName,
                "streamSubjectPrefix" to streamCommandConfig.subjectPrefix,
                "streamPartitionCount" to streamCommandConfig.partitionCount,
                "streamMarkPublishedMode" to streamCommandMarkPublishedMode,
                "streamWorkerEnabled" to streamCommandWorkerEnabled,
                "streamWorkerPartitions" to streamCommandWorkerPartitions,
                "venueEventMaterializerEnabled" to venueEventMaterializerEnabled,
                "venueEventMaterializerBatchSize" to venueEventMaterializerBatchSize,
                "streamAckProjectorEnabled" to streamAckProjectorEnabled,
                "streamAckProjectionName" to streamAckProjectionName,
                "streamAckProjectionSource" to streamAckProjectionSource.configValue,
                "streamAckProjectionEventStream" to streamAckProjectionEventStream,
                "streamAckProjectionStage" to streamAckProjectionStage.configValue,
                "streamAckProjectorPartitions" to streamAckProjectorPartitions,
                "marketDataProjectorEnabled" to marketDataProjectorEnabled,
                "orderLifecycleProjectorEnabled" to orderLifecycleProjectorEnabled,
                "commandStatusSources" to listOf(
                    "canonical_outcome",
                    "event_batch",
                    "stream_reference"
                )
            ),
            "dependencies" to mapOf(
                "dbPoolsReady" to dbPoolsReady,
                "dbPoolCount" to dbPoolSnapshots.size,
                "dbPoolWaiters" to dbPoolSnapshots.sumOf { it.threadsAwaitingConnection },
                "streamReady" to streamReady,
                "streamPipelineConfigured" to streamPipelineConfigured,
                "streamHealthReady" to streamHealthReady,
                "streamAvailable" to (streamSnapshot?.available ?: false),
                "streamHealthError" to (streamSnapshot?.error ?: ""),
                "enabledDependencies" to enabledDependencies,
                "accountRiskControlStore" to (accountRiskControlStore != null),
                "commandCircuitBreakerStore" to (commandCircuitBreakerStore != null),
                "instrumentPriceCollarStore" to (instrumentPriceCollarStore != null),
                "settlementFactStore" to (settlementFactStore != null),
                "commandStatusLookup" to (commandStatusLookup != null),
                "streamCommandIntakeStore" to (streamCommandIntakeStore != null),
                "streamCommandPublisher" to (streamCommandPublisher != null),
                "streamCommandHealthCheck" to (streamCommandHealthCheck != null)
            )
        )
        return PlatformHotPathResponse(if (enabledDependenciesReady) 200 else 503, report)
    }

    private fun registerDiagnosticRoutes(server: HttpServer) {
        adminDataRoutes.paths.forEach { path ->
            server.createContext(path) { exchange ->
                if (exchange.requestURI.path.startsWith("/internal/") && !allowInternalHttpRoute(exchange)) {
                    return@createContext
                }
                val body = if (exchange.requestMethod == "POST") {
                    readRequestBody(exchange) ?: return@createContext
                } else {
                    ""
                }
                withAdminRequestPrincipal(exchange) {
                    val response = adminDataRoutes.handle(
                        method = exchange.requestMethod,
                        path = exchange.requestURI.path,
                        query = exchange.requestURI.query,
                        body = body
                    )
                    if (response == null) {
                        exchange.sendResponseHeaders(404, -1)
                        exchange.close()
                    } else {
                        writeHotPathResponse(exchange, response)
                    }
                }
            }
        }
    }

    // Delegates to AdminSessionAuth (see field above); kept as same-named forwarding
    // wrappers so the ~15 call sites elsewhere in this class stay untouched.
    private fun registerAdminAuthRoutes(server: HttpServer) = adminSessionAuth.register(server)

    private fun allowInternalHttpRoute(exchange: HttpExchange): Boolean = adminSessionAuth.allowInternalHttpRoute(exchange)

    private fun isLoopback(address: String?): Boolean = adminSessionAuth.isLoopback(address)

    private fun withAdminRequestPrincipal(exchange: HttpExchange, block: () -> Unit) {
        adminSessionAuth.withPrincipal(exchange, block)
    }

    private fun <T> withAdminRequestPrincipal(principal: AdminRequestPrincipal, block: () -> T): T {
        return adminSessionAuth.withPrincipal(principal, block)
    }

    private fun adminPrincipal(headers: Headers): AdminRequestPrincipal = adminSessionAuth.principal(headers)

    private fun handleAdminGatewayRoute(exchange: HttpExchange) {
        if (adminSessionAuth.handleLocalDevAdminUiCorsPreflight(exchange)) return
        val route = adminGatewayRouteFor(exchange.requestURI.path, exchange.requestMethod)
        if (route == null) {
            exchange.sendResponseHeaders(404, -1)
            exchange.close()
            return
        }
        val principal = authorizeAdminGateway(exchange, route) ?: return
        val body = if (exchange.requestMethod in setOf("POST", "PUT", "PATCH")) {
            readRequestBody(exchange) ?: return
        } else {
            ""
        }
        withAdminRequestPrincipal(principal) {
            val response = adminSetupGatewayResponse(exchange.requestMethod, route.internalPath, exchange.requestURI.query, body)
                ?: adminAccessGatewayResponse(exchange.requestMethod, route.internalPath, exchange.requestURI.query, body)
                ?: settlementAdminGatewayResponse(exchange.requestMethod, route.internalPath, body)
                ?: adminDataRoutes.handle(
                    method = exchange.requestMethod,
                    path = route.internalPath,
                    query = exchange.requestURI.query,
                    body = body
                )
                ?: PlatformHotPathResponse(404, JsonCodec.writeObject("error" to "admin route not found"))
            writeHotPathResponse(exchange, response)
        }
    }

    private fun handleAdminGatewayRequest(request: PlatformHotPathRequest): PlatformHotPathResponse {
        val route = adminGatewayRouteFor(request.path, request.method)
            ?: return PlatformHotPathResponse(404, JsonCodec.writeObject("error" to "admin route not found"))
        val principal = authorizeAdminGateway(request, route)
            ?: return unauthorizedAdminGatewayResponse(route)
        val body = if (request.method in setOf("POST", "PUT", "PATCH")) request.body else ""
        return withAdminRequestPrincipal(principal) {
            adminSetupGatewayResponse(request.method, route.internalPath, request.query, body)
                ?: adminAccessGatewayResponse(request.method, route.internalPath, request.query, body)
                ?: settlementAdminGatewayResponse(request.method, route.internalPath, body)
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

    private fun settlementAdminGatewayResponse(
        method: String,
        path: String,
        body: String
    ): PlatformHotPathResponse? {
        if (!path.startsWith("/internal/admin/settlement/")) return null
        if (method != "POST") return methodNotAllowedResponse()
        return when (path) {
            "/internal/admin/settlement/facts" -> settlementAdminGateway.appendSettlementFactsResponse(body)
            "/internal/admin/settlement/repairs/cash" -> settlementAdminGateway.postCashSettlementRepairResponse(body)
            "/internal/admin/settlement/repairs/security" -> settlementAdminGateway.postSecuritySettlementRepairResponse(body)
            "/internal/admin/settlement/force-settle" -> settlementAdminGateway.forceSettleResponse(body)
            "/internal/admin/settlement/reverse-ledger-entry" -> settlementAdminGateway.reverseSettlementLedgerEntryResponse(body)
            "/internal/admin/settlement/obligations/materialize" -> settlementAdminGateway.materializeSettlementObligationsResponse(body)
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

    private fun authorizeAdminGateway(exchange: HttpExchange, route: AdminGatewayRoute): AdminRequestPrincipal? =
        adminSessionAuth.authorizeGateway(exchange, route)

    private fun authorizeAdminGateway(request: PlatformHotPathRequest, route: AdminGatewayRoute): AdminRequestPrincipal? =
        adminSessionAuth.authorizeGateway(request, route)

    private fun unauthorizedAdminGatewayResponse(route: AdminGatewayRoute): PlatformHotPathResponse =
        adminSessionAuth.unauthorizedGatewayResponse(route)

    internal fun handleHotPathRequest(request: PlatformHotPathRequest): PlatformHotPathResponse? {
        if (request.path.startsWith("/admin/v1/")) {
            return handleAdminGatewayRequest(request)
        }
        if (request.path.startsWith("/internal/")) {
            when (internalHttpExposureMode) {
                InternalHttpExposureMode.Disabled -> return PlatformHotPathResponse(404, "")
                InternalHttpExposureMode.LocalOnly -> if (!isLoopback(request.remoteAddress)) {
                    return PlatformHotPathResponse(
                        403,
                        JsonCodec.writeObject(
                            "error" to "internal HTTP route requires loopback access",
                            "mode" to "local"
                        )
                    )
                }
                InternalHttpExposureMode.Enabled -> Unit
            }
        }
        val diagnosticResponse = withAdminRequestPrincipal(adminPrincipal(request.headers)) {
            adminDataRoutes.handle(request.method, request.path, request.query, request.body)
        }
        return diagnosticResponse ?: when {
            request.path.startsWith("/api/v1/commands/") -> commandStatusLookupResponse(request)
            request.path == "/api/v1/orders/submit" ->
                handleApiV1MutationResponse(request, "/api/v1/orders/submit") { body -> api.submitOrder(body) }
            request.path == "/api/v1/orders/modify" ->
                handleApiV1MutationResponse(request, "/api/v1/orders/modify") { body -> api.modifyOrder(body) }
            request.path == "/api/v1/orders/cancel" ->
                handleApiV1MutationResponse(request, "/api/v1/orders/cancel") { body -> api.cancelOrder(body) }
            request.path == "/api/v1/orders/lifecycle-state" && request.method == "POST" ->
                apiV1WriteErrorResponse(request, "/api/v1/orders/lifecycle-state")
                    ?: PlatformHotPathResponse(status = 200, body = api.rebuildOrderLifecycleState())
            request.path == "/api/v1/market-data/snapshots" && request.method == "POST" -> {
                val writeError = apiV1WriteErrorResponse(request, "/api/v1/market-data/snapshots")
                if (writeError != null) writeError else PlatformHotPathResponse(
                    status = 200,
                    body = api.refreshMarketDataSnapshots(
                        queryValue(request.query, "projectionName").ifBlank { "market-data-top-of-book" },
                        queryValue(request.query, "sourceProjectionName").ifBlank { "runtime-normalized-venue-outcomes" }
                    )
                )
            }
            request.path == "/api/v1/data/availability" && request.method == "GET" -> {
                val readError = apiV1ReadErrorResponse(request, "/api/v1/data/availability")
                if (readError != null) readError else PlatformHotPathResponse(
                    status = 200,
                    body = api.dataAvailability(
                        venueProjectionName = queryValue(request.query, "venueProjectionName").ifBlank { "runtime-normalized-venue-outcomes" },
                        marketDataProjectionName = queryValue(request.query, "marketDataProjectionName").ifBlank { "market-data-top-of-book" },
                        source = queryValue(request.query, "source").ifBlank { "venue-event-batch" }
                    )
                )
            }
            request.path.startsWith("/api/v1/settlement/facts/") && request.method == "GET" -> {
                settlementReadResponse(request, "/api/v1/settlement/facts/{scenarioRunId}") { scenarioRunId ->
                    settlementAdminGateway.settlementFactsResponse(scenarioRunId)
                }
            }
            request.path.startsWith("/api/v1/settlement/obligations/") && request.method == "GET" -> {
                settlementReadResponse(request, "/api/v1/settlement/obligations/{scenarioRunId}") { scenarioRunId ->
                    settlementAdminGateway.settlementObligationsResponse(scenarioRunId)
                }
            }
            request.path.startsWith("/api/v1/settlement/ledger/") && request.method == "GET" -> {
                settlementReadResponse(request, "/api/v1/settlement/ledger/{scenarioRunId}") { scenarioRunId ->
                    settlementAdminGateway.settlementLedgerResponse(scenarioRunId)
                }
            }
            request.path.startsWith("/api/v1/settlement/exceptions/") && request.method == "GET" -> {
                settlementReadResponse(request, "/api/v1/settlement/exceptions/{scenarioRunId}") { scenarioRunId ->
                    settlementAdminGateway.settlementExceptionsResponse(scenarioRunId)
                }
            }
            request.path.startsWith("/api/v1/settlement/proof/") && request.method == "GET" -> {
                settlementReadResponse(request, "/api/v1/settlement/proof/{scenarioRunId}") { scenarioRunId ->
                    settlementAdminGateway.settlementProofResponse(scenarioRunId)
                }
            }
            request.path.startsWith("/api/v1/settlement/score/") && request.method == "GET" -> {
                settlementReadResponse(request, "/api/v1/settlement/score/{scenarioRunId}") { scenarioRunId ->
                    settlementAdminGateway.settlementScoreResponse(scenarioRunId, request.query)
                }
            }
            request.path.startsWith("/api/v1/market-data/snapshots/") && request.method == "GET" -> {
                val readError = apiV1ReadErrorResponse(request, "/api/v1/market-data/snapshots/{instrumentId}")
                if (readError != null) {
                    return readError
                }
                val instrumentId = request.path.removePrefix("/api/v1/market-data/snapshots/").trimEnd('/')
                val result = api.marketDataSnapshotWithStatus(
                    instrumentId,
                    queryValue(request.query, "projectionName").ifBlank { "market-data-top-of-book" }
                )
                PlatformHotPathResponse(status = if (result.found) 200 else 404, body = result.body)
            }
            request.path.startsWith("/api/v1/market-data/depth/") && request.method == "GET" -> {
                val readError = apiV1ReadErrorResponse(request, "/api/v1/market-data/depth/{instrumentId}")
                if (readError != null) {
                    return readError
                }
                val instrumentId = request.path.removePrefix("/api/v1/market-data/depth/").trimEnd('/')
                val result = api.marketDataDepthSnapshotWithStatus(
                    instrumentId = instrumentId,
                    levels = queryValue(request.query, "levels").toIntOrNull() ?: 5,
                    projectionName = queryValue(request.query, "projectionName").ifBlank { "market-data-depth" },
                    sourceProjectionName = queryValue(request.query, "sourceProjectionName").ifBlank { "runtime-normalized-venue-outcomes" }
                )
                PlatformHotPathResponse(status = if (result.found) 200 else 404, body = result.body)
            }
            request.path.startsWith("/api/v1/market-data/trades/") && request.method == "GET" -> {
                val readError = apiV1ReadErrorResponse(request, "/api/v1/market-data/trades/{instrumentId}")
                if (readError != null) {
                    return readError
                }
                val instrumentId = request.path.removePrefix("/api/v1/market-data/trades/").trimEnd('/')
                val response = api.tradeTape(
                    instrumentId = instrumentId,
                    limit = queryValue(request.query, "limit").toIntOrNull() ?: 50,
                    beforeSequence = queryValue(request.query, "before").toLongOrNull()
                )
                PlatformHotPathResponse(status = 200, body = response)
            }
            request.path.startsWith("/api/v1/market-data/bars/") && request.method == "GET" -> {
                val readError = apiV1ReadErrorResponse(request, "/api/v1/market-data/bars/{instrumentId}")
                if (readError != null) {
                    return readError
                }
                val instrumentId = request.path.removePrefix("/api/v1/market-data/bars/").trimEnd('/')
                val result = api.intradayBarsWithStatus(
                    instrumentId = instrumentId,
                    interval = queryValue(request.query, "interval"),
                    start = queryValue(request.query, "start"),
                    end = queryValue(request.query, "end")
                )
                PlatformHotPathResponse(status = if (result.found) 200 else 400, body = result.body)
            }
            request.path == "/api/v1/orders/current" && request.method == "GET" ->
                readOrdersResponse(request, "/api/v1/orders/current", openOnly = true)
            request.path == "/api/v1/orders/history" && request.method == "GET" ->
                readOrdersResponse(request, "/api/v1/orders/history", openOnly = false)
            request.path == "/api/v1/orders/fills" && request.method == "GET" ->
                readOrderFillsResponse(request, "/api/v1/orders/fills")
            else -> legacySetupRoutes.handle(request)
        }
    }

    private fun settlementReadResponse(
        request: PlatformHotPathRequest,
        route: String,
        read: (String) -> PlatformHotPathResponse
    ): PlatformHotPathResponse {
        val readError = apiV1ReadErrorResponse(request, route)
        if (readError != null) {
            return readError
        }
        val scenarioRunId = request.path.removePrefix(route.removeSuffix("{scenarioRunId}")).trimEnd('/')
        return read(scenarioRunId)
    }

    private fun readOrdersResponse(request: PlatformHotPathRequest, route: String, openOnly: Boolean): PlatformHotPathResponse {
        val participantId = queryValue(request.query, "participantId")
        val boundaryError = boundary.checkParticipantRead(request.headers, route, participantId)
        if (boundaryError != null) {
            return PlatformHotPathResponse(
                boundaryError.status,
                boundary.toErrorJson(boundaryError, correlationId(request.headers))
            )
        }
        return PlatformHotPathResponse(
            status = 200,
            body = api.ownOrders(
                participantId = participantId,
                openOnly = openOnly,
                instrumentId = queryValue(request.query, "instrumentId"),
                limit = boundedQueryLimit(queryValue(request.query, "limit"), defaultValue = 50)
            )
        )
    }

    private fun readOrderFillsResponse(request: PlatformHotPathRequest, route: String): PlatformHotPathResponse {
        val participantId = queryValue(request.query, "participantId")
        val boundaryError = boundary.checkParticipantRead(request.headers, route, participantId)
        if (boundaryError != null) {
            return PlatformHotPathResponse(
                boundaryError.status,
                boundary.toErrorJson(boundaryError, correlationId(request.headers))
            )
        }
        return PlatformHotPathResponse(
            status = 200,
            body = api.ownExecutions(
                participantId = participantId,
                instrumentId = queryValue(request.query, "instrumentId"),
                runId = queryValue(request.query, "runId"),
                limit = boundedQueryLimit(queryValue(request.query, "limit"), defaultValue = 50)
            )
        )
    }

    internal fun handleHotPathRequestAsync(request: PlatformHotPathRequest): CompletableFuture<PlatformHotPathResponse?> {
        if (
            request.path in apiV1OrderMutationRoutes &&
            request.method == "POST" &&
            commandProcessingMode == CommandProcessingMode.StreamAck
        ) {
            return handleApiV1MutationResponseAsync(request, request.path)
                .thenApply<PlatformHotPathResponse?> { it }
        }
        return CompletableFuture.completedFuture(handleHotPathRequest(request))
    }

    internal fun handleStreamIngressSubmitAsync(body: String): CompletableFuture<PlatformHotPathResponse> {
        return streamIngressSubmitHandler.handle(body)
    }

    private fun simpleErrorJson(error: String, message: String? = null): String {
        return if (message == null) {
            JsonCodec.writeObject("error" to error)
        } else {
            JsonCodec.writeObject("error" to error, "message" to message)
        }
    }


    private fun runtimeUnavailableJson(ex: Exception): String {
        return simpleErrorJson("runtime unavailable", ex.message ?: "unknown")
    }

    private fun readRequestBody(exchange: HttpExchange): String? {
        val buffer = ByteArray(DEFAULT_BODY_BUFFER_BYTES)
        val out = ByteArrayOutputStream()
        var total = 0
        while (true) {
            val read = exchange.requestBody.read(buffer)
            if (read < 0) {
                return out.toString(Charsets.UTF_8.name())
            }
            total += read
            if (total > maxRequestBodyBytes) {
                adminSessionAuth.writeJson(exchange, 413, JsonCodec.writeObject("error" to "request body too large", "maxBytes" to maxRequestBodyBytes))
                return null
            }
            out.write(buffer, 0, read)
        }
    }

    private fun correlationId(exchange: HttpExchange): String {
        return exchange.requestHeaders["X-Correlation-Id"]?.firstOrNull() ?: ""
    }

    private fun correlationId(headers: Headers): String {
        return headers["X-Correlation-Id"]?.firstOrNull() ?: ""
    }

    private fun participantId(headers: Headers): String {
        return headers["X-Participant-Id"]?.firstOrNull() ?: ""
    }

    private fun allowApiV1Read(exchange: HttpExchange, route: String): Boolean {
        val boundaryError = boundary.checkRead(exchange.requestHeaders, route)
        if (boundaryError != null) {
            adminSessionAuth.writeJson(exchange, boundaryError.status, boundary.toErrorJson(boundaryError, correlationId(exchange.requestHeaders)))
            return false
        }
        return true
    }

    private fun allowApiV1Write(exchange: HttpExchange, route: String): Boolean {
        val boundaryError = boundary.checkWrite(exchange.requestHeaders, route)
        if (boundaryError != null) {
            adminSessionAuth.writeJson(exchange, boundaryError.status, boundary.toErrorJson(boundaryError, correlationId(exchange.requestHeaders)))
            return false
        }
        return true
    }

    private fun apiV1ReadErrorResponse(request: PlatformHotPathRequest, route: String): PlatformHotPathResponse? {
        val boundaryError = boundary.checkRead(request.headers, route) ?: return null
        return PlatformHotPathResponse(
            boundaryError.status,
            boundary.toErrorJson(boundaryError, correlationId(request.headers))
        )
    }

    private fun apiV1WriteErrorResponse(request: PlatformHotPathRequest, route: String): PlatformHotPathResponse? {
        val boundaryError = boundary.checkWrite(request.headers, route) ?: return null
        return PlatformHotPathResponse(
            boundaryError.status,
            boundary.toErrorJson(boundaryError, correlationId(request.headers))
        )
    }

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

    /**
     * These routes call the engine directly. When the engine gets its orders from the log, an order that came in
     * beside the log would be gone after a restart.
     */
    private fun allowDirectOrderRoute(exchange: HttpExchange): Boolean {
        if (commandProcessingMode == CommandProcessingMode.StreamAck) {
            adminSessionAuth.writeJson(exchange, 403, simpleErrorJson("orders go through the log; use /api/v1${exchange.requestURI.path}"))
            return false
        }
        return allowLegacyMutationRoute(exchange)
    }

    private fun allowLegacyMutationRoute(exchange: HttpExchange): Boolean {
        if (!legacyMutationRoutesEnabled) {
            adminSessionAuth.writeJson(exchange, 403, simpleErrorJson("legacy mutation route disabled"))
            return false
        }
        when (internalHttpExposureMode) {
            InternalHttpExposureMode.Disabled -> {
                exchange.sendResponseHeaders(404, -1)
                exchange.close()
                return false
            }
            InternalHttpExposureMode.LocalOnly -> {
                if (!isLoopback(exchange.remoteAddress.address?.hostAddress)) {
                    adminSessionAuth.writeJson(
                        exchange,
                        403,
                        JsonCodec.writeObject(
                            "error" to "legacy mutation route requires loopback access",
                            "mode" to "local"
                        )
                    )
                    return false
                }
            }
            InternalHttpExposureMode.Enabled -> Unit
        }
        val internalMarker = exchange.requestHeaders[LEGACY_INTERNAL_ROUTE_HEADER]?.firstOrNull()
        if (internalMarker != "true") {
            adminSessionAuth.writeJson(
                exchange,
                403,
                JsonCodec.writeObject(
                    "error" to "legacy mutation route requires internal marker",
                    "header" to LEGACY_INTERNAL_ROUTE_HEADER
                )
            )
            return false
        }
        return true
    }

    private fun handleApiV1Mutation(
        exchange: HttpExchange,
        route: String,
        presetBody: String? = null,
        boundaryPrechecked: Boolean = false,
        operation: (String) -> String
    ) {
        val started = System.nanoTime()
        try {
            handleApiV1MutationMeasured(exchange, route, presetBody, boundaryPrechecked, operation)
        } finally {
            HotPathMetrics.record("api.mutation.total", System.nanoTime() - started)
        }
    }

    private fun handleApiV1MutationMeasured(
        exchange: HttpExchange,
        route: String,
        presetBody: String? = null,
        boundaryPrechecked: Boolean = false,
        operation: (String) -> String
    ) {
        if (exchange.requestMethod != "POST") {
            adminSessionAuth.methodNotAllowed(exchange)
            return
        }

        val violation = if (boundaryPrechecked) {
            null
        } else {
            HotPathMetrics.time("api.boundary.checkWrite") {
                boundary.checkWrite(exchange.requestHeaders, route)
            }
        }
        if (violation != null) {
            adminSessionAuth.writeJson(exchange, violation.status, boundary.toErrorJson(violation, correlationId(exchange)))
            return
        }

        val clientId = boundary.clientId(exchange.requestHeaders).orEmpty()
        val idempotencyKey = boundary.idempotencyKey(exchange.requestHeaders).orEmpty()
        val correlationId = correlationId(exchange)
        val body = presetBody ?: (HotPathMetrics.time("api.readRequestBody") {
            readRequestBody(exchange)
        } ?: return)
        val validation = HotPathMetrics.time("api.command.validate") {
            PlatformCommandParsers.parseAndValidateApiV1Command(route, body)
        }
        val parsedBody = when (validation) {
            is ApiV1CommandValidation.Invalid -> {
                adminSessionAuth.writeJson(exchange, 400, boundary.toErrorJson(BoundaryError(400, "VALIDATION_ERROR", validation.error), correlationId))
                return
            }
            is ApiV1CommandValidation.Valid -> validation.json
        }
        val identityViolation = HotPathMetrics.time("api.boundary.checkOrderMutationIdentity") {
            boundary.checkOrderMutationIdentity(exchange.requestHeaders, parsedBody)
        }
        if (identityViolation != null) {
            adminSessionAuth.writeJson(exchange, identityViolation.status, boundary.toErrorJson(identityViolation, correlationId))
            return
        }

        if (commandProcessingMode == CommandProcessingMode.StreamAck) {
            handleStreamAckMutation(exchange, route, clientId, participantId(exchange.requestHeaders), idempotencyKey, correlationId, body)
            return
        }

        if (route == "/api/v1/orders/submit" && !api.instrumentCurrencyMatches(body)) {
            adminSessionAuth.writeJson(exchange, 400, boundary.toErrorJson(BoundaryError(400, "CURRENCY_MISMATCH", "currency differs from instrument quote currency"), correlationId))
            return
        }

        val riskRequest = accountRiskRequest(clientId, route, idempotencyKey, correlationId, body, null, parsedBody)
        val breakerViolation = HotPathMetrics.time("api.commandCircuitBreaker.check") {
            commandCircuitBreakerViolation(riskRequest)
        }
        if (breakerViolation != null) {
            recordGuardrailRejection("command-circuit-breaker", riskRequest, breakerViolation)
            adminSessionAuth.writeJson(exchange, breakerViolation.status, boundary.toErrorJson(breakerViolation, correlationId))
            return
        }

        val collarViolation = HotPathMetrics.time("api.instrumentPriceCollar.check") {
            instrumentPriceCollarViolation(riskRequest)
        }
        if (collarViolation != null) {
            recordGuardrailRejection("instrument-price-collar", riskRequest, collarViolation)
            adminSessionAuth.writeJson(exchange, collarViolation.status, boundary.toErrorJson(collarViolation, correlationId))
            return
        }

        val riskViolation = HotPathMetrics.time("api.accountRisk.check") {
            accountRiskViolation(riskRequest)
        }
        if (riskViolation != null) {
            adminSessionAuth.writeJson(exchange, riskViolation.status, boundary.toErrorJson(riskViolation, correlationId))
            return
        }

        val reservation = try {
            HotPathMetrics.time("api.commandCapture.reserve") {
                commandCaptureStore.reserveReceived(clientId, route, idempotencyKey, correlationId, body)
            }
        } catch (ex: Exception) {
            val errorClass = ex::class.simpleName ?: "Exception"
            val errorMessage = ex.message ?: "unknown"
            System.err.println(
                "command_capture_unavailable route=$route clientId=$clientId idempotencyKey=$idempotencyKey correlationId=$correlationId errorClass=$errorClass message=${JsonCodec.escapeString(errorMessage)}"
            )
            adminSessionAuth.writeJson(
                exchange,
                503,
                simpleErrorJson("command capture unavailable", errorMessage)
            )
            return
        }
        if (!reservation.accepted) {
            writeDuplicateCommandReservation(exchange, clientId, route, idempotencyKey, reservation.existingCommandStatus, correlationId)
            return
        }

        val abuseViolation = HotPathMetrics.time("api.abuse.allow") {
            abuseProtectionHook.allow(clientId, route)
        }
        if (abuseViolation != null) {
            HotPathMetrics.time("api.commandCapture.markFailed") {
                commandCaptureStore.markFailed(clientId, route, idempotencyKey, abuseViolation.status, abuseViolation.code, abuseViolation.message)
            }
            adminSessionAuth.writeJson(exchange, abuseViolation.status, boundary.toErrorJson(abuseViolation, correlationId))
            return
        }

        val cached = HotPathMetrics.time("api.idempotency.find") {
            idempotencyStore.find(clientId, route, idempotencyKey)
        }
        if (cached != null) {
            HotPathMetrics.time("api.commandCapture.markCompleted") {
                commandCaptureStore.markCompleted(clientId, route, idempotencyKey, cached.status, cached.payload)
            }
            HotPathMetrics.time("api.writeResponse") {
                adminSessionAuth.writeJson(exchange, cached.status, cached.payload)
            }
            return
        }

        try {
            val payload = HotPathMetrics.time("api.operation") {
                operation(body)
            }
            abuseProtectionHook.observe(clientId, route, 200, rejectCode(payload))
            HotPathMetrics.time("api.idempotency.save") {
                rememberIdempotentResult(exchange, route, 200, payload)
            }
            HotPathMetrics.time("api.commandCapture.markCompleted") {
                commandCaptureStore.markCompleted(clientId, route, idempotencyKey, 200, payload)
            }
            HotPathMetrics.time("api.writeResponse") {
                adminSessionAuth.writeJson(exchange, 200, payload)
            }
        } catch (ex: Exception) {
            val errorClass = ex::class.simpleName ?: "Exception"
            val errorMessage = ex.message ?: "unknown"
            System.err.println(
                "runtime_unavailable route=$route clientId=$clientId idempotencyKey=$idempotencyKey correlationId=$correlationId errorClass=$errorClass message=${JsonCodec.escapeString(errorMessage)}"
            )
            HotPathMetrics.time("api.commandCapture.markFailed") {
                commandCaptureStore.markFailed(clientId, route, idempotencyKey, 503, errorClass, errorMessage)
            }
            adminSessionAuth.writeJson(exchange, 503, simpleErrorJson("runtime unavailable", errorMessage))
        }
    }

    private fun handleApiV1MutationResponse(
        request: PlatformHotPathRequest,
        route: String,
        operation: (String) -> String
    ): PlatformHotPathResponse {
        val started = System.nanoTime()
        try {
            return handleApiV1MutationMeasuredResponse(request, route, operation)
        } finally {
            HotPathMetrics.record("api.mutation.total", System.nanoTime() - started)
        }
    }

    private fun handleApiV1MutationMeasuredResponse(
        request: PlatformHotPathRequest,
        route: String,
        operation: (String) -> String
    ): PlatformHotPathResponse {
        val prepared = when (val result = prepareApiV1MutationRequest(request, route)) {
            is PreparedApiV1MutationResult.Prepared -> result.request
            is PreparedApiV1MutationResult.Rejected -> return result.response
        }
        val clientId = prepared.clientId
        val participantId = prepared.participantId
        val idempotencyKey = prepared.idempotencyKey
        val correlationId = prepared.correlationId
        val body = prepared.body

        if (commandProcessingMode == CommandProcessingMode.StreamAck) {
            return handleStreamAckMutationResponse(route, clientId, participantId, idempotencyKey, correlationId, body)
                .get()
        }

        if (route == "/api/v1/orders/submit" && !api.instrumentCurrencyMatches(body)) {
            return PlatformHotPathResponse(
                400, boundary.toErrorJson(BoundaryError(400, "CURRENCY_MISMATCH", "currency differs from instrument quote currency"), correlationId)
            )
        }

        val riskRequest = accountRiskRequest(clientId, route, idempotencyKey, correlationId, body, null, prepared.parsedBody)
        val breakerViolation = HotPathMetrics.time("api.commandCircuitBreaker.check") {
            commandCircuitBreakerViolation(riskRequest)
        }
        if (breakerViolation != null) {
            recordGuardrailRejection("command-circuit-breaker", riskRequest, breakerViolation)
            return PlatformHotPathResponse(breakerViolation.status, boundary.toErrorJson(breakerViolation, correlationId))
        }

        val collarViolation = HotPathMetrics.time("api.instrumentPriceCollar.check") {
            instrumentPriceCollarViolation(riskRequest)
        }
        if (collarViolation != null) {
            recordGuardrailRejection("instrument-price-collar", riskRequest, collarViolation)
            return PlatformHotPathResponse(collarViolation.status, boundary.toErrorJson(collarViolation, correlationId))
        }

        val riskViolation = HotPathMetrics.time("api.accountRisk.check") {
            accountRiskViolation(riskRequest)
        }
        if (riskViolation != null) {
            return PlatformHotPathResponse(riskViolation.status, boundary.toErrorJson(riskViolation, correlationId))
        }

        val reservation = try {
            HotPathMetrics.time("api.commandCapture.reserve") {
                commandCaptureStore.reserveReceived(clientId, route, idempotencyKey, correlationId, body)
            }
        } catch (ex: Exception) {
            val errorClass = ex::class.simpleName ?: "Exception"
            val errorMessage = ex.message ?: "unknown"
            System.err.println(
                "command_capture_unavailable route=$route clientId=$clientId idempotencyKey=$idempotencyKey correlationId=$correlationId errorClass=$errorClass message=${JsonCodec.escapeString(errorMessage)}"
            )
            return PlatformHotPathResponse(503, simpleErrorJson("command capture unavailable", errorMessage))
        }
        if (!reservation.accepted) {
            return duplicateCommandReservationResponse(clientId, route, idempotencyKey, reservation.existingCommandStatus, correlationId)
        }

        val abuseViolation = HotPathMetrics.time("api.abuse.allow") {
            abuseProtectionHook.allow(clientId, route)
        }
        if (abuseViolation != null) {
            HotPathMetrics.time("api.commandCapture.markFailed") {
                commandCaptureStore.markFailed(clientId, route, idempotencyKey, abuseViolation.status, abuseViolation.code, abuseViolation.message)
            }
            return PlatformHotPathResponse(abuseViolation.status, boundary.toErrorJson(abuseViolation, correlationId))
        }

        val cached = HotPathMetrics.time("api.idempotency.find") {
            idempotencyStore.find(clientId, route, idempotencyKey)
        }
        if (cached != null) {
            HotPathMetrics.time("api.commandCapture.markCompleted") {
                commandCaptureStore.markCompleted(clientId, route, idempotencyKey, cached.status, cached.payload)
            }
            return PlatformHotPathResponse(cached.status, cached.payload)
        }

        return try {
            val payload = HotPathMetrics.time("api.operation") {
                operation(body)
            }
            abuseProtectionHook.observe(clientId, route, 200, rejectCode(payload))
            HotPathMetrics.time("api.idempotency.save") {
                idempotencyStore.save(
                    clientId,
                    route,
                    idempotencyKey,
                    IdempotencyResult(200, payload),
                    idempotencyRetentionPolicy.ttlFor(route)
                )
            }
            HotPathMetrics.time("api.commandCapture.markCompleted") {
                commandCaptureStore.markCompleted(clientId, route, idempotencyKey, 200, payload)
            }
            PlatformHotPathResponse(200, payload)
        } catch (ex: Exception) {
            val errorClass = ex::class.simpleName ?: "Exception"
            val errorMessage = ex.message ?: "unknown"
            System.err.println(
                "runtime_unavailable route=$route clientId=$clientId idempotencyKey=$idempotencyKey correlationId=$correlationId errorClass=$errorClass message=${JsonCodec.escapeString(errorMessage)}"
            )
            HotPathMetrics.time("api.commandCapture.markFailed") {
                commandCaptureStore.markFailed(clientId, route, idempotencyKey, 503, errorClass, errorMessage)
            }
            PlatformHotPathResponse(503, simpleErrorJson("runtime unavailable", errorMessage))
        }
    }

    private fun handleApiV1MutationResponseAsync(
        request: PlatformHotPathRequest,
        route: String
    ): CompletableFuture<PlatformHotPathResponse> {
        val started = System.nanoTime()
        return try {
            handleApiV1MutationMeasuredResponseAsync(request, route)
                .whenComplete { _, _ -> HotPathMetrics.record("api.mutation.total", System.nanoTime() - started) }
        } catch (ex: Exception) {
            HotPathMetrics.record("api.mutation.total", System.nanoTime() - started)
            CompletableFuture.failedFuture(ex)
        }
    }

    private fun handleApiV1MutationMeasuredResponseAsync(
        request: PlatformHotPathRequest,
        route: String
    ): CompletableFuture<PlatformHotPathResponse> {
        val prepared = when (val result = prepareApiV1MutationRequest(request, route)) {
            is PreparedApiV1MutationResult.Prepared -> result.request
            is PreparedApiV1MutationResult.Rejected -> return CompletableFuture.completedFuture(result.response)
        }
        return handleStreamAckMutationResponse(
            prepared.route,
            prepared.clientId,
            prepared.participantId,
            prepared.idempotencyKey,
            prepared.correlationId,
            prepared.body
        )
    }

    private fun prepareApiV1MutationRequest(
        request: PlatformHotPathRequest,
        route: String
    ): PreparedApiV1MutationResult {
        if (request.method != "POST") {
            return PreparedApiV1MutationResult.Rejected(methodNotAllowedResponse())
        }
        if (request.body.toByteArray().size > maxRequestBodyBytes) {
            return PreparedApiV1MutationResult.Rejected(
                PlatformHotPathResponse(
                    413,
                    JsonCodec.writeObject("error" to "request body too large", "maxBytes" to maxRequestBodyBytes)
                )
            )
        }

        val violation = HotPathMetrics.time("api.boundary.checkWrite") {
            boundary.checkWrite(request.headers, route)
        }
        val correlationId = correlationId(request.headers)
        if (violation != null) {
            return PreparedApiV1MutationResult.Rejected(
                PlatformHotPathResponse(violation.status, boundary.toErrorJson(violation, correlationId))
            )
        }

        val clientId = boundary.clientId(request.headers).orEmpty()
        val idempotencyKey = boundary.idempotencyKey(request.headers).orEmpty()
        val body = request.body
        val validation = HotPathMetrics.time("api.command.validate") {
            PlatformCommandParsers.parseAndValidateApiV1Command(route, body)
        }
        val parsedBody = when (validation) {
            is ApiV1CommandValidation.Invalid -> {
                return PreparedApiV1MutationResult.Rejected(
                    PlatformHotPathResponse(
                        400,
                        boundary.toErrorJson(BoundaryError(400, "VALIDATION_ERROR", validation.error), correlationId)
                    )
                )
            }
            is ApiV1CommandValidation.Valid -> validation.json
        }
        val identityViolation = HotPathMetrics.time("api.boundary.checkOrderMutationIdentity") {
            boundary.checkOrderMutationIdentity(request.headers, parsedBody)
        }
        if (identityViolation != null) {
            return PreparedApiV1MutationResult.Rejected(
                PlatformHotPathResponse(identityViolation.status, boundary.toErrorJson(identityViolation, correlationId))
            )
        }

        return PreparedApiV1MutationResult.Prepared(
            PreparedApiV1Mutation(
                route = route,
                clientId = clientId,
                participantId = participantId(request.headers),
                idempotencyKey = idempotencyKey,
                correlationId = correlationId,
                body = body,
                parsedBody = parsedBody
            )
        )
    }

    private fun handleStreamAckMutation(
        exchange: HttpExchange,
        route: String,
        clientId: String,
        participantId: String,
        idempotencyKey: String,
        correlationId: String,
        body: String
    ) {
        try {
            val response = handleStreamAckMutationResponse(route, clientId, participantId, idempotencyKey, correlationId, body).get()
            HotPathMetrics.time("api.streamAck.writeResponse") {
                adminSessionAuth.writeJson(exchange, response.status, response.body)
            }
        } catch (ex: Exception) {
            adminSessionAuth.writeJson(exchange, 503, simpleErrorJson("stream command publish unavailable", rootMessage(ex)))
        }
    }

    private fun handleStreamAckMutationResponse(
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
        val riskRequest = accountRiskRequest(clientId, route, idempotencyKey, correlationId, body, envelope, json)
        val breakerViolation = HotPathMetrics.time("api.streamAck.commandCircuitBreaker") {
            commandCircuitBreakerViolation(riskRequest)
        }
        if (breakerViolation != null) {
            recordGuardrailRejection("command-circuit-breaker", riskRequest, breakerViolation)
            return refused(breakerViolation)
        }

        val collarViolation = HotPathMetrics.time("api.streamAck.instrumentPriceCollar") {
            instrumentPriceCollarViolation(riskRequest)
        }
        if (collarViolation != null) {
            recordGuardrailRejection("instrument-price-collar", riskRequest, collarViolation)
            return refused(collarViolation)
        }

        val riskViolation = HotPathMetrics.time("api.streamAck.accountRisk") {
            accountRiskViolation(riskRequest)
        }
        if (riskViolation != null) return refused(riskViolation)

        val abuseViolation = HotPathMetrics.time("api.streamAck.abuse") {
            abuseProtectionHook.allow(clientId, route)
        }
        if (abuseViolation != null) return refused(abuseViolation)

        val streamBackpressure = HotPathMetrics.time("api.streamAck.backpressure") {
            streamCommandBackpressure()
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
                recordGuardrailRejection(if (unauthorized) "authorization" else "reference-data", riskRequest, violation)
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

    private fun accountRiskViolation(request: AccountRiskCheckRequest): BoundaryError? {
        return accountRiskCheck.evaluate(request).toBoundaryError()
    }

    private fun commandCircuitBreakerViolation(request: AccountRiskCheckRequest): BoundaryError? {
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

    private fun instrumentPriceCollarViolation(request: AccountRiskCheckRequest): BoundaryError? {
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

    private fun recordGuardrailRejection(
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

    private fun accountRiskRequest(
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

    private fun writeDuplicateCommandReservation(
        exchange: HttpExchange,
        clientId: String,
        route: String,
        idempotencyKey: String,
        status: CommandStatusView?,
        correlationId: String
    ) {
        if (status?.status == CommandLogStatus.COMPLETED && status.responseStatus > 0) {
            idempotencyStore.save(
                clientId,
                route,
                idempotencyKey,
                IdempotencyResult(status.responseStatus, status.responsePayloadJson),
                idempotencyRetentionPolicy.ttlFor(route)
            )
            adminSessionAuth.writeJson(exchange, status.responseStatus, status.responsePayloadJson)
            return
        }
        val cached = idempotencyStore.find(clientId, route, idempotencyKey)
        if (cached != null) {
            adminSessionAuth.writeJson(exchange, cached.status, cached.payload)
            return
        }
        adminSessionAuth.writeJson(
            exchange,
            409,
            boundary.toErrorJson(
                BoundaryError(
                    409,
                    "COMMAND_ALREADY_IN_PROGRESS",
                    "command is already received or processing"
                ),
                correlationId
            )
        )
    }

    private fun duplicateCommandReservationResponse(
        clientId: String,
        route: String,
        idempotencyKey: String,
        status: CommandStatusView?,
        correlationId: String
    ): PlatformHotPathResponse {
        if (status?.status == CommandLogStatus.COMPLETED && status.responseStatus > 0) {
            idempotencyStore.save(
                clientId,
                route,
                idempotencyKey,
                IdempotencyResult(status.responseStatus, status.responsePayloadJson),
                idempotencyRetentionPolicy.ttlFor(route)
            )
            return PlatformHotPathResponse(status.responseStatus, status.responsePayloadJson)
        }
        val cached = idempotencyStore.find(clientId, route, idempotencyKey)
        if (cached != null) {
            return PlatformHotPathResponse(cached.status, cached.payload)
        }
        return PlatformHotPathResponse(
            409,
            boundary.toErrorJson(
                BoundaryError(
                    409,
                    "COMMAND_ALREADY_IN_PROGRESS",
                    "command is already received or processing"
                ),
                correlationId
            )
        )
    }

    private fun handleCancelByClientOrder(exchange: HttpExchange) {
        if (exchange.requestMethod != "POST") {
            adminSessionAuth.methodNotAllowed(exchange)
            return
        }
        val boundaryViolation = HotPathMetrics.time("api.boundary.checkWrite") {
            boundary.checkWrite(exchange.requestHeaders, "/api/v1/orders/cancel")
        }
        if (boundaryViolation != null) {
            adminSessionAuth.writeJson(exchange, boundaryViolation.status, boundary.toErrorJson(boundaryViolation, correlationId(exchange)))
            return
        }
        val requestBody = readRequestBody(exchange) ?: return
        val request = try {
            JsonCodec.parseObject(requestBody)
        } catch (_: IllegalArgumentException) {
            adminSessionAuth.writeJson(
                exchange,
                400,
                boundary.toErrorJson(
                    BoundaryError(400, "VALIDATION_ERROR", "invalid json payload"),
                    correlationId(exchange)
                )
            )
            return
        }
        val correlationId = correlationId(exchange)
        val participantId = request.string("participantId")
        val clientOrderId = request.string("clientOrderId")
        if (participantId.isBlank() || clientOrderId.isBlank()) {
            val missing = if (participantId.isBlank()) "participantId" else "clientOrderId"
            adminSessionAuth.writeJson(
                exchange,
                400,
                boundary.toErrorJson(
                    BoundaryError(400, "VALIDATION_ERROR", "missing required field: $missing"),
                    correlationId
                )
            )
            return
        }
        val resolved = api.findOrderByClientOrderId(participantId, clientOrderId, request.string("runId").ifBlank { null })
        if (resolved == null || resolved.runId.isBlank() || resolved.venueSessionId.isBlank()) {
            adminSessionAuth.writeJson(exchange, 404, simpleErrorJson("client order not found"))
            return
        }
        val synthesizedCancelBody = JsonCodec.writeObject(
            "commandId" to request.string("commandId"),
            "traceId" to request.string("traceId"),
            "causationId" to request.string("causationId"),
            "correlationId" to request.string("correlationId"),
            "actorId" to request.string("actorId"),
            "occurredAt" to request.string("occurredAt").ifBlank { java.time.Instant.now().toString() },
            "orderId" to resolved.orderId,
            "reason" to request.string("reason"),
            "runId" to resolved.runId,
            "venueSessionId" to resolved.venueSessionId,
            "instrumentId" to resolved.instrumentId,
            "participantId" to resolved.participantId,
            "accountId" to resolved.accountId,
            "clientOrderId" to clientOrderId
        )
        handleApiV1Mutation(exchange, "/api/v1/orders/cancel", presetBody = synthesizedCancelBody, boundaryPrechecked = true) { body ->
            api.cancelOrder(body)
        }
    }

    private fun handleCommandStatusLookup(exchange: HttpExchange) {
        if (exchange.requestMethod != "GET") {
            adminSessionAuth.methodNotAllowed(exchange)
            return
        }
        if (!allowApiV1Read(exchange, "/api/v1/commands/{commandId}")) {
            return
        }
        val commandId = exchange.requestURI.path.removePrefix("/api/v1/commands/").trim('/')
        if (commandId.isBlank()) {
            adminSessionAuth.writeJson(exchange, 404, simpleErrorJson("command not found"))
            return
        }
        val status = commandStatus(commandId)
        if (status == null) {
            adminSessionAuth.writeJson(exchange, 404, simpleErrorJson("command not found"))
            return
        }
        val scopeError = commandStatusReadScopeError(exchange.requestHeaders, status)
        if (scopeError != null) {
            adminSessionAuth.writeJson(exchange, scopeError.status, boundary.toErrorJson(scopeError, correlationId(exchange.requestHeaders)))
            return
        }
        adminSessionAuth.writeJson(exchange, 200, CommandStatusResponse.statusJson(status))
    }

    private fun commandStatusLookupResponse(request: PlatformHotPathRequest): PlatformHotPathResponse {
        if (request.method != "GET") {
            return methodNotAllowedResponse()
        }
        val readError = apiV1ReadErrorResponse(request, "/api/v1/commands/{commandId}")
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
            api.canonicalCommandResult(commandId)?.let { result ->
                return result.toStatusView().withReadScopeFrom(capturedStatus)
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

    private fun rememberIdempotentResult(exchange: HttpExchange, route: String, status: Int, payload: String) {
        val clientId = boundary.clientId(exchange.requestHeaders) ?: return
        val idempotencyKey = boundary.idempotencyKey(exchange.requestHeaders) ?: return
        idempotencyStore.save(
            clientId,
            route,
            idempotencyKey,
            IdempotencyResult(status, payload),
            idempotencyRetentionPolicy.ttlFor(route)
        )
    }

    private fun rejectCode(payload: String): String? {
        if (!payload.contains("\"rejected\"")) return null
        return JsonCodec.parseLegacyObjectOrEmpty(payload).obj("rejected").string("code").ifBlank { null }
    }

    // Account-risk/circuit-breaker/price-collar admin routes and protective-control
    // audit logging live in RiskGuardrailGateway.kt (see field above). The inline
    // hot-path violation checks stay here — they move with OrderCommandDispatcher.


    private fun streamCommandBackpressure(): BoundaryError? {
        val health = streamCommandBackpressureSnapshot() ?: return null
        if (!health.available) {
            return BoundaryError(
                503,
                "STREAM_COMMAND_STREAM_UNAVAILABLE",
                "stream command intake rejected because ${health.streamName} is unavailable"
            )
        }
        if (
            streamCommandMaxStorageUtilization > 0.0 &&
            health.maxBytes > 0L &&
            health.storageUtilization >= streamCommandMaxStorageUtilization
        ) {
            return BoundaryError(
                429,
                "STREAM_COMMAND_BACKPRESSURE",
                "stream command intake rejected because storage utilization is ${health.storageUtilization}"
            )
        }
        val drainBackpressure = streamCommandDrainBackpressure()
        if (drainBackpressure != null) {
            return drainBackpressure
        }
        return null
    }

    private fun streamCommandDrainBackpressure(): BoundaryError? {
        val projectorLagCanGate =
            streamCommandDrainBackpressurePolicy == StreamCommandDrainBackpressurePolicy.ControlRoomFresh
        if (streamCommandMaxWorkerStreamLag <= 0L && (!projectorLagCanGate || streamCommandMaxProjectorLag <= 0L)) {
            return null
        }
        val snapshot = streamCommandDrainBackpressureSnapshot() ?: return null
        return snapshot.backpressure(
            maxWorkerStreamLag = streamCommandMaxWorkerStreamLag,
            maxProjectorLag = streamCommandMaxProjectorLag,
            policy = streamCommandDrainBackpressurePolicy
        )
    }

    private fun streamCommandDrainBackpressureSnapshot(): StreamCommandDrainBackpressureSnapshot? {
        return streamDrainBackpressureSnapshot?.snapshot
    }

    /**
     * The log is asked in the background, because it takes long to find out that it does not answer. Orders go by what it
     * said last, and only wait when that is old. If nothing new comes within two seconds, the log counts as away.
     */
    private fun streamCommandBackpressureSnapshot(): StreamCommandHealthSnapshot? {
        val healthCheck = streamCommandHealthCheck ?: return null
        val last = streamBackpressureSnapshot
        val ageMs = if (last == null) Long.MAX_VALUE else System.currentTimeMillis() - last.sampledAtMs
        if (last != null && ageMs < streamCommandBackpressureSampleMs) return last.snapshot
        val sampling = sampleStreamHealth(healthCheck)
        if (last != null && ageMs < streamCommandBackpressureSampleMs + STREAM_HEALTH_GRACE_MS) return last.snapshot
        return try {
            val patienceMs = sampling.startedAtMs + STREAM_HEALTH_PATIENCE_MS - System.currentTimeMillis()
            sampling.result.get(patienceMs.coerceAtLeast(0L), TimeUnit.MILLISECONDS)
        } catch (ex: Exception) {
            if (ex is InterruptedException) Thread.currentThread().interrupt()
            StreamCommandHealthSnapshot(
                available = false,
                streamName = streamCommandConfig.streamName,
                error = rootCause(ex).message ?: "no answer"
            )
        }
    }

    /** Starts asking the log, unless that is already under way. */
    private fun sampleStreamHealth(healthCheck: StreamCommandHealthCheck): StreamHealthSampling {
        val sampling = StreamHealthSampling(System.currentTimeMillis())
        streamHealthSampling.compareAndExchange(null, sampling)?.let { return it }
        streamHealthExecutor.execute {
            try {
                val snapshot = HotPathMetrics.time("api.streamAck.backpressureSnapshot") { healthCheck.snapshot() }
                streamBackpressureSnapshot = CachedStreamCommandHealthSnapshot(System.currentTimeMillis(), snapshot)
                sampling.result.complete(snapshot)
            } catch (ex: Throwable) {
                sampling.result.completeExceptionally(ex)
            } finally {
                streamHealthSampling.set(null)
            }
        }
        return sampling
    }

    private fun buildStreamCommandDrainBackpressureSampler(): StreamCommandDrainBackpressureSampler? {
        val projectorLagCanGate =
            streamCommandDrainBackpressurePolicy == StreamCommandDrainBackpressurePolicy.ControlRoomFresh
        if (streamCommandMaxWorkerStreamLag <= 0L && (!projectorLagCanGate || streamCommandMaxProjectorLag <= 0L)) {
            return null
        }
        val workerSources = if (streamCommandMaxWorkerStreamLag > 0L) {
            streamCommandBackpressureWorkerDurableNames().mapIndexedNotNull { index, durableName ->
                val partition = partitionFromDurableName(durableName) ?: index
                StreamCommandWorkerFactory.sourceForPartition(streamCommandConfig, partition, durableName)
                    as? StreamCommandTelemetrySource
            }
        } else {
            emptyList()
        }
        val projectionLagProvider: (() -> ProjectionLag?)? = if (projectorLagCanGate && streamCommandMaxProjectorLag > 0L) {
            { api.projectionLagUpTo(streamAckProjectionName, emptyList(), streamAckProjectionSource.configValue, streamCommandMaxProjectorLag) }
        } else {
            null
        }
        if (workerSources.isEmpty() && projectionLagProvider == null) {
            return null
        }
        return StreamCommandDrainBackpressureSampler(workerSources, projectionLagProvider)
    }

    private fun streamCommandBackpressureWorkerDurableNames(): List<String> {
        return streamCommandBackpressureWorkerDurableNames(
            config = streamCommandConfig,
            explicitDurables = streamCommandBackpressureWorkerDurables,
            workerCount = streamCommandBackpressureWorkerCount,
            workerPrefixRoot = streamCommandBackpressureWorkerPrefixRoot
        )
    }

    private fun partitionFromDurableName(durableName: String): Int? {
        val suffix = Regex("""-p(\d+)$""").find(durableName) ?: return null
        return suffix.groupValues[1].toIntOrNull()
    }

    // dbPoolStatsJson/streamCommandHealthJson/streamCommandWorkerStatsJson/
    // venueEventMaterializerStatsJson/marketDataProjectorStatusJson/orderLifecycleProjectorStatusJson
    // live in DiagnosticsGateway.kt; startStreamCommandWorkers/startCanonicalProjector/
    // startMarketDataProjector/startOrderLifecycleProjector/startVenueEventMaterializer/
    // projectorPartitions/streamWorkerPartitions live in RuntimeLoopStarter.kt (see fields above).


    private fun startStreamCommandDrainBackpressureSampler() {
        val sampler = streamCommandDrainBackpressureSampler ?: return
        if (!streamDrainBackpressureSamplerStarted.compareAndSet(false, true)) return
        thread(name = "reef-stream-drain-backpressure-sampler", isDaemon = true) {
            while (true) {
                try {
                    val sampled = HotPathMetrics.time("streamDrainBackpressure.sample") {
                        sampler.snapshot()
                    }
                    streamDrainBackpressureSnapshot = CachedStreamCommandDrainBackpressureSnapshot(
                        sampledAtMs = System.currentTimeMillis(),
                        snapshot = sampled
                    )
                } catch (ex: Exception) {
                    System.err.println(
                        "stream_drain_backpressure_sample_failed message=${ex.message ?: "unknown"}"
                    )
                }
                Thread.sleep(streamCommandDrainBackpressureSampleMs.coerceAtLeast(50L))
            }
        }
    }

}

private const val DEFAULT_BODY_BUFFER_BYTES = 8192

internal fun rootCause(failure: Throwable): Throwable {
    var current = failure
    while (
        current.cause != null &&
        (current is java.util.concurrent.CompletionException || current is java.util.concurrent.ExecutionException)
    ) {
        current = current.cause ?: return current
    }
    return current
}

internal fun rootMessage(failure: Throwable): String {
    return rootCause(failure).message ?: "unknown"
}

// Unlike queryLimit, this never lets an absent, non-positive, or
// caller-supplied huge limit reach a downstream query unbounded: some
// internal domain signatures (e.g. ordersForParticipant/
// executionsForParticipant) treat limit=0 as "no LIMIT clause at all",
// which is safe for trusted internal callers but not for a value taken
// directly off an external request's query string.
fun boundedQueryLimit(raw: String, defaultValue: Int, max: Int = 500): Int {
    val parsed = raw.toIntOrNull()
    if (parsed == null || parsed <= 0) return defaultValue
    return parsed.coerceAtMost(max)
}

// defaultBoundary/defaultAdminHttpAuth/defaultSettlementFactStore (composition-root
// wiring) live in PlatformHttpServerBootstrap.kt.

fun JsonDocument.requiredLong(key: String): Long {
    return string(key).toLongOrNull() ?: throw IllegalArgumentException("$key must be an integer")
}

fun JsonDocument.requiredInt(key: String): Int {
    return string(key).toIntOrNull() ?: throw IllegalArgumentException("$key must be an integer")
}

fun JsonDocument.boolean(key: String): Boolean {
    return string(key).equals("true", ignoreCase = true)
}

fun JsonDocument.booleanOrDefault(key: String, fallback: Boolean): Boolean {
    return if (has(key)) boolean(key) else fallback
}

data class ServerBoundaryDeps(
    val boundary: ExternalApiBoundary,
    val abuseProtectionHook: AbuseProtectionHook,
    val accountRiskCheck: AccountRiskCheck = AllowAllAccountRiskCheck(),
    val accountRiskControlStore: AccountRiskControlStore? = accountRiskCheck as? AccountRiskControlStore,
    val accountRiskDecisionLog: AccountRiskDecisionLog? = accountRiskCheck as? AccountRiskDecisionLog,
    val commandCircuitBreakerCheck: CommandCircuitBreakerCheck = AllowAllCommandCircuitBreakerCheck(),
    val commandCircuitBreakerStore: CommandCircuitBreakerStore? = commandCircuitBreakerCheck as? CommandCircuitBreakerStore,
    val instrumentPriceCollarCheck: InstrumentPriceCollarCheck = AllowAllInstrumentPriceCollarCheck(),
    val instrumentPriceCollarStore: InstrumentPriceCollarStore? = instrumentPriceCollarCheck as? InstrumentPriceCollarStore,
    val adminAuthService: AdminAuthService? = null,
    val adminIdentityService: AdminIdentityService? = null,
    val adminGitHubOAuthClient: AdminGitHubOAuthClient? = null,
    val settlementFactStore: SettlementFactStore? = null,
    val settlementObligationMaterializer: TradeSettlementObligationMaterializer? = null,
    val postTradeProfileResolver: PostTradeProfileResolver =
        PostTradeProfileResolver.envOnly(
            RuntimeEnv.string("POST_TRADE_PROFILE", DefaultPostTradeProfileId).trim().ifBlank { DefaultPostTradeProfileId },
            RuntimeEnv.int("POST_TRADE_POLICY_VERSION", DefaultPostTradePolicyVersion, min = 1)
        ),
    val scenarioRunPostTradeProfileLookup: (String) -> String? = { null },
    val venueSessionPostTradeProfileLookup: (String) -> String? = { null },
    val boundaryRejectionLog: BoundaryRejectionLog = NoopBoundaryRejectionLog(),
    val idempotencyStore: IdempotencyStore,
    val idempotencyRetentionPolicy: IdempotencyRetentionPolicy,
    val commandCaptureStore: CommandCaptureStore,
    val commandStatusLookup: CommandStatusLookup? = commandCaptureStore as? CommandStatusLookup,
    val streamCommandIntakeStore: StreamCommandIntakeStore? = null,
    val streamCommandPublisher: StreamCommandPublisher? = null,
    val streamCommandHealthCheck: StreamCommandHealthCheck? = streamCommandPublisher as? StreamCommandHealthCheck,
    val streamCommandConfig: StreamCommandConfig = StreamCommandConfig(),
    val streamCommandMarkPublishedMode: String = RuntimeEnv.string("STREAM_ACK_MARK_PUBLISHED_MODE", "sync"),
    val streamCommandMaxStorageUtilization: Double =
        RuntimeEnv.string("STREAM_ACK_MAX_STORAGE_UTILIZATION", "0.95").toDoubleOrNull()?.coerceIn(0.0, 1.0) ?: 0.95,
    val streamCommandBackpressureSampleMs: Long =
        RuntimeEnv.long("STREAM_ACK_BACKPRESSURE_SAMPLE_MS", 100L, min = 0L),
    val streamCommandMaxWorkerStreamLag: Long =
        RuntimeEnv.long("STREAM_ACK_MAX_WORKER_STREAM_LAG", 0L, min = 0L),
    val streamCommandMaxProjectorLag: Long =
        RuntimeEnv.long("STREAM_ACK_MAX_PROJECTOR_LAG", 0L, min = 0L),
    val streamCommandDrainBackpressurePolicy: StreamCommandDrainBackpressurePolicy =
        StreamCommandDrainBackpressurePolicy.fromConfig(
            RuntimeEnv.string(
                "STREAM_ACK_DRAIN_BACKPRESSURE_POLICY",
                StreamCommandDrainBackpressurePolicy.ControlRoomFresh.configValue
            )
        ),
    val streamCommandDrainBackpressureSampleMs: Long =
        RuntimeEnv.long("STREAM_ACK_DRAIN_BACKPRESSURE_SAMPLE_MS", 500L, min = 0L),
    val streamCommandBackpressureWorkerDurables: String =
        RuntimeEnv.string("STREAM_ACK_BACKPRESSURE_WORKER_DURABLES", ""),
    val streamCommandBackpressureWorkerCount: Int =
        RuntimeEnv.int(
            "STREAM_ACK_BACKPRESSURE_WORKER_COUNT",
            RuntimeEnv.int("STREAM_ACK_MARK_PUBLISHED_WORKERS", 1, min = 1),
            min = 1
        ),
    val streamCommandBackpressureWorkerPrefixRoot: String =
        RuntimeEnv.string("STREAM_ACK_BACKPRESSURE_WORKER_PREFIX_ROOT", "reef-stream-worker-w"),
    val commandProcessingMode: CommandProcessingMode = CommandProcessingMode.SyncResult
)

internal fun localDevAdminAuthBypassEnabled(lookup: (String) -> String? = { key -> System.getenv(key) }): Boolean {
    if (!RuntimeEnv.bool("LOCAL_DEV_ADMIN_AUTH_BYPASS", false, lookup)) return false
    val profile = listOf(
        "PLATFORM_RUNTIME_PROFILE",
        "REEF_ENV",
        "REEF_DEPLOYMENT_ENV",
        "DEPLOYMENT_ENV",
        "ENVIRONMENT",
        "APP_ENV",
        "PROFILE"
    ).firstNotNullOfOrNull { key -> lookup(key)?.trim()?.takeIf { it.isNotBlank() } }
        ?.lowercase()
        .orEmpty()
    return profile in localDeploymentProfiles
}
