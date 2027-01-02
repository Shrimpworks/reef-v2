package com.reef.platform.api

import com.reef.platform.application.admin.AdminAuthService
import com.reef.platform.application.admin.AdminGitHubOAuthClient
import com.reef.platform.application.admin.AdminIdentityService
import com.reef.platform.infrastructure.config.RuntimeEnv
import com.reef.platform.infrastructure.diagnostics.HotPathMetrics
import com.reef.platform.infrastructure.json.JsonCodec
import com.reef.platform.infrastructure.json.JsonDocument
import com.reef.platform.infrastructure.persistence.ProjectionStage
import com.reef.platform.infrastructure.persistence.RuntimeDataSources
import com.sun.net.httpserver.Headers
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors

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
    private val streamCommandMaxEngineLag: Long =
        RuntimeEnv.long("STREAM_ACK_MAX_ENGINE_LAG", 0L, min = 0L),
    streamCommandEngineDurablePrefix: String =
        RuntimeEnv.string("MATCHING_ENGINE_DIRECT_STREAM_DURABLE_PREFIX", "reef-engine-direct"),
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
    streamCommandPublishResponseTimeoutMs: Long =
        RuntimeEnv.long(
            "STREAM_ACK_PUBLISH_RESPONSE_TIMEOUT_MS",
            RuntimeEnv.long("STREAM_ACK_PUBLISH_ACK_TIMEOUT_MS", 2_000L, min = 1L),
            min = 1L
        ),
    private val streamAckProjectorEnabled: Boolean = RuntimeEnv.bool("STREAM_ACK_PROJECTOR_ENABLED", true),
    private val streamAckProjectionName: String = RuntimeEnv.string("STREAM_ACK_PROJECTION_NAME", "runtime-normalized-submit"),
    private val streamAckProjectionEventStream: String = RuntimeEnv.string("STREAM_ACK_PROJECTION_EVENT_STREAM", ""),
    private val streamAckProjectionStage: ProjectionStage =
        ProjectionStage.fromConfig(RuntimeEnv.string("STREAM_ACK_PROJECTION_STAGE", ProjectionStage.Full.configValue)),
    private val streamAckProjectorPartitions: String = RuntimeEnv.string("STREAM_ACK_PROJECTOR_PARTITIONS", "all"),
    streamAckProjectorBatchSize: Int = RuntimeEnv.int("STREAM_ACK_PROJECTOR_BATCH_SIZE", 250, min = 1),
    streamAckProjectorPollMs: Long = RuntimeEnv.long("STREAM_ACK_PROJECTOR_POLL_MS", 50L, min = 1L),
    private val venueEventMaterializerEnabled: Boolean = RuntimeEnv.bool("VENUE_EVENT_MATERIALIZER_ENABLED", false),
    private val venueEventMaterializerBatchSize: Int = RuntimeEnv.int("VENUE_EVENT_MATERIALIZER_BATCH_SIZE", 100, min = 1),
    venueEventMaterializerPollMs: Long = RuntimeEnv.long("VENUE_EVENT_MATERIALIZER_POLL_MS", 25L, min = 1L),
    venueEventMaterializerFetchTimeoutMs: Long =
        RuntimeEnv.long("VENUE_EVENT_MATERIALIZER_FETCH_TIMEOUT_MS", 200L, min = 1L),
    private val marketDataProjectorEnabled: Boolean = RuntimeEnv.bool("MARKET_DATA_PROJECTOR_ENABLED", false),
    marketDataProjectorProjectionName: String =
        RuntimeEnv.string("MARKET_DATA_PROJECTOR_PROJECTION_NAME", "market-data-top-of-book"),
    marketDataProjectorSourceProjectionName: String =
        RuntimeEnv.string("MARKET_DATA_PROJECTOR_SOURCE_PROJECTION_NAME", "runtime-normalized-venue-outcomes"),
    marketDataProjectorPollMs: Long =
        RuntimeEnv.long("MARKET_DATA_PROJECTOR_POLL_MS", 250L, min = 1L),
    marketDataProjectorBatchSize: Int =
        RuntimeEnv.int("MARKET_DATA_PROJECTOR_BATCH_SIZE", 500, min = 1),
    private val orderLifecycleProjectorEnabled: Boolean = RuntimeEnv.bool("ORDER_LIFECYCLE_PROJECTOR_ENABLED", false),
    downstreamProjectionInstrumentationEnabled: Boolean =
        RuntimeEnv.bool("PROJECTION_DOWNSTREAM_INSTRUMENTATION_ENABLED", false),
    orderLifecycleProjectorPollMs: Long =
        RuntimeEnv.long("ORDER_LIFECYCLE_PROJECTOR_POLL_MS", 250L, min = 1L),
    orderLifecycleProjectorBatchSize: Int =
        RuntimeEnv.int("ORDER_LIFECYCLE_PROJECTOR_BATCH_SIZE", 500, min = 1),
    orderLifecycleProjectorWorkers: Int =
        RuntimeEnv.int("ORDER_LIFECYCLE_PROJECTOR_WORKERS", 1, min = 1),
    private val commandProcessingMode: CommandProcessingMode = CommandProcessingMode.SyncResult,
    private val legacyMutationRoutesEnabled: Boolean = RuntimeEnv.bool("PLATFORM_LEGACY_MUTATION_ROUTES_ENABLED", false),
    localDevAdminAuthBypass: Boolean = localDevAdminAuthBypassEnabled(),
    private val internalHttpExposureMode: InternalHttpExposureMode = InternalHttpExposureMode.fromEnv(),
    localDevAdminUiBaseUrl: String? = localDevAdminUiBaseUrl()
) {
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
    private val streamCommandPublicationMarker =
        streamCommandPublicationMarker(streamCommandIntakeStore, streamCommandMarkPublishedMode, runtimeRole)
    private val guardrails =
        OrderGuardrails(accountRiskCheck, commandCircuitBreakerCheck, instrumentPriceCollarCheck, boundaryRejectionLog)
    private val intakePressure = StreamIntakePressure(
        api = api,
        streamCommandHealthCheck = streamCommandHealthCheck,
        streamCommandConfig = streamCommandConfig,
        streamCommandMaxStorageUtilization = streamCommandMaxStorageUtilization,
        streamCommandBackpressureSampleMs = streamCommandBackpressureSampleMs,
        streamCommandMaxEngineLag = streamCommandMaxEngineLag,
        streamCommandEngineDurablePrefix = streamCommandEngineDurablePrefix,
        streamCommandMaxProjectorLag = streamCommandMaxProjectorLag,
        streamCommandDrainBackpressurePolicy = streamCommandDrainBackpressurePolicy,
        streamCommandDrainBackpressureSampleMs = streamCommandDrainBackpressureSampleMs,
        streamAckProjectionName = streamAckProjectionName
    )
    private val streamAckIntake = StreamAckIntake(
        api = api,
        boundary = boundary,
        guardrails = guardrails,
        abuseProtectionHook = abuseProtectionHook,
        pressure = intakePressure,
        streamCommandIntakeStore = streamCommandIntakeStore,
        streamCommandPublisher = streamCommandPublisher,
        streamCommandConfig = streamCommandConfig,
        streamCommandPublicationMarker = streamCommandPublicationMarker,
        streamCommandMarkPublishedMode = streamCommandMarkPublishedMode,
        streamCommandPublishResponseTimeoutMs = streamCommandPublishResponseTimeoutMs
    )
    private val commandStatuses = CommandStatusReads(
        api, boundary, commandProcessingMode, commandStatusLookup, streamCommandIntakeStore, streamCommandPublicationMarker
    )
    private val runtimeLoopStarter = RuntimeLoopStarter(
        api = api,
        runtimeRole = runtimeRole,
        commandProcessingMode = commandProcessingMode,
        streamCommandConfig = streamCommandConfig,
        streamAckProjectorPartitions = streamAckProjectorPartitions,
        streamAckProjectionName = streamAckProjectionName,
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
        streamCommandMaxEngineLag = streamCommandMaxEngineLag,
        streamCommandMaxProjectorLag = streamCommandMaxProjectorLag,
        streamCommandDrainBackpressureSampleMs = streamCommandDrainBackpressureSampleMs,
        streamCommandMarkPublishedMode = streamCommandMarkPublishedMode,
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
            streamAckProjectionEventStream = streamAckProjectionEventStream,
            streamAckProjectionStage = streamAckProjectionStage
        ),
        api = api,
        runtimeLoopStarter = runtimeLoopStarter
    )
    private val legacySetupRoutes: PlatformLegacySetupRoutes by lazy {
        PlatformLegacySetupRoutes(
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
            riskGuardrailGateway = riskGuardrailGateway,
            diagnosticsGateway = diagnosticsGateway,
            healthJson = { api.health() },
            readiness = ::readiness,
            abuseStatsJson = { riskGuardrailGateway.abuseStatsJson(abuseProtectionHook.stats()) }
        )
    }
    private val adminGateway: AdminGateway by lazy {
        AdminGateway(api, adminSessionAuth, adminAccessGateway, adminDataRoutes)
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
        streamCommandMaxEngineLag = deps.streamCommandMaxEngineLag,
        streamCommandMaxProjectorLag = deps.streamCommandMaxProjectorLag,
        streamCommandDrainBackpressurePolicy = deps.streamCommandDrainBackpressurePolicy,
        streamCommandDrainBackpressureSampleMs = deps.streamCommandDrainBackpressureSampleMs,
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

        server.createContext("/", ::serve)
        server.start()
        startRuntimeLoops()
        println("platform-runtime role=${runtimeRole.configValue} listening on :$port")
        return server
    }

    internal fun startRuntimeLoops() {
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
            intakePressure.startStreamCommandDrainBackpressureSampler()
        }
    }

    private fun serve(exchange: HttpExchange) {
        val response = try {
            val body = HotPathMetrics.time("api.readRequestBody") { readRequestBody(exchange) }
            if (body == null) {
                requestTooLargeResponse(maxRequestBodyBytes)
            } else {
                handleHotPathRequest(
                    PlatformHotPathRequest(
                        method = exchange.requestMethod,
                        path = exchange.requestURI.path,
                        query = exchange.requestURI.rawQuery,
                        headers = exchange.requestHeaders,
                        remoteAddress = exchange.remoteAddress.address?.hostAddress,
                        body = body
                    )
                ) ?: notFoundResponse()
            }
        } catch (ex: Exception) {
            requestFailedResponse(ex)
        }
        HotPathMetrics.time("api.writeResponse") { writeResponse(exchange, response) }
    }

    private fun writeResponse(exchange: HttpExchange, response: PlatformHotPathResponse) {
        response.headers.forEach { (name, value) -> exchange.responseHeaders.add(name, value) }
        response.contentType?.let { exchange.responseHeaders.add("Content-Type", it) }
        val bytes = response.body.toByteArray()
        if (bytes.isEmpty()) {
            exchange.sendResponseHeaders(response.status, -1)
            exchange.close()
            return
        }
        exchange.sendResponseHeaders(response.status, bytes.size.toLong())
        exchange.responseBody.use { output -> output.write(bytes) }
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
        val canonicalProjectorRequired = runtimeRole == PlatformRuntimeRole.Projector &&
            streamAckProjectorEnabled &&
            commandProcessingMode == CommandProcessingMode.StreamAck
        val canonicalProjectorReady = runtimeLoopStarter.projectorPartitions().isNotEmpty()
        val venueEventMaterializerRequired = runtimeLoopStarter.venueEventMaterializerShouldStart()
        val marketDataProjectorRequired = runtimeLoopStarter.marketDataProjectorShouldStart()
        val orderLifecycleProjectorRequired = runtimeLoopStarter.orderLifecycleProjectorShouldStart()
        val adminStoreRequired = runtimeRole.publicHttpEnabled && (
                accountRiskControlStore != null ||
                commandCircuitBreakerStore != null ||
                instrumentPriceCollarStore != null
            )
        val adminStoreReady = !adminStoreRequired || dbPoolsReady
        val workerProblems = runtimeLoopStarter.workerHealth.problems()
        val enabledDependencies = mapOf(
            "dbPools" to readinessDetail(true, dbPoolsReady, "database pool has waiting threads"),
            "streamIngress" to readinessDetail(streamAckRequired, streamReady, "stream-ack pipeline is not fully configured or healthy"),
            "venueEventMaterializer" to readinessDetail(venueEventMaterializerRequired, true),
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
                "venueEventMaterializerEnabled" to venueEventMaterializerEnabled,
                "venueEventMaterializerBatchSize" to venueEventMaterializerBatchSize,
                "streamAckProjectorEnabled" to streamAckProjectorEnabled,
                "streamAckProjectionName" to streamAckProjectionName,
                "streamAckProjectionSource" to PROJECTION_SOURCE,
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
                "commandStatusLookup" to (commandStatusLookup != null),
                "streamCommandIntakeStore" to (streamCommandIntakeStore != null),
                "streamCommandPublisher" to (streamCommandPublisher != null),
                "streamCommandHealthCheck" to (streamCommandHealthCheck != null)
            )
        )
        return PlatformHotPathResponse(if (enabledDependenciesReady) 200 else 503, report)
    }

    private fun isLoopback(address: String?): Boolean = adminSessionAuth.isLoopback(address)

    private fun adminPrincipal(headers: Headers): AdminRequestPrincipal = adminSessionAuth.principal(headers)

    /** What this process answers, whichever web server is in front of it. */
    private val routes: PlatformRouteTable by lazy {
        PlatformRouteTable {
            adminDataRoutes.paths.forEach { path ->
                admin(path) { request -> internalRouteRefusal(request) ?: adminDataResponse(request) }
            }
            admin("/admin/auth/", adminSessionAuth::handle)
            admin("/admin/v1/", adminGateway::handleAdminGatewayRequest)
            readRoutes() // every role can see the views; orders only come in at the API
            if (runtimeRole.publicHttpEnabled) {
                orderRoutes()
                legacyRoutes()
            }
        }
    }

    private fun PlatformRouteTable.orderRoutes() {
        mutation("/api/v1/orders/submit") { body -> api.submitOrder(body) }
        mutation("/api/v1/orders/modify") { body -> api.modifyOrder(body) }
        mutation("/api/v1/orders/cancel") { body -> api.cancelOrder(body) }
        post("/api/v1/orders/cancel-by-client-order", ::cancelByClientOrderResponse)
    }

    private fun PlatformRouteTable.readRoutes() {
        get("/api/v1/commands/", commandStatuses::commandStatusLookupResponse)
        get("/api/v1/orders/current") { request -> readOrdersResponse(request, request.path, openOnly = true) }
        get("/api/v1/orders/history") { request -> readOrdersResponse(request, request.path, openOnly = false) }
        get("/api/v1/orders/fills") { request -> readOrderFillsResponse(request, request.path) }
        read("/api/v1/data/availability") { request ->
            PlatformHotPathResponse(
                200,
                api.dataAvailability(
                    venueProjectionName = request.parameter("venueProjectionName").ifBlank { "runtime-normalized-venue-outcomes" },
                    marketDataProjectionName = request.parameter("marketDataProjectionName").ifBlank { "market-data-top-of-book" }
                )
            )
        }
        read("/api/v1/market-data/snapshots/", "{instrumentId}") { request ->
            val result = api.marketDataSnapshotWithStatus(
                request.pathBelow("/api/v1/market-data/snapshots/"),
                request.parameter("projectionName").ifBlank { "market-data-top-of-book" }
            )
            PlatformHotPathResponse(if (result.found) 200 else 404, result.body)
        }
        read("/api/v1/market-data/depth/", "{instrumentId}") { request ->
            val result = api.marketDataDepthSnapshotWithStatus(
                instrumentId = request.pathBelow("/api/v1/market-data/depth/"),
                levels = request.parameter("levels").toIntOrNull() ?: 5,
                projectionName = request.parameter("projectionName").ifBlank { "market-data-depth" },
                sourceProjectionName = request.parameter("sourceProjectionName").ifBlank { "runtime-normalized-venue-outcomes" }
            )
            PlatformHotPathResponse(if (result.found) 200 else 404, result.body)
        }
        read("/api/v1/market-data/trades/", "{instrumentId}") { request ->
            PlatformHotPathResponse(
                200,
                api.tradeTape(
                    instrumentId = request.pathBelow("/api/v1/market-data/trades/"),
                    limit = request.parameter("limit").toIntOrNull() ?: 50,
                    beforeSequence = request.parameter("before").toLongOrNull()
                )
            )
        }
        read("/api/v1/market-data/bars/", "{instrumentId}") { request ->
            val result = api.intradayBarsWithStatus(
                instrumentId = request.pathBelow("/api/v1/market-data/bars/"),
                interval = request.parameter("interval"),
                start = request.parameter("start"),
                end = request.parameter("end")
            )
            PlatformHotPathResponse(if (result.found) 200 else 400, result.body)
        }
    }

    /** For set-up and debugging on the machine itself. They refuse unless PLATFORM_LEGACY_MUTATION_ROUTES_ENABLED is set. */
    private fun PlatformRouteTable.legacyRoutes() {
        legacySetupRoutes.paths.forEach { path -> any(path, legacySetupRoutes::handle) }
        post("/orders/submit") { request -> directOrderResponse(request) { body -> api.submitOrder(body) } }
        post("/orders/modify") { request -> directOrderResponse(request) { body -> api.modifyOrder(body) } }
        post("/orders/cancel") { request -> directOrderResponse(request) { body -> api.cancelOrder(body) } }
        legacyRead("/orders") { PlatformHotPathResponse(200, api.orders()) }
        legacyRead("/orders/", "{orderId}") { request ->
            val path = request.pathBelow("/orders/")
            val runId = request.parameter("runId").ifBlank { null }
            if (path.endsWith("/events")) {
                PlatformHotPathResponse(200, api.orderEvents(path.removeSuffix("/events").trimEnd('/'), runId))
            } else {
                val result = api.orderWithStatus(path, runId)
                PlatformHotPathResponse(if (result.found) 200 else 404, result.body)
            }
        }
        legacyRead("/trades") { request ->
            PlatformHotPathResponse(200, api.recentTrades(boundedQueryLimit(request.parameter("limit"), defaultValue = 50)))
        }
        legacyRead("/events") { request ->
            PlatformHotPathResponse(200, api.recentEvents(boundedQueryLimit(request.parameter("limit"), defaultValue = 50)))
        }
        get("/traces/") { request ->
            val path = request.pathBelow("/traces/")
            legacySetupRoutes.refusal(request) ?: if (path.endsWith("/events")) {
                PlatformHotPathResponse(200, api.traceEvents(path.removeSuffix("/events").trimEnd('/')))
            } else {
                notFoundResponse()
            }
        }
    }

    private fun PlatformRouteTable.admin(path: String, answer: PlatformHandler) =
        any(path) { request -> adminSessionAuth.withLocalDevAdminUiCors(request) { answer(request) } }

    private fun PlatformRouteTable.mutation(path: String, operation: (String) -> String) =
        any(path) { request -> handleApiV1MutationResponse(request, path, operation = operation) }

    private fun PlatformRouteTable.read(path: String, below: String = "", answer: PlatformHandler) =
        get(path) { request -> boundary.apiV1ReadErrorResponse(request, path + below) ?: answer(request) }

    private fun PlatformRouteTable.legacyRead(path: String, below: String = "", answer: PlatformHandler) =
        get(path) { request ->
            legacySetupRoutes.refusal(request) ?: boundary.apiV1ReadErrorResponse(request, path + below) ?: answer(request)
        }

    /**
     * These routes call the engine directly. When the engine gets its orders from the log, an order that came in
     * beside the log would be gone after a restart.
     */
    private fun directOrderResponse(request: PlatformHotPathRequest, operation: (String) -> String): PlatformHotPathResponse {
        if (commandProcessingMode == CommandProcessingMode.StreamAck) {
            return PlatformHotPathResponse(403, simpleErrorJson("orders go through the log; use /api/v1${request.path}"))
        }
        return legacySetupRoutes.post(request, operation)
    }

    private fun internalRouteRefusal(request: PlatformHotPathRequest): PlatformHotPathResponse? = when {
        !request.path.startsWith("/internal/") || internalHttpExposureMode == InternalHttpExposureMode.Enabled -> null
        internalHttpExposureMode == InternalHttpExposureMode.Disabled -> PlatformHotPathResponse(404)
        isLoopback(request.remoteAddress) -> null
        else -> PlatformHotPathResponse(
            403,
            JsonCodec.writeObject("error" to "internal HTTP route requires loopback access", "mode" to "local")
        )
    }

    private fun adminDataResponse(request: PlatformHotPathRequest): PlatformHotPathResponse =
        adminSessionAuth.withPrincipal(adminPrincipal(request.headers)) {
            adminDataRoutes.handle(request.method, request.path, request.query, request.body) ?: notFoundResponse()
        }

    internal fun handleHotPathRequest(request: PlatformHotPathRequest): PlatformHotPathResponse? = routes.handle(request)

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
            runtimeRole.publicHttpEnabled &&
            commandProcessingMode == CommandProcessingMode.StreamAck
        ) {
            return handleApiV1MutationResponseAsync(request, request.path)
                .thenApply<PlatformHotPathResponse?> { it }
        }
        return CompletableFuture.completedFuture(handleHotPathRequest(request))
    }

    /** Null when it is larger than this process takes. */
    private fun readRequestBody(exchange: HttpExchange): String? {
        val bytes = exchange.requestBody.readNBytes(maxRequestBodyBytes + 1)
        return if (bytes.size > maxRequestBodyBytes) null else bytes.toString(Charsets.UTF_8)
    }

    private fun handleApiV1MutationResponse(
        request: PlatformHotPathRequest,
        route: String,
        boundaryPrechecked: Boolean = false,
        operation: (String) -> String
    ): PlatformHotPathResponse {
        val started = System.nanoTime()
        try {
            return handleApiV1MutationMeasuredResponse(request, route, boundaryPrechecked, operation)
        } finally {
            HotPathMetrics.record("api.mutation.total", System.nanoTime() - started)
        }
    }

    private fun handleApiV1MutationMeasuredResponse(
        request: PlatformHotPathRequest,
        route: String,
        boundaryPrechecked: Boolean = false,
        operation: (String) -> String
    ): PlatformHotPathResponse {
        val prepared = when (val result = prepareApiV1MutationRequest(request, route, boundaryPrechecked)) {
            is PreparedApiV1MutationResult.Prepared -> result.request
            is PreparedApiV1MutationResult.Rejected -> return result.response
        }
        val clientId = prepared.clientId
        val participantId = prepared.participantId
        val idempotencyKey = prepared.idempotencyKey
        val correlationId = prepared.correlationId
        val body = prepared.body

        if (commandProcessingMode == CommandProcessingMode.StreamAck) {
            return streamAckIntake.handleStreamAckMutationResponse(route, clientId, participantId, idempotencyKey, correlationId, body)
                .get()
        }

        if (route == "/api/v1/orders/submit" && !api.instrumentCurrencyMatches(body)) {
            return PlatformHotPathResponse(
                400, boundary.toErrorJson(BoundaryError(400, "CURRENCY_MISMATCH", "currency differs from instrument quote currency"), correlationId)
            )
        }

        val riskRequest = guardrails.accountRiskRequest(clientId, route, idempotencyKey, correlationId, body, null, prepared.parsedBody)
        val breakerViolation = HotPathMetrics.time("api.commandCircuitBreaker.check") {
            guardrails.commandCircuitBreakerViolation(riskRequest)
        }
        if (breakerViolation != null) {
            guardrails.recordGuardrailRejection("command-circuit-breaker", riskRequest, breakerViolation)
            return PlatformHotPathResponse(breakerViolation.status, boundary.toErrorJson(breakerViolation, correlationId))
        }

        val collarViolation = HotPathMetrics.time("api.instrumentPriceCollar.check") {
            guardrails.instrumentPriceCollarViolation(riskRequest)
        }
        if (collarViolation != null) {
            guardrails.recordGuardrailRejection("instrument-price-collar", riskRequest, collarViolation)
            return PlatformHotPathResponse(collarViolation.status, boundary.toErrorJson(collarViolation, correlationId))
        }

        val riskViolation = HotPathMetrics.time("api.accountRisk.check") {
            guardrails.accountRiskViolation(riskRequest)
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
        return streamAckIntake.handleStreamAckMutationResponse(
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
        route: String,
        boundaryPrechecked: Boolean = false
    ): PreparedApiV1MutationResult {
        if (request.method != "POST") {
            return PreparedApiV1MutationResult.Rejected(methodNotAllowedResponse())
        }

        val violation = if (boundaryPrechecked) {
            null
        } else {
            HotPathMetrics.time("api.boundary.checkWrite") { boundary.checkWrite(request.headers, route) }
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

    private fun cancelByClientOrderResponse(request: PlatformHotPathRequest): PlatformHotPathResponse {
        fun refused(error: BoundaryError) =
            PlatformHotPathResponse(error.status, boundary.toErrorJson(error, correlationId(request.headers)))

        val boundaryViolation = HotPathMetrics.time("api.boundary.checkWrite") {
            boundary.checkWrite(request.headers, "/api/v1/orders/cancel")
        }
        if (boundaryViolation != null) return refused(boundaryViolation)
        val command = parseGatewayJson(request.body)
            ?: return refused(BoundaryError(400, "VALIDATION_ERROR", "invalid json payload"))
        val participantId = command.string("participantId")
        val clientOrderId = command.string("clientOrderId")
        if (participantId.isBlank() || clientOrderId.isBlank()) {
            val missing = if (participantId.isBlank()) "participantId" else "clientOrderId"
            return refused(BoundaryError(400, "VALIDATION_ERROR", "missing required field: $missing"))
        }
        val resolved = api.findOrderByClientOrderId(participantId, clientOrderId, command.string("runId").ifBlank { null })
        if (resolved == null || resolved.runId.isBlank() || resolved.venueSessionId.isBlank()) {
            return PlatformHotPathResponse(404, simpleErrorJson("client order not found"))
        }
        val synthesizedCancelBody = JsonCodec.writeObject(
            "commandId" to command.string("commandId"),
            "traceId" to command.string("traceId"),
            "causationId" to command.string("causationId"),
            "correlationId" to command.string("correlationId"),
            "actorId" to command.string("actorId"),
            "occurredAt" to command.string("occurredAt").ifBlank { java.time.Instant.now().toString() },
            "orderId" to resolved.orderId,
            "reason" to command.string("reason"),
            "runId" to resolved.runId,
            "venueSessionId" to resolved.venueSessionId,
            "instrumentId" to resolved.instrumentId,
            "participantId" to resolved.participantId,
            "accountId" to resolved.accountId,
            "clientOrderId" to clientOrderId
        )
        val cancel = request.copy(path = "/api/v1/orders/cancel", body = synthesizedCancelBody)
        return handleApiV1MutationResponse(cancel, cancel.path, boundaryPrechecked = true) { body -> api.cancelOrder(body) }
    }

    private fun rejectCode(payload: String): String? {
        if (!payload.contains("\"rejected\"")) return null
        return JsonCodec.parseLegacyObjectOrEmpty(payload).obj("rejected").string("code").ifBlank { null }
    }
}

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

// defaultBoundary/defaultAdminHttpAuth (composition-root
// wiring) live in PlatformHttpServerBootstrap.kt.

fun JsonDocument.boolean(key: String): Boolean {
    return string(key).equals("true", ignoreCase = true)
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
    val streamCommandMaxEngineLag: Long =
        RuntimeEnv.long("STREAM_ACK_MAX_ENGINE_LAG", 0L, min = 0L),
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
