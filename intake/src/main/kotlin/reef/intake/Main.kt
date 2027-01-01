package reef.intake

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.nio.file.Path
import java.util.concurrent.Executors

private const val MAX_BODY = 64 * 1024

private fun env(name: String, fallback: String) = System.getenv(name)?.takeIf { it.isNotBlank() } ?: fallback

fun main() {
    val data = Path.of(env("INTAKE_DATA_DIR", "intake-data"))
    val reference = Reference(Journal(data.resolve("reference.jsonl")))
    val engine = GrpcEngine(env("MATCHING_ENGINE_GRPC_TARGET", "localhost:9081"), env("ENGINE_DEADLINE_MS", "2000").toLong())
    val service = IntakeService(Journal(data.resolve("commands.jsonl")), reference, engine)
    val setupRoutes = env("INTAKE_SETUP_ROUTES_ENABLED", "false") == "true"

    val server = HttpServer.create(
        InetSocketAddress(env("INTAKE_BIND", "127.0.0.1"), env("INTAKE_PORT", "8080").toInt()), 0)
    server.executor = Executors.newVirtualThreadPerTaskExecutor()

    server.route("GET", "/health") { Response(200, """{"service":"intake","status":"ok"}""") }

    for (action in Action.entries) {
        server.route("POST", "/api/v1/orders/${action.path}") { exchange ->
            val clientId = exchange.requestHeaders.getFirst("X-Client-Id")
            val key = exchange.requestHeaders.getFirst("Idempotency-Key")
            when {
                clientId.isNullOrBlank() -> error(401, "CLIENT_ID_REQUIRED", "missing X-Client-Id header")
                key.isNullOrBlank() -> error(400, "IDEMPOTENCY_KEY_REQUIRED", "missing Idempotency-Key header")
                else -> exchange.body()?.let { service.handle(clientId, action, key, it) }
                    ?: error(413, "BODY_TOO_LARGE", "request body is over $MAX_BODY bytes")
            }
        }
    }

    // Loading reference data is for local use: switched on, and only from this machine.
    val setup = mapOf("/reference/instruments" to "instruments", "/reference/participants" to "participants",
        "/reference/accounts" to "accounts", "/auth/roles" to "roles", "/auth/actor-roles" to "actor-roles")
    for ((path, kind) in setup) {
        server.route("POST", path) { exchange ->
            if (!setupRoutes || !exchange.remoteAddress.address.isLoopbackAddress) {
                error(403, "SETUP_DISABLED", "setup routes are off")
            } else {
                reference.put(kind, parseFields(exchange.body() ?: throw BadRequest("body too large")))
                Response(200, "{}")
            }
        }
    }

    server.start()
    println("intake listening on ${server.address}")
}

private fun HttpExchange.body(): String? =
    requestBody.readNBytes(MAX_BODY + 1).takeIf { it.size <= MAX_BODY }?.toString(Charsets.UTF_8)

private fun HttpServer.route(method: String, path: String, handler: (HttpExchange) -> Response) {
    createContext(path) { exchange ->
        exchange.use {
            val response = try {
                when {
                    exchange.requestURI.path != path -> error(404, "NOT_FOUND", "no such route")
                    exchange.requestMethod != method -> error(405, "METHOD_NOT_ALLOWED", "use $method")
                    else -> handler(exchange)
                }
            } catch (bad: BadRequest) {
                error(400, "VALIDATION_ERROR", bad.message!!)
            } catch (failure: Exception) {
                failure.printStackTrace()
                error(500, "INTERNAL", "request failed")
            }
            val bytes = response.body.toByteArray()
            exchange.responseHeaders.set("content-type", "application/json")
            exchange.sendResponseHeaders(response.status, bytes.size.toLong())
            exchange.responseBody.write(bytes)
        }
    }
}
