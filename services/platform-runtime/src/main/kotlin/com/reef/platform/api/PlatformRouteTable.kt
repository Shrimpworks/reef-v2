package com.reef.platform.api

internal typealias PlatformHandler = (PlatformHotPathRequest) -> PlatformHotPathResponse

/** Who answers which path. A path that ends in a slash stands for everything below it. */
internal class PlatformRouteTable(define: PlatformRouteTable.() -> Unit) {
    private val exact = HashMap<String, PlatformHandler>()
    private val below = LinkedHashMap<String, PlatformHandler>()

    init {
        define()
    }

    fun any(path: String, handler: PlatformHandler) {
        val routes = if (path.endsWith("/")) below else exact
        require(routes.put(path, handler) == null) { "two routes for $path" }
    }

    fun get(path: String, handler: PlatformHandler) = only("GET", path, handler)

    fun post(path: String, handler: PlatformHandler) = only("POST", path, handler)

    private fun only(method: String, path: String, handler: PlatformHandler) =
        any(path) { request -> if (request.method == method) handler(request) else methodNotAllowedResponse() }

    /** Null when no route has this path. */
    fun handle(request: PlatformHotPathRequest): PlatformHotPathResponse? {
        val handler = exact[request.path]
            ?: below.entries.firstOrNull { (path, _) -> request.path.startsWith(path) }?.value
        return handler?.invoke(request)
    }
}
