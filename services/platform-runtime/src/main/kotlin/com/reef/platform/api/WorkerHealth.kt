package com.reef.platform.api

import com.reef.platform.infrastructure.json.JsonCodec
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit.NANOSECONDS
import java.util.concurrent.TimeUnit.SECONDS

/**
 * Whether the background loops of this process do their work. A loop reports every time it comes round and every error.
 * Errors go to the log, and /readyz says "not ready" while a loop has them, or no longer comes round.
 */
class WorkerHealth(private val nanoTime: () -> Long = System::nanoTime) {
    private class Worker(@Volatile var cameRoundAt: Long) {
        var failedAt: Long? = null
        var loggedAt: Long? = null
        var notLogged = 0
    }

    private val workers = ConcurrentHashMap<String, Worker>()

    fun cameRound(name: String) {
        val now = nanoTime()
        workers.computeIfAbsent(name) { Worker(now) }.cameRoundAt = now
    }

    fun failed(name: String, error: String) {
        val now = nanoTime()
        val worker = workers.computeIfAbsent(name) { Worker(now) }
        synchronized(worker) {
            worker.failedAt = now
            if (worker.loggedAt?.let { now - it < SECONDS.toNanos(TROUBLE_LASTS_SECONDS) } == true) {
                worker.notLogged++
                return
            }
            val more = if (worker.notLogged > 0) " not_logged_since_last=${worker.notLogged}" else ""
            System.err.println("worker_failed worker=$name$more message=${JsonCodec.escapeString(error)}")
            worker.loggedAt = now
            worker.notLogged = 0
        }
    }

    /** What is wrong, by worker. Details are in the log only, because /readyz is open to all. */
    fun problems(): Map<String, String> = buildMap {
        val now = nanoTime()
        workers.toSortedMap().forEach { (name, worker) ->
            val failedAt = synchronized(worker) { worker.failedAt }
            val silentFor = NANOSECONDS.toSeconds(now - worker.cameRoundAt)
            when {
                silentFor >= SILENT_AFTER_SECONDS -> put(name, "has not come round for $silentFor seconds")
                failedAt != null && now - failedAt < SECONDS.toNanos(TROUBLE_LASTS_SECONDS) -> put(name, "has errors, see its log")
            }
        }
    }

    companion object {
        const val TROUBLE_LASTS_SECONDS = 10L
        const val SILENT_AFTER_SECONDS = 60L
    }
}
