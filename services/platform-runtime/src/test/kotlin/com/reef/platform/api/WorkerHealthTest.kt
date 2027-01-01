package com.reef.platform.api

import java.util.concurrent.TimeUnit.SECONDS
import kotlin.test.Test
import kotlin.test.assertEquals

class WorkerHealthTest {
    private var now = -5L // System.nanoTime may be negative
    private val health = WorkerHealth { now }

    private fun pass(seconds: Long) {
        now += SECONDS.toNanos(seconds)
    }

    @Test
    fun anErrorCountsForTenSeconds() {
        health.cameRound("a")
        health.cameRound("b")
        assertEquals(emptyMap(), health.problems())
        health.failed("a", "the database is away")
        pass(9)
        assertEquals(mapOf("a" to "has errors, see its log"), health.problems())
        health.failed("a", "the database is away")
        pass(9)
        assertEquals(setOf("a"), health.problems().keys)
        pass(1)
        assertEquals(emptyMap(), health.problems())
    }

    @Test
    fun aLoopThatNoLongerComesRoundIsAProblem() {
        health.cameRound("a")
        health.cameRound("b")
        pass(59)
        health.cameRound("b")
        pass(1)
        assertEquals(mapOf("a" to "has not come round for 60 seconds"), health.problems())
        health.cameRound("a")
        assertEquals(emptyMap(), health.problems())
    }

    @Test
    fun theLogIsNotFlooded() {
        val log = java.io.ByteArrayOutputStream()
        val stderr = System.err
        System.setErr(java.io.PrintStream(log))
        try {
            repeat(100) { health.failed("a", "no answer") }
            pass(10)
            health.failed("a", "no answer")
        } finally {
            System.setErr(stderr)
        }
        assertEquals(
            listOf("worker_failed worker=a message=no answer", "worker_failed worker=a not_logged_since_last=99 message=no answer"),
            log.toString().trim().lines()
        )
    }
}
