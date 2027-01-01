package com.reef.platform.application

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class RuntimePersistenceModeTest {
    private fun mode(value: String?) = RuntimePersistenceMode.fromEnv { if (it == "RUNTIME_PERSISTENCE") value else null }

    @Test
    fun whereOrdersAreKeptMustBeSaid() {
        for (nothing in listOf(null, "", "  ")) {
            val error = assertFailsWith<IllegalArgumentException> { mode(nothing) }
            assertContains(error.message.orEmpty(), "RUNTIME_PERSISTENCE is not set")
        }
        assertFailsWith<IllegalArgumentException> { mode("postgress") }
        assertEquals(RuntimePersistenceMode.Postgres, mode(" Postgres "))
        assertEquals(RuntimePersistenceMode.InMemory, mode("inmemory"))
        assertEquals(RuntimePersistenceMode.Noop, mode("noop"))
    }
}
