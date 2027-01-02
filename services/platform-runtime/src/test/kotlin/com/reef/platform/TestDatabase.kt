package com.reef.platform

import com.reef.platform.infrastructure.persistence.RuntimeDataSources
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.extension.AfterEachCallback
import org.junit.jupiter.api.extension.ExtensionContext
import java.sql.Connection
import java.sql.DriverManager
import java.util.UUID

/**
 * The database for the test that is running. RUNTIME_POSTGRES_JDBC_URL_TEST names a migrated database, which is only
 * copied: each test that asks gets its own copy, so no test sees what another left behind. Without that setting the
 * test is skipped, never passed. `tests/database/run.sh` provides everything.
 */
object TestDatabase {
    val user: String get() = setting("RUNTIME_POSTGRES_USER_TEST")
    val password: String get() = setting("RUNTIME_POSTGRES_PASSWORD_TEST")
    val url: String @Synchronized get() = copies.firstOrNull() ?: another()

    private val copies = mutableListOf<String>()

    /** One more copy, for a test that needs two databases. */
    @Synchronized
    fun another(): String = newCopy().also { copies += it }

    /** The value of [name], or the end of the test: it is reported as skipped. */
    fun setting(name: String): String {
        val value = System.getenv(name)
        assumeTrue(!value.isNullOrBlank(), "skipped what needs $name; ./tests/database/run.sh runs it")
        return value
    }

    private fun newCopy(): String {
        val migrated = setting("RUNTIME_POSTGRES_JDBC_URL_TEST")
        val name = "test_${UUID.randomUUID().toString().replace("-", "")}"
        onServer(migrated, "CREATE DATABASE $name TEMPLATE \"${databaseIn(migrated)}\"")
        return withDatabase(migrated, name)
    }

    @Synchronized
    private fun drop() {
        for (used in copies) {
            RuntimeDataSources.snapshots().filter { it.jdbcUrl == used }.forEach {
                (RuntimeDataSources.dataSource(used, it.username, password, it.poolName.removePrefix("reef-")) as AutoCloseable).close()
            }
            onServer(used, "DROP DATABASE ${databaseIn(used)} WITH (FORCE)")
        }
        copies.clear()
    }

    private fun onServer(url: String, sql: String) {
        DriverManager.getConnection(withDatabase(url, "postgres"), user, password).use { c -> c.createStatement().use { it.execute(sql) } }
    }

    private fun databaseIn(url: String) = url.substringBefore('?').substringAfterLast('/')

    private fun withDatabase(url: String, name: String) =
        url.substringBefore('?').substringBeforeLast('/') + "/" + name + url.substring(url.substringBefore('?').length)

    /** JUnit finds this by itself, see META-INF/services. */
    class Cleanup : AfterEachCallback {
        override fun afterEach(context: ExtensionContext) = drop()
    }
}

/** A function as the migrations leave it in the database, whichever of them wrote or edited it. */
internal fun Connection.installedFunction(name: String): String = createStatement().use { statement ->
    statement.executeQuery("SELECT pg_get_functiondef(oid) FROM pg_proc WHERE proname = '$name' AND pronamespace = 'runtime'::regnamespace").use { rows ->
        check(rows.next()) { "no function runtime.$name" }
        rows.getString(1).also { check(!rows.next()) { "more than one runtime.$name" } }
    }
}
