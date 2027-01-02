package com.reef.platform

import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class PackageBoundaryTest {
    /** What each package may use, besides itself. */
    private val allowed = mapOf(
        "domain" to emptySet(),
        "infrastructure" to setOf("domain"),
        "application" to setOf("domain", "infrastructure"),
        "api" to setOf("domain", "infrastructure", "application")
    )

    @Test
    fun packagesOnlyUseTheOnesBelowThem() {
        val root = File("src/main/kotlin/com/reef/platform")
        val sources = root.walk().filter { it.extension == "kt" && it.parentFile != root }.toList()
        assertTrue(sources.size > 50, "no sources found in ${root.absolutePath}")

        val used = Regex("""\bcom\.reef\.platform\.([a-z]+)\.""")
        val wrong = sources.flatMap { file ->
            val path = file.relativeTo(root).path
            val own = path.substringBefore(File.separatorChar)
            val permitted = allowed.getValue(own) + own
            file.readLines().flatMap { line -> used.findAll(line).map { it.groupValues[1] } }
                .filter { it !in permitted }
                .map { "$path uses $it" }
        }
        assertEquals(emptyList(), wrong.distinct())
    }
}
