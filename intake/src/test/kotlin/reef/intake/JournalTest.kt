package reef.intake

import java.nio.file.Files
import java.nio.file.StandardOpenOption.APPEND
import kotlin.io.path.readText
import kotlin.io.path.writeText
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails

class JournalTest {
    private val file = Files.createTempDirectory("journal").resolve("j.jsonl")

    private fun values() = Journal(file).use { journal -> journal.entries.map { it["n"].intValue() } }

    private fun write(vararg numbers: Int) = Journal(file).use { journal ->
        numbers.forEach { journal.append(json.createObjectNode().put("n", it)) }
    }

    @Test
    fun `a line half written by a crash is cut off and writing carries on`() {
        write(1, 2)
        Files.writeString(file, """{"n":""", APPEND)
        assertEquals(listOf(1, 2), values())
        write(3)
        assertEquals(listOf(1, 2, 3), values())
    }

    @Test
    fun `damage anywhere else stops the service`() {
        write(1, 2)
        file.writeText("garbage\n" + file.readText())
        assertFails { values() }
    }
}
