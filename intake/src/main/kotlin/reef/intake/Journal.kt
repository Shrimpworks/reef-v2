package reef.intake

import com.fasterxml.jackson.databind.node.ObjectNode
import java.io.Closeable
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption.CREATE
import java.nio.file.StandardOpenOption.READ
import java.nio.file.StandardOpenOption.WRITE

/**
 * An append-only file of one JSON object per line. A line is on disk before
 * [append] returns. A half-written last line, left by a crash, is cut off on
 * open; any other damage stops the service.
 */
class Journal(file: Path) : Closeable {
    private val channel: FileChannel
    val entries: List<ObjectNode>

    init {
        file.parent?.let { Files.createDirectories(it) }
        channel = FileChannel.open(file, CREATE, READ, WRITE)
        val bytes = Files.readAllBytes(file)
        val complete = bytes.lastIndexOf('\n'.code.toByte()) + 1
        channel.truncate(complete.toLong())
        channel.position(complete.toLong())
        entries = String(bytes, 0, complete, Charsets.UTF_8).lineSequence().filter { it.isNotEmpty() }
            .map { json.readTree(it) as? ObjectNode ?: error("damaged journal: $file") }
            .toList()
    }

    @Synchronized
    fun append(entry: ObjectNode) {
        val line = ByteBuffer.wrap((json.writeValueAsString(entry) + "\n").toByteArray())
        val end = channel.position()
        try {
            while (line.hasRemaining()) channel.write(line)
            channel.force(false)
        } catch (failure: IOException) {
            // A part-written line followed by a good one would stop the next start.
            channel.truncate(end)
            throw failure
        }
    }

    override fun close() = channel.close()
}
