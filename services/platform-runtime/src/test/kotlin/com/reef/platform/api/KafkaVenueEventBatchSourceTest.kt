package com.reef.platform.api

import java.time.Duration
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.TopicPartition
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class KafkaVenueEventBatchSourceTest {
    private val partition = TopicPartition("events", 0)
    private val kafka = MockConsumer<String, String>("earliest")
    private val source = KafkaVenueEventBatchSource(topic = "events", connect = { kafka })

    private lateinit var log: List<String?>

    private fun fetch(): List<VenueEventBatchDelivery> {
        kafka.schedulePollTask {
            if (kafka.assignment().isEmpty()) {
                kafka.updateBeginningOffsets(mapOf(partition to 0L))
                kafka.rebalance(listOf(partition))
            }
            // The mock forgets what it has handed out. A real log is read again from wherever the reader stands.
            for (offset in kafka.position(partition) until log.size) {
                kafka.addRecord(ConsumerRecord("events", 0, offset, "", log[offset.toInt()]))
            }
        }
        return source.fetch(10, Duration.ofMillis(1))
    }

    private fun confirmed() = kafka.committed(setOf(partition))[partition]?.offset()

    @Test
    fun noResultIsLostWhenKafkaFailsHalfwayThroughARead() {
        log = listOf("first", "second")
        // The results are in, and then the question where this partition begins goes unanswered.
        kafka.setOffsetsException(KafkaException("no answer"))
        assertFailsWith<KafkaException> { fetch() }

        val again = fetch()
        assertEquals(listOf("first", "second"), again.map { it.payloadJson })
        source.ackBatch(again.take(1))
        assertEquals(1L, confirmed())
        source.ackBatch(again.drop(1))
        assertEquals(2L, confirmed())
    }

    @Test
    fun aResultThatIsNotAcceptedComesAgainAndHoldsThePositionThere() {
        log = listOf("first", null, "third")
        repeat(3) { round ->
            val results = fetch()
            assertEquals(if (round == 0) listOf("first", "", "third") else listOf("", "third"), results.map { it.payloadJson })
            results.single { it.payloadJson.isEmpty() }.nak()
            source.ackBatch(results.filter { it.payloadJson.isNotEmpty() })
            assertEquals(1L, confirmed())
        }
    }
}
