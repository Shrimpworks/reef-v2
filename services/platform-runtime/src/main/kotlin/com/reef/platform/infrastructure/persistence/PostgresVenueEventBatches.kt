package com.reef.platform.infrastructure.persistence

import javax.sql.DataSource

/** The results of the engine, stored in the batches they came in. */
internal class PostgresVenueEventBatches(
    dataSource: DataSource,
    names: PostgresRuntimeSqlNames,
    projectionDataSource: DataSource
) : PostgresStore(dataSource, names, projectionDataSource), VenueEventBatchStore {
    override fun materializeVenueEventBatch(batch: VenueEventBatchFact): Long {
        canonicalConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT ${names.materializeVenueEventBatchFunction}(?::jsonb)
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, batch.toJsonObject())
                ps.executeQuery().use { rs ->
                    rs.next()
                    return rs.getLong(1)
                }
            }
        }
    }

    override fun materializeVenueEventBatches(batches: List<VenueEventBatchFact>): Long {
        if (batches.isEmpty()) return 0
        if (batches.size == 1) return materializeVenueEventBatch(batches.single())
        val payload = batches.joinToString(prefix = "[", postfix = "]", separator = ",") { it.toJsonObject() }
        canonicalConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT COALESCE(SUM(materialized_count), 0)
                FROM (
                  SELECT ${names.materializeVenueEventBatchFunction}(batch) AS materialized_count
                  FROM jsonb_array_elements(?::jsonb) WITH ORDINALITY AS batches(batch, ordinality)
                  ORDER BY ordinality
                ) ordered_batches
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, payload)
                ps.executeQuery().use { rs ->
                    rs.next()
                    return rs.getLong(1)
                }
            }
        }
    }

    override fun canonicalCommandOutcome(commandId: String): CanonicalCommandOutcome? {
        canonicalConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT
                  command_id,
                  batch_id,
                  shard_id,
                  partition_id,
                  command_stream,
                  event_stream,
                  stream_sequence,
                  delivered_count,
                  command_type,
                  payload_hash,
                  instrument_id,
                  order_id,
                  result_status,
                  reject_code,
                  result_payload::TEXT AS result_payload
                FROM ${names.canonicalCommandOutcomes}
                WHERE command_id = ?
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, commandId)
                ps.executeQuery().use { rs ->
                    if (!rs.next()) return null
                    return CanonicalCommandOutcome(
                        commandId = rs.getString("command_id"),
                        batchId = rs.getString("batch_id"),
                        shardId = rs.getString("shard_id"),
                        partition = rs.getInt("partition_id"),
                        commandStream = rs.getString("command_stream"),
                        eventStream = rs.getString("event_stream"),
                        streamSequence = rs.getLong("stream_sequence"),
                        deliveredCount = rs.getLong("delivered_count"),
                        commandType = rs.getString("command_type"),
                        payloadHash = rs.getString("payload_hash"),
                        instrumentId = rs.getString("instrument_id"),
                        orderId = rs.getString("order_id"),
                        resultStatus = rs.getString("result_status"),
                        rejectCode = rs.getString("reject_code"),
                        resultPayloadJson = rs.getString("result_payload")
                    )
                }
            }
        }
    }

    override fun venueEventBatchCommandReference(commandId: String): VenueEventBatchCommandReference? {
        canonicalConnection().use { conn ->
            conn.prepareStatement(
                """
                SELECT
                  command_id,
                  batch_id,
                  shard_id,
                  partition_id,
                  command_stream,
                  event_stream,
                  stream_sequence,
                  delivered_count,
                  command_type,
                  payload_hash,
                  instrument_id,
                  order_id,
                  result_status,
                  reject_code,
                  result_payload::TEXT AS result_payload
                FROM ${names.canonicalCommandOutcomes}
                WHERE command_id = ?
                LIMIT 1
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, commandId)
                ps.executeQuery().use { rs ->
                    if (!rs.next()) return null
                    return VenueEventBatchCommandReference(
                        commandId = rs.getString("command_id"),
                        batchId = rs.getString("batch_id"),
                        shardId = rs.getString("shard_id"),
                        partition = rs.getInt("partition_id"),
                        commandStream = rs.getString("command_stream"),
                        eventStream = rs.getString("event_stream"),
                        streamSequence = rs.getLong("stream_sequence"),
                        deliveredCount = rs.getLong("delivered_count"),
                        commandType = rs.getString("command_type"),
                        payloadHash = rs.getString("payload_hash"),
                        instrumentId = rs.getString("instrument_id"),
                        orderId = rs.getString("order_id"),
                        resultStatus = rs.getString("result_status"),
                        rejectCode = rs.getString("reject_code"),
                        resultPayloadJson = rs.getString("result_payload")
                    )
                }
            }
        }
    }
}
