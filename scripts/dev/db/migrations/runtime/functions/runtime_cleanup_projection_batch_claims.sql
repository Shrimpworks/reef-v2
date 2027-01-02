-- Delete claims that can no longer be needed: the time to retry is over and the views have moved past the batch. Claims
-- that another projector is cleaning up are skipped, not waited for.
CREATE OR REPLACE FUNCTION runtime.runtime_cleanup_projection_batch_claims(p_limit integer DEFAULT 1000)
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE
  deleted_count BIGINT := 0;
BEGIN
  WITH eligible AS (
    SELECT claim.batch_identity
    FROM runtime.projection_batch_claims claim
    WHERE claim.status = 'completed'
      AND claim.retry_deadline_at < clock_timestamp()
      AND claim.retain_until < clock_timestamp()
      AND NOT EXISTS (
        SELECT 1
        FROM runtime.projection_batch_claim_frontiers frontier
        LEFT JOIN runtime.projection_watermarks watermark
          ON watermark.projection_name = claim.projection_name
         AND watermark.partition_id = frontier.partition_id
        WHERE frontier.batch_identity = claim.batch_identity
          AND (
            watermark.partition_id IS NULL
            OR watermark.last_partition_seq <= frontier.max_stream_sequence
          )
      )
    ORDER BY claim.retry_deadline_at, claim.batch_identity
    LIMIT GREATEST(COALESCE(p_limit, 0), 0)
    FOR UPDATE OF claim SKIP LOCKED
  ),
  deleted AS (
    DELETE FROM runtime.projection_batch_claims claim
    USING eligible
    WHERE claim.batch_identity = eligible.batch_identity
    RETURNING 1
  )
  SELECT COUNT(*) INTO deleted_count FROM deleted;

  RETURN deleted_count;
END;
$function$;
