-- Close a claim once its effects are stored. It is kept as long as the batch may be sent again.
CREATE OR REPLACE FUNCTION runtime.runtime_complete_projection_batch_v1(p_batch_identity text, p_result_count bigint)
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE
  completed_count BIGINT;
  expected_count INTEGER;
  completion_time TIMESTAMPTZ;
BEGIN
  SELECT candidate_count INTO expected_count
  FROM runtime.projection_batch_claims
  WHERE batch_identity = p_batch_identity
    AND status = 'in-progress'
  FOR UPDATE;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'projection batch claim cannot be completed from its current state';
  END IF;

  IF p_result_count IS DISTINCT FROM expected_count THEN
    RAISE EXCEPTION 'projection batch result count does not match claimed membership';
  END IF;

  completion_time := clock_timestamp();

  UPDATE runtime.projection_batch_claims
  SET
    status = 'completed',
    result_count = p_result_count,
    completed_at = completion_time,
    retain_until = completion_time + (retry_horizon_ms * INTERVAL '1 millisecond')
  WHERE batch_identity = p_batch_identity
    AND status = 'in-progress'
  RETURNING result_count INTO completed_count;

  RETURN completed_count;
END;
$function$;
