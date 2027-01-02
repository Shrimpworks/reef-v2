-- Claim a batch of results before its effects are stored, in the same transaction. A batch that was stored before is
-- not new; one that differs from its earlier claim is refused.
CREATE OR REPLACE FUNCTION runtime.runtime_claim_projection_batch_v1(
  p_batch_identity text,
  p_projection_name text,
  p_event_stream text,
  p_projection_stage text,
  p_include_fills boolean,
  p_candidates jsonb,
  p_retry_deadline_at timestamp with time zone,
  p_retry_horizon_ms bigint
)
 RETURNS TABLE(is_new boolean, stored_result_count bigint)
 LANGUAGE plpgsql
AS $function$
DECLARE
  inserted_identity TEXT;
  existing_claim runtime.projection_batch_claims%ROWTYPE;
  expected_count INTEGER;
BEGIN
  IF p_candidates IS NULL OR jsonb_typeof(p_candidates) <> 'array' THEN
    RAISE EXCEPTION 'projection batch candidates must be a JSON array';
  END IF;

  expected_count := jsonb_array_length(p_candidates);
  IF expected_count <= 0 THEN
    RAISE EXCEPTION 'projection batch claim requires at least one candidate';
  END IF;

  IF p_retry_deadline_at <= clock_timestamp() THEN
    RAISE EXCEPTION 'projection batch retry deadline has expired';
  END IF;

  IF p_retry_horizon_ms IS NULL OR p_retry_horizon_ms <= 0 THEN
    RAISE EXCEPTION 'projection batch retry horizon must be positive';
  END IF;

  IF p_retry_deadline_at > clock_timestamp() + (p_retry_horizon_ms * INTERVAL '1 millisecond') THEN
    RAISE EXCEPTION 'projection batch retry deadline exceeds its configured horizon';
  END IF;

  IF p_batch_identity IS DISTINCT FROM runtime.runtime_projection_batch_identity_v1(
    p_projection_name,
    p_event_stream,
    p_projection_stage,
    p_include_fills,
    p_candidates
  ) THEN
    RAISE EXCEPTION 'projection batch identity does not match canonical membership encoding';
  END IF;

  INSERT INTO runtime.projection_batch_claims(
    batch_identity,
    identity_version,
    projection_name,
    event_stream,
    projection_stage,
    include_fills,
    candidate_count,
    status,
    retry_deadline_at,
    retry_horizon_ms
  )
  VALUES (
    p_batch_identity,
    1,
    p_projection_name,
    p_event_stream,
    p_projection_stage,
    p_include_fills,
    expected_count,
    'in-progress',
    p_retry_deadline_at,
    p_retry_horizon_ms
  )
  ON CONFLICT (batch_identity) DO NOTHING
  RETURNING batch_identity INTO inserted_identity;

  IF inserted_identity IS NOT NULL THEN
    INSERT INTO runtime.projection_batch_claim_frontiers(batch_identity, partition_id, max_stream_sequence)
    SELECT
      p_batch_identity,
      (candidate->>'partitionId')::INTEGER,
      MAX((candidate->>'streamSequence')::BIGINT)
    FROM jsonb_array_elements(p_candidates) AS members(candidate)
    GROUP BY (candidate->>'partitionId')::INTEGER;

    RETURN QUERY SELECT TRUE, NULL::BIGINT;
    RETURN;
  END IF;

  SELECT * INTO existing_claim
  FROM runtime.projection_batch_claims
  WHERE batch_identity = p_batch_identity;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'projection batch claim disappeared after identity conflict';
  END IF;

  IF existing_claim.identity_version <> 1
     OR existing_claim.projection_name IS DISTINCT FROM p_projection_name
     OR existing_claim.event_stream IS DISTINCT FROM p_event_stream
     OR existing_claim.projection_stage IS DISTINCT FROM p_projection_stage
     OR existing_claim.include_fills IS DISTINCT FROM p_include_fills
     OR existing_claim.candidate_count IS DISTINCT FROM expected_count
     OR existing_claim.retry_horizon_ms IS DISTINCT FROM p_retry_horizon_ms THEN
    RAISE EXCEPTION 'projection batch claim conflicts with immutable configuration';
  END IF;

  IF EXISTS (
    WITH expected_frontiers AS (
      SELECT
        (candidate->>'partitionId')::INTEGER AS partition_id,
        MAX((candidate->>'streamSequence')::BIGINT) AS max_stream_sequence
      FROM jsonb_array_elements(p_candidates) AS members(candidate)
      GROUP BY (candidate->>'partitionId')::INTEGER
    )
    SELECT 1
    FROM expected_frontiers expected
    FULL JOIN (
      SELECT partition_id, max_stream_sequence
      FROM runtime.projection_batch_claim_frontiers
      WHERE batch_identity = p_batch_identity
    ) stored
      ON stored.partition_id = expected.partition_id
    WHERE expected.partition_id IS NULL
       OR stored.partition_id IS NULL
       OR stored.max_stream_sequence IS DISTINCT FROM expected.max_stream_sequence
  ) THEN
    RAISE EXCEPTION 'projection batch claim conflicts with immutable member frontiers';
  END IF;

  IF existing_claim.status <> 'completed'
     OR existing_claim.result_count IS DISTINCT FROM existing_claim.candidate_count THEN
    RAISE EXCEPTION 'projection batch claim is incomplete or has an inconsistent result count';
  END IF;

  UPDATE runtime.projection_batch_claims
  SET retain_until = GREATEST(retain_until, p_retry_deadline_at)
  WHERE batch_identity = p_batch_identity
  RETURNING * INTO existing_claim;

  RETURN QUERY SELECT FALSE, existing_claim.result_count;
END;
$function$;
