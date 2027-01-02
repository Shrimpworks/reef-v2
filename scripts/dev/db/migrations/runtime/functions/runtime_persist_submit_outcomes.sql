-- Store the results of a batch of commands for the order views. The work has two stages: 'command-status' writes what
-- the state of an order is worked out from, 'timeline' writes the events and their payloads; 'full' is both.
CREATE OR REPLACE FUNCTION runtime.runtime_persist_submit_outcomes(p_outcomes jsonb)
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
BEGIN
  RETURN runtime.runtime_persist_submit_outcomes(p_outcomes, 'full');
END;
$function$;

CREATE OR REPLACE FUNCTION runtime.runtime_persist_submit_outcomes(p_outcomes jsonb, p_projection_stage text)
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE
  normalized_stage TEXT := LOWER(COALESCE(NULLIF(p_projection_stage, ''), 'full'));
  persisted_count BIGINT := 0;
BEGIN
  IF normalized_stage IN ('full', 'all') THEN
    persisted_count := runtime.runtime_persist_submit_outcome_status_stage(p_outcomes);
    PERFORM runtime.runtime_persist_submit_outcome_timeline_stage(p_outcomes);
    RETURN persisted_count;
  END IF;

  IF normalized_stage IN ('command-status', 'status', 'lifecycle', 'core') THEN
    RETURN runtime.runtime_persist_submit_outcome_status_stage(p_outcomes);
  END IF;

  IF normalized_stage IN ('timeline', 'event-timeline', 'events') THEN
    RETURN runtime.runtime_persist_submit_outcome_timeline_stage(p_outcomes);
  END IF;

  RAISE EXCEPTION 'unsupported submit outcome projection stage: %', p_projection_stage;
END;
$function$;
