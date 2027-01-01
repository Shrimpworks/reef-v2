-- Show each order as the engine has it. The order views went wrong in four ways:
--  1. A refused order with a taken id overwrote the details of the real one, and two orders with one id in the same
--     batch stopped the projection for good. An accepted order now always wins over a refused one.
--  2. Any refusal that named an order showed it as REJECTED. Now only an order that was never accepted is.
--  3. A cancel or a change of an order that belongs to a run was filed under no run. Their results name it now.
--  4. Of several changes to one order, the one with the latest client time counted, or any of them if the times were
--     equal. Now the last one in the log counts.
--
-- Only these lines of the installed functions change; anything unexpected in them stops the migration.
DO $migration$
DECLARE
  change RECORD;
  target RECORD;
  definition TEXT;
  done BOOLEAN;
BEGIN
  FOR change IN SELECT * FROM (VALUES
    ('runtime_persist_submit_outcome_status_stage',
$old$    SELECT NULLIF(outcome->'acceptedOrder', 'null'::jsonb) AS accepted_order
    FROM outcomes
  ),$old$,
$new$    SELECT DISTINCT ON (run_id, order_id) accepted_order
    FROM (
      SELECT outcome->'acceptedOrder' AS accepted_order, outcome_ordinality,
        COALESCE(outcome#>>'{acceptedOrder,runId}', '') AS run_id, outcome#>>'{acceptedOrder,orderId}' AS order_id
      FROM outcomes
      WHERE jsonb_typeof(outcome->'acceptedOrder') = 'object'
    ) named
    ORDER BY run_id, order_id, (accepted_order->>'engineOrderId' <> '') DESC, outcome_ordinality DESC
  ),$new$),
    ('runtime_persist_submit_outcome_status_stage',
$old$      venue_session_id = EXCLUDED.venue_session_id
    RETURNING 1$old$,
$new$      venue_session_id = EXCLUDED.venue_session_id
    WHERE EXCLUDED.engine_order_id <> '' OR runtime.orders.engine_order_id = ''
    RETURNING 1$new$),
    ('runtime_project_order_lifecycle_state',
$old$BOOL_OR(event_type = 'OrderRejected') AS rejected$old$,
$new$BOOL_OR(event_type = 'OrderRejected') AND NOT BOOL_OR(event_type = 'OrderAccepted') AS rejected$new$),
    ('runtime_project_order_lifecycle_state',
$old$    ORDER BY run_id, order_id,
      occurred_at_ts DESC NULLS LAST,$old$,
$new$    ORDER BY run_id, order_id,
      CASE WHEN producer = 'venue-event-batch-projector' THEN sequence_number END DESC NULLS LAST,
      occurred_at_ts DESC NULLS LAST,$new$),
    ('runtime_project_canonical_command_outcome%',
$old$'resultType', result_status,$old$,
$new$'streamSequence', stream_sequence, 'resultType', result_status,$new$),
    ('runtime_project_canonical_command_outcome%',
$old$COALESCE(NULLIF(order_payload->>'runId', ''), command_payload->>'runId', '')$old$,
$new$COALESCE(NULLIF(order_payload->>'runId', ''), NULLIF(result_payload->>'runId', ''), command_payload->>'runId', '')$new$)
  ) AS changes(function_name, old_text, new_text)
  LOOP
    done := FALSE;
    FOR target IN
      SELECT p.oid FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
      WHERE n.nspname = 'runtime' AND p.proname LIKE change.function_name
    LOOP
      definition := pg_get_functiondef(target.oid);
      IF position(change.old_text IN definition) > 0 THEN
        EXECUTE replace(definition, change.old_text, change.new_text);
        done := TRUE;
      END IF;
    END LOOP;
    IF NOT done THEN
      RAISE EXCEPTION 'no function like % has the lines this migration changes', change.function_name;
    END IF;
  END LOOP;
END;
$migration$;
