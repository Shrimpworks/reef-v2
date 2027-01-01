-- Work out the state of a batch of orders one order at a time. The fills and events of the whole batch used to be added
-- up first and joined to the orders after. The planner expects one row from such a sum, so it picked nested loops and
-- repeated the sums for every order: work with the square of the batch. Meanwhile the orders stayed locked, and whoever
-- wanted to add results for them waited. Looking each order up by its own key leaves the planner no such choice.
DO $migration$
DECLARE
  change RECORD;
  definition TEXT := pg_get_functiondef('runtime.runtime_project_order_lifecycle_state(integer)'::regprocedure);
BEGIN
  FOR change IN SELECT * FROM (VALUES
($old$  execution_totals AS (
    SELECT
      run_id, order_id,
      SUM(quantity_units::NUMERIC) AS filled_quantity_units
    FROM runtime.executions
    WHERE (run_id, order_id) IN (SELECT run_id, order_id FROM selected_dirty)
      AND quantity_units ~ '^[0-9]+(\.[0-9]+)?$'
    GROUP BY run_id, order_id
  ),
  latest_modify AS (
    SELECT DISTINCT ON (run_id, order_id)
      run_id, order_id,
      COALESCE(NULLIF(modify_quantity_units, ''), '') AS modified_quantity_units,
      COALESCE(NULLIF(modify_limit_price, ''), '') AS modified_limit_price,
      occurred_at
    FROM runtime.runtime_events
    WHERE event_type = 'OrderModified'
      AND (run_id, order_id) IN (SELECT run_id, order_id FROM selected_dirty)
    ORDER BY run_id, order_id,
      CASE WHEN producer = 'venue-event-batch-projector' THEN sequence_number END DESC NULLS LAST,
      occurred_at_ts DESC NULLS LAST,
      occurred_at DESC,
      sequence_number DESC,
      event_id_uuid DESC NULLS LAST,
      event_id DESC
  ),
  order_event_state AS (
    SELECT
      run_id, order_id,
      BOOL_OR(event_type = 'OrderCancelled') AS cancelled,
      BOOL_OR(event_type = 'OrderRejected') AND NOT BOOL_OR(event_type = 'OrderAccepted') AS rejected,
      COALESCE(MAX(NULLIF(occurred_at, '')), '') AS last_event_at
    FROM runtime.runtime_events
    WHERE (run_id, order_id) IN (SELECT run_id, order_id FROM selected_dirty)
    GROUP BY run_id, order_id
  ),
  shaped AS ($old$,
$new$  shaped AS ($new$),
($old$    LEFT JOIN execution_totals ON execution_totals.run_id = orders.run_id AND execution_totals.order_id = orders.order_id
    LEFT JOIN latest_modify ON latest_modify.run_id = orders.run_id AND latest_modify.order_id = orders.order_id
    LEFT JOIN order_event_state ON order_event_state.run_id = orders.run_id AND order_event_state.order_id = orders.order_id
$old$,
$new$    LEFT JOIN LATERAL (
      SELECT SUM(quantity_units::NUMERIC) AS filled_quantity_units
      FROM runtime.executions fill
      WHERE fill.run_id = orders.run_id AND fill.order_id = orders.order_id
        AND quantity_units ~ '^[0-9]+(\.[0-9]+)?$'
    ) execution_totals ON TRUE
    LEFT JOIN LATERAL (
      SELECT
        COALESCE(NULLIF(modify_quantity_units, ''), '') AS modified_quantity_units,
        COALESCE(NULLIF(modify_limit_price, ''), '') AS modified_limit_price
      FROM runtime.runtime_events event
      WHERE event_type = 'OrderModified' AND event.run_id = orders.run_id AND event.order_id = orders.order_id
      ORDER BY
        CASE WHEN producer = 'venue-event-batch-projector' THEN sequence_number END DESC NULLS LAST,
        occurred_at_ts DESC NULLS LAST,
        occurred_at DESC,
        sequence_number DESC,
        event_id_uuid DESC NULLS LAST,
        event_id DESC
      LIMIT 1
    ) latest_modify ON TRUE
    LEFT JOIN LATERAL (
      SELECT
        BOOL_OR(event_type = 'OrderCancelled') AS cancelled,
        BOOL_OR(event_type = 'OrderRejected') AND NOT BOOL_OR(event_type = 'OrderAccepted') AS rejected,
        COALESCE(MAX(NULLIF(occurred_at, '')), '') AS last_event_at
      FROM runtime.runtime_events event
      WHERE event.run_id = orders.run_id AND event.order_id = orders.order_id
    ) order_event_state ON TRUE
$new$)
  ) AS changes(old_text, new_text)
  LOOP
    IF position(change.old_text IN definition) = 0 THEN
      RAISE EXCEPTION 'runtime_project_order_lifecycle_state has not the lines this migration changes';
    END IF;
    definition := replace(definition, change.old_text, change.new_text);
  END LOOP;
  EXECUTE definition;
END;
$migration$;
