-- The results of commands, the orders they name, and the executions and trades; marks the orders whose state has to be
-- worked out again. An accepted order always wins over a refused one with the same id. Anything stored before must be
-- the same now, or the whole batch is refused.
--
-- "DO UPDATE ... WHERE FALSE" on the dirty table is deliberate: it takes the lock of a row that is there already
-- without writing it, so this waits for whoever is working on that order. DO NOTHING would lose the change.
CREATE OR REPLACE FUNCTION runtime.runtime_persist_submit_outcome_status_stage(p_outcomes jsonb)
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE
  persisted_count BIGINT := 0;
BEGIN
  IF p_outcomes IS NULL THEN
    RETURN 0;
  END IF;

  IF jsonb_typeof(p_outcomes) <> 'array' THEN
    RAISE EXCEPTION 'runtime submit outcomes payload must be a JSON array';
  END IF;

  WITH outcomes AS (
    SELECT outcome, ordinality::BIGINT AS outcome_ordinality, COALESCE((outcome->>'partitionId')::INTEGER, 0) AS partition_id
    FROM jsonb_array_elements(p_outcomes) WITH ORDINALITY AS outcome_rows(outcome, ordinality)
  ),
  parsed_trades AS MATERIALIZED (
    SELECT trade, COALESCE(outcome->>'runId', outcome#>>'{acceptedOrder,runId}', '') AS run_id, partition_id
    FROM outcomes
    CROSS JOIN LATERAL jsonb_array_elements(
      CASE
        WHEN jsonb_typeof(outcome->'trades') = 'array' THEN outcome->'trades'
        ELSE '[]'::jsonb
      END
    ) AS trade
  ),
  upsert_results AS (
    INSERT INTO runtime.submit_results(command_id, result_type, event_id, order_id, engine_order_id, code, reason, occurred_at, run_id, cancelled, matching_facts)
    SELECT
      outcome->>'commandId',
      outcome->>'resultType',
      outcome->>'eventId',
      outcome->>'orderId',
      outcome->>'engineOrderId',
      outcome->>'code',
      outcome->>'reason',
      outcome->>'occurredAt',
      COALESCE(outcome->>'runId', outcome#>>'{acceptedOrder,runId}', ''),
      NULLIF(outcome->'cancelled', 'null'::jsonb),
      COALESCE(outcome->'matchingFacts', jsonb_build_object('executions', COALESCE(outcome->'executions', '[]'::jsonb), 'trades', COALESCE(outcome->'trades', '[]'::jsonb)))
    FROM outcomes
    ON CONFLICT (command_id) DO UPDATE SET
      command_id = runtime.runtime_reject_submit_result_replay_conflict(EXCLUDED.command_id)
    WHERE ROW(
      runtime.submit_results.run_id,
      runtime.submit_results.result_type,
      runtime.submit_results.event_id,
      runtime.submit_results.order_id,
      runtime.submit_results.engine_order_id,
      runtime.submit_results.code,
      runtime.submit_results.reason,
      runtime.submit_results.occurred_at,
      runtime.submit_results.cancelled,
      runtime.submit_results.matching_facts
    ) IS DISTINCT FROM ROW(
      EXCLUDED.run_id,
      EXCLUDED.result_type,
      EXCLUDED.event_id,
      EXCLUDED.order_id,
      EXCLUDED.engine_order_id,
      EXCLUDED.code,
      EXCLUDED.reason,
      EXCLUDED.occurred_at,
      EXCLUDED.cancelled,
      EXCLUDED.matching_facts
    )
    RETURNING 1
  ),
  accepted_orders AS (
    SELECT DISTINCT ON (run_id, order_id, partition_id) accepted_order, partition_id
    FROM (
      SELECT outcome->'acceptedOrder' AS accepted_order, outcome_ordinality, partition_id,
        COALESCE(outcome#>>'{acceptedOrder,runId}', '') AS run_id, outcome#>>'{acceptedOrder,orderId}' AS order_id
      FROM outcomes
      WHERE jsonb_typeof(outcome->'acceptedOrder') = 'object'
    ) named
    ORDER BY run_id, order_id, partition_id, (accepted_order->>'engineOrderId' <> '') DESC, outcome_ordinality DESC
  ),
  upsert_orders AS (
    INSERT INTO runtime.orders(order_id, engine_order_id, instrument_id, participant_id, account_id, side, order_type, quantity_units, limit_price, currency, time_in_force, accepted_at, client_order_id, run_id, venue_session_id, partition_id)
    SELECT
      accepted_order->>'orderId',
      accepted_order->>'engineOrderId',
      accepted_order->>'instrumentId',
      accepted_order->>'participantId',
      accepted_order->>'accountId',
      accepted_order->>'side',
      accepted_order->>'orderType',
      accepted_order->>'quantityUnits',
      accepted_order->>'limitPrice',
      accepted_order->>'currency',
      accepted_order->>'timeInForce',
      accepted_order->>'acceptedAt',
      COALESCE(accepted_order->>'clientOrderId', ''),
      COALESCE(accepted_order->>'runId', ''),
      COALESCE(accepted_order->>'venueSessionId', ''),
      partition_id
    FROM accepted_orders
    WHERE accepted_order IS NOT NULL
      AND jsonb_typeof(accepted_order) = 'object'
    ON CONFLICT (run_id, order_id, partition_id) DO UPDATE SET
      engine_order_id = EXCLUDED.engine_order_id,
      instrument_id = EXCLUDED.instrument_id,
      participant_id = EXCLUDED.participant_id,
      account_id = EXCLUDED.account_id,
      side = EXCLUDED.side,
      order_type = EXCLUDED.order_type,
      quantity_units = EXCLUDED.quantity_units,
      limit_price = EXCLUDED.limit_price,
      currency = EXCLUDED.currency,
      time_in_force = EXCLUDED.time_in_force,
      accepted_at = EXCLUDED.accepted_at,
      client_order_id = EXCLUDED.client_order_id,
      venue_session_id = EXCLUDED.venue_session_id
    WHERE EXCLUDED.engine_order_id <> '' OR runtime.orders.engine_order_id = ''
    RETURNING 1
  ),
  insert_executions AS (
    INSERT INTO runtime.executions(event_id, execution_id, order_id, instrument_id, quantity_units, execution_price, currency, occurred_at, liquidity_role, run_id, partition_id)
    SELECT
      execution->>'eventId',
      execution->>'executionId',
      execution->>'orderId',
      execution->>'instrumentId',
      execution->>'quantityUnits',
      execution->>'executionPrice',
      execution->>'currency',
      execution->>'occurredAt',
      COALESCE(NULLIF(execution->>'liquidityRole', ''), 'UNSPECIFIED'),
      COALESCE(NULLIF(execution->>'runId', ''), outcome->>'runId', outcome#>>'{acceptedOrder,runId}', ''),
      partition_id
    FROM outcomes
    CROSS JOIN LATERAL jsonb_array_elements(
      CASE
        WHEN jsonb_typeof(outcome->'executions') = 'array' THEN outcome->'executions'
        ELSE '[]'::jsonb
      END
    ) AS execution
    ON CONFLICT (event_id) DO UPDATE SET
      event_id = runtime.runtime_reject_execution_replay_conflict(EXCLUDED.event_id)
    WHERE ROW(
      runtime.executions.execution_id,
      runtime.executions.order_id,
      runtime.executions.instrument_id,
      runtime.executions.quantity_units,
      runtime.executions.execution_price,
      runtime.executions.currency,
      runtime.executions.run_id,
      runtime.executions.partition_id,
      runtime.executions.occurred_at,
      runtime.executions.liquidity_role
    ) IS DISTINCT FROM ROW(
      EXCLUDED.execution_id,
      EXCLUDED.order_id,
      EXCLUDED.instrument_id,
      EXCLUDED.quantity_units,
      EXCLUDED.execution_price,
      EXCLUDED.currency,
      EXCLUDED.run_id,
      EXCLUDED.partition_id,
      EXCLUDED.occurred_at,
      EXCLUDED.liquidity_role
    )
    RETURNING 1
  ),
  insert_trades AS (
    INSERT INTO runtime.trades(event_id, trade_id, execution_id, buy_order_id, sell_order_id, instrument_id, quantity_units, price, currency, occurred_at, run_id, partition_id)
    SELECT
      trade->>'eventId',
      trade->>'tradeId',
      trade->>'executionId',
      trade->>'buyOrderId',
      trade->>'sellOrderId',
      trade->>'instrumentId',
      trade->>'quantityUnits',
      trade->>'price',
      trade->>'currency',
      trade->>'occurredAt',
      COALESCE(NULLIF(trade->>'runId', ''), run_id),
      partition_id
    FROM parsed_trades
    ON CONFLICT (event_id) DO UPDATE SET
      event_id = runtime.runtime_reject_trade_replay_conflict(EXCLUDED.event_id)
    WHERE ROW(
      runtime.trades.trade_id,
      runtime.trades.execution_id,
      runtime.trades.buy_order_id,
      runtime.trades.sell_order_id,
      runtime.trades.instrument_id,
      runtime.trades.quantity_units,
      runtime.trades.price,
      runtime.trades.currency,
      runtime.trades.run_id,
      runtime.trades.partition_id,
      runtime.trades.occurred_at
    ) IS DISTINCT FROM ROW(
      EXCLUDED.trade_id,
      EXCLUDED.execution_id,
      EXCLUDED.buy_order_id,
      EXCLUDED.sell_order_id,
      EXCLUDED.instrument_id,
      EXCLUDED.quantity_units,
      EXCLUDED.price,
      EXCLUDED.currency,
      EXCLUDED.run_id,
      EXCLUDED.partition_id,
      EXCLUDED.occurred_at
    )
    RETURNING 1
  ),
  dirty_ids AS (
    SELECT DISTINCT run_id, order_id, partition_id FROM (
      SELECT COALESCE(outcome->>'runId', outcome#>>'{acceptedOrder,runId}', '') AS run_id, outcome->>'orderId' AS order_id, partition_id FROM outcomes
      UNION ALL
      SELECT COALESCE(NULLIF(trade->>'runId', ''), run_id), trade_order.order_id, partition_id
      FROM parsed_trades
      CROSS JOIN LATERAL (VALUES (trade->>'buyOrderId'), (trade->>'sellOrderId')) AS trade_order(order_id)
    ) ids
    WHERE COALESCE(order_id, '') <> ''
  ),
  mark_dirty AS (
    INSERT INTO runtime.order_lifecycle_dirty AS dirty(run_id, order_id, partition_id)
    SELECT run_id, order_id, partition_id FROM dirty_ids
    ORDER BY run_id, order_id, partition_id
    ON CONFLICT (run_id, order_id, partition_id) DO UPDATE SET dirtied_at = dirty.dirtied_at WHERE FALSE
    RETURNING 1
  )
  SELECT COUNT(*) INTO persisted_count FROM outcomes;

  RETURN persisted_count;
END;
$function$;
