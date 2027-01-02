CREATE SCHEMA IF NOT EXISTS runtime;

-- What happened to each order, one row per event. payload_sha256 is checked when an event is stored again; the payload
-- itself is in runtime_event_payloads, so that the rows the order views read stay small.
CREATE TABLE runtime.runtime_events (
  event_id              TEXT NOT NULL,
  event_type            TEXT NOT NULL,
  order_id              TEXT NOT NULL,
  trace_id              TEXT NOT NULL,
  causation_id          TEXT NOT NULL,
  correlation_id        TEXT NOT NULL,
  actor_id              TEXT NOT NULL DEFAULT '',
  producer              TEXT NOT NULL,
  schema_version        TEXT NOT NULL,
  sequence_number       BIGINT NOT NULL,
  payload_json          JSONB NOT NULL DEFAULT '{}'::jsonb,
  occurred_at           TEXT NOT NULL,
  created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
  event_id_uuid         UUID,
  occurred_at_ts        TIMESTAMPTZ,
  modify_quantity_units TEXT NOT NULL DEFAULT '',
  modify_limit_price    TEXT NOT NULL DEFAULT '',
  payload_sha256        BYTEA,
  run_id                TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (event_id)
);
CREATE INDEX idx_runtime_events_occurred_typed
  ON runtime.runtime_events (occurred_at_ts DESC, event_id_uuid DESC) WHERE occurred_at_ts IS NOT NULL;
CREATE INDEX idx_runtime_events_order_modified_lifecycle
  ON runtime.runtime_events (order_id, occurred_at_ts DESC NULLS LAST, occurred_at DESC, sequence_number DESC, event_id_uuid DESC NULLS LAST, event_id DESC)
  WHERE event_type = 'OrderModified';
CREATE INDEX idx_runtime_events_order_trace_sequence ON runtime.runtime_events (order_id, trace_id, sequence_number);
CREATE INDEX idx_runtime_events_run_order ON runtime.runtime_events (run_id, order_id, occurred_at);
CREATE INDEX idx_runtime_events_trace_sequence ON runtime.runtime_events (trace_id, sequence_number);

CREATE TABLE runtime.reference_instruments (
  instrument_id  TEXT NOT NULL,
  symbol         TEXT NOT NULL,
  quote_currency TEXT NOT NULL DEFAULT 'USD',
  PRIMARY KEY (instrument_id)
);

CREATE TABLE runtime.reference_participants (
  participant_id TEXT NOT NULL,
  name           TEXT NOT NULL,
  PRIMARY KEY (participant_id)
);

CREATE TABLE runtime.reference_accounts (
  account_id     TEXT NOT NULL,
  participant_id TEXT NOT NULL,
  PRIMARY KEY (account_id)
);

-- Order ids are unique within a run; orders without a run share the empty one.
CREATE TABLE runtime.orders (
  order_id           TEXT NOT NULL,
  engine_order_id    TEXT NOT NULL,
  instrument_id      TEXT NOT NULL,
  participant_id     TEXT NOT NULL,
  account_id         TEXT NOT NULL,
  side               TEXT NOT NULL,
  order_type         TEXT NOT NULL,
  quantity_units     TEXT NOT NULL,
  limit_price        TEXT NOT NULL,
  currency           TEXT NOT NULL,
  time_in_force      TEXT NOT NULL,
  accepted_at        TEXT NOT NULL,
  client_order_id    TEXT NOT NULL DEFAULT '',
  run_id             TEXT NOT NULL DEFAULT '',
  venue_session_id   TEXT NOT NULL DEFAULT '',
  quantity_units_num NUMERIC,
  limit_price_num    NUMERIC,
  accepted_at_ts     TIMESTAMPTZ,
  PRIMARY KEY (run_id, order_id)
);
CREATE INDEX idx_orders_accepted_typed ON runtime.orders (accepted_at_ts, order_id) WHERE accepted_at_ts IS NOT NULL;
CREATE INDEX idx_orders_participant_client_order_accepted_typed
  ON runtime.orders (participant_id, client_order_id, accepted_at_ts DESC)
  WHERE client_order_id <> '' AND accepted_at_ts IS NOT NULL;
CREATE INDEX idx_orders_participant_instrument_accepted_typed
  ON runtime.orders (participant_id, instrument_id, accepted_at_ts) WHERE accepted_at_ts IS NOT NULL;
CREATE INDEX runtime_orders_participant_client_order_id
  ON runtime.orders (participant_id, client_order_id) WHERE client_order_id <> '';

CREATE TABLE runtime.executions (
  event_id            TEXT NOT NULL,
  execution_id        TEXT NOT NULL,
  order_id            TEXT NOT NULL,
  instrument_id       TEXT NOT NULL,
  quantity_units      TEXT NOT NULL,
  execution_price     TEXT NOT NULL,
  currency            TEXT NOT NULL,
  occurred_at         TEXT NOT NULL,
  event_id_uuid       UUID,
  quantity_units_num  NUMERIC,
  execution_price_num NUMERIC,
  occurred_at_ts      TIMESTAMPTZ,
  liquidity_role      TEXT NOT NULL DEFAULT 'UNSPECIFIED',
  run_id              TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (event_id),
  CONSTRAINT chk_runtime_executions_liquidity_role CHECK (liquidity_role IN ('UNSPECIFIED', 'MAKER', 'TAKER'))
);
CREATE INDEX idx_executions_order_occurred ON runtime.executions (order_id, occurred_at);
CREATE INDEX idx_executions_order_occurred_typed
  ON runtime.executions (order_id, occurred_at_ts, event_id_uuid) WHERE occurred_at_ts IS NOT NULL;
CREATE INDEX idx_executions_run_order ON runtime.executions (run_id, order_id);

CREATE TABLE runtime.trades (
  event_id           TEXT NOT NULL,
  trade_id           TEXT NOT NULL,
  execution_id       TEXT NOT NULL,
  buy_order_id       TEXT NOT NULL,
  sell_order_id      TEXT NOT NULL,
  instrument_id      TEXT NOT NULL,
  quantity_units     TEXT NOT NULL,
  price              TEXT NOT NULL,
  currency           TEXT NOT NULL,
  occurred_at        TEXT NOT NULL,
  sequence           BIGINT GENERATED ALWAYS AS IDENTITY,
  event_id_uuid      UUID,
  quantity_units_num NUMERIC,
  price_num          NUMERIC,
  occurred_at_ts     TIMESTAMPTZ,
  run_id             TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (event_id)
);
CREATE INDEX idx_trades_buy_order_occurred ON runtime.trades (buy_order_id, occurred_at);
CREATE INDEX idx_trades_buy_order_occurred_typed
  ON runtime.trades (buy_order_id, occurred_at_ts, event_id_uuid) WHERE occurred_at_ts IS NOT NULL;
CREATE INDEX idx_trades_instrument_occurred_typed
  ON runtime.trades (instrument_id, occurred_at_ts, sequence) INCLUDE (price_num, quantity_units_num)
  WHERE occurred_at_ts IS NOT NULL AND price_num IS NOT NULL AND quantity_units_num IS NOT NULL;
CREATE INDEX idx_trades_instrument_sequence ON runtime.trades (instrument_id, sequence DESC);
CREATE INDEX idx_trades_run_buy_order ON runtime.trades (run_id, buy_order_id);
CREATE INDEX idx_trades_run_sell_order ON runtime.trades (run_id, sell_order_id);
CREATE INDEX idx_trades_sell_order_occurred ON runtime.trades (sell_order_id, occurred_at);
CREATE INDEX idx_trades_sell_order_occurred_typed
  ON runtime.trades (sell_order_id, occurred_at_ts, event_id_uuid) WHERE occurred_at_ts IS NOT NULL;

CREATE TABLE runtime.runtime_trace_sequences (
  trace_id      TEXT NOT NULL,
  next_sequence BIGINT NOT NULL,
  PRIMARY KEY (trace_id)
);

CREATE TABLE runtime.submit_results (
  command_id      TEXT NOT NULL,
  result_type     TEXT NOT NULL,
  event_id        TEXT NOT NULL,
  order_id        TEXT NOT NULL,
  engine_order_id TEXT NOT NULL,
  code            TEXT NOT NULL,
  reason          TEXT NOT NULL,
  occurred_at     TEXT NOT NULL,
  event_id_uuid   UUID,
  occurred_at_ts  TIMESTAMPTZ,
  run_id          TEXT NOT NULL DEFAULT '',
  cancelled       JSONB,
  matching_facts  JSONB,
  PRIMARY KEY (command_id)
);
CREATE INDEX idx_submit_results_event_uuid ON runtime.submit_results (event_id_uuid) WHERE event_id_uuid IS NOT NULL;
CREATE INDEX idx_submit_results_occurred_typed
  ON runtime.submit_results (occurred_at_ts DESC, command_id) WHERE occurred_at_ts IS NOT NULL;

-- How far the order views have come in each partition of the log.
CREATE TABLE runtime.projection_watermarks (
  projection_name    TEXT NOT NULL,
  partition_id       INTEGER NOT NULL,
  last_partition_seq BIGINT NOT NULL DEFAULT 0,
  last_projected_at  TIMESTAMPTZ,
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_error         TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (projection_name, partition_id)
);

-- The batches of results as the engine wrote them to the log. Never changed.
CREATE TABLE runtime.canonical_venue_event_batches (
  batch_id         TEXT NOT NULL,
  shard_id         TEXT NOT NULL,
  partition_id     INTEGER NOT NULL,
  command_stream   TEXT NOT NULL,
  event_stream     TEXT NOT NULL,
  first_sequence   BIGINT NOT NULL,
  last_sequence    BIGINT NOT NULL,
  command_count    INTEGER NOT NULL,
  payload_checksum TEXT NOT NULL,
  payload_format   TEXT NOT NULL DEFAULT 'venue-event-batch-json',
  payload_version  TEXT NOT NULL DEFAULT 'v1',
  payload_json     JSONB NOT NULL,
  created_at       TEXT NOT NULL,
  materialized_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at_ts    TIMESTAMPTZ,
  CONSTRAINT canonical_venue_event_batches_event_stream_batch_id_key UNIQUE (event_stream, batch_id),
  CONSTRAINT canonical_venue_event_batches_event_stream_partition_id_fir_key UNIQUE (event_stream, partition_id, first_sequence, last_sequence)
);
CREATE INDEX idx_canonical_venue_event_batches_created_typed
  ON runtime.canonical_venue_event_batches (created_at_ts, event_stream, batch_id) WHERE created_at_ts IS NOT NULL;
CREATE INDEX idx_canonical_venue_event_batches_partition_seq
  ON runtime.canonical_venue_event_batches (partition_id, first_sequence, last_sequence);

-- The result of every command, never changed. The order views are built from these rows, in the order of
-- stream_sequence, and can be built again from them.
CREATE TABLE runtime.canonical_command_outcomes (
  command_id      TEXT NOT NULL,
  batch_id        TEXT NOT NULL,
  shard_id        TEXT NOT NULL,
  partition_id    INTEGER NOT NULL,
  command_stream  TEXT NOT NULL,
  event_stream    TEXT NOT NULL,
  stream_sequence BIGINT NOT NULL,
  delivered_count BIGINT NOT NULL,
  command_type    TEXT NOT NULL,
  payload_hash    TEXT NOT NULL,
  instrument_id   TEXT NOT NULL,
  order_id        TEXT NOT NULL,
  result_status   TEXT NOT NULL,
  reject_code     TEXT NOT NULL,
  result_payload  JSONB NOT NULL DEFAULT '{}'::jsonb,
  materialized_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  occurred_at_ts  TIMESTAMPTZ,
  PRIMARY KEY (command_id),
  CONSTRAINT canonical_command_outcomes_event_stream_batch_id_stream_sequenc UNIQUE (event_stream, batch_id, stream_sequence)
);
CREATE INDEX idx_canonical_command_outcomes_occurred_typed
  ON runtime.canonical_command_outcomes (occurred_at_ts, partition_id, stream_sequence)
  WHERE occurred_at_ts IS NOT NULL;
CREATE UNIQUE INDEX idx_canonical_command_outcomes_partition_seq
  ON runtime.canonical_command_outcomes (partition_id, stream_sequence) INCLUDE (command_type);

CREATE TABLE runtime.market_data_snapshots (
  projection_name        TEXT NOT NULL,
  source_projection_name TEXT NOT NULL,
  instrument_id          TEXT NOT NULL,
  best_bid_price         TEXT NOT NULL DEFAULT '',
  best_bid_quantity      TEXT NOT NULL DEFAULT '',
  best_ask_price         TEXT NOT NULL DEFAULT '',
  best_ask_quantity      TEXT NOT NULL DEFAULT '',
  currency               TEXT NOT NULL DEFAULT '',
  last_partition_seq     BIGINT NOT NULL DEFAULT 0,
  lag                    BIGINT NOT NULL DEFAULT 0,
  updated_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
  best_bid_price_num     NUMERIC,
  best_bid_quantity_num  NUMERIC,
  best_ask_price_num     NUMERIC,
  best_ask_quantity_num  NUMERIC,
  PRIMARY KEY (projection_name, instrument_id)
);

CREATE TABLE runtime.order_lifecycle_state (
  order_id                     TEXT NOT NULL,
  engine_order_id              TEXT NOT NULL,
  instrument_id                TEXT NOT NULL,
  participant_id               TEXT NOT NULL,
  account_id                   TEXT NOT NULL,
  side                         TEXT NOT NULL,
  order_type                   TEXT NOT NULL,
  original_quantity_units      TEXT NOT NULL,
  remaining_quantity_units     TEXT NOT NULL,
  filled_quantity_units        TEXT NOT NULL,
  limit_price                  TEXT NOT NULL,
  currency                     TEXT NOT NULL,
  time_in_force                TEXT NOT NULL,
  status                       TEXT NOT NULL,
  accepted_at                  TEXT NOT NULL,
  last_event_at                TEXT NOT NULL,
  updated_at                   TIMESTAMPTZ NOT NULL DEFAULT now(),
  original_quantity_units_num  NUMERIC,
  remaining_quantity_units_num NUMERIC,
  filled_quantity_units_num    NUMERIC,
  limit_price_num              NUMERIC,
  run_id                       TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (run_id, order_id)
);
CREATE INDEX idx_order_lifecycle_state_book ON runtime.order_lifecycle_state (instrument_id, status, side, limit_price);
CREATE INDEX idx_order_lifecycle_state_book_ask_native
  ON runtime.order_lifecycle_state (instrument_id, limit_price_num, order_id) INCLUDE (remaining_quantity_units_num, currency)
  WHERE order_type = 'LIMIT' AND side = 'SELL' AND status IN ('OPEN', 'PARTIALLY_FILLED')
    AND limit_price_num IS NOT NULL AND remaining_quantity_units_num > 0;
CREATE INDEX idx_order_lifecycle_state_book_bid_native
  ON runtime.order_lifecycle_state (instrument_id, limit_price_num DESC, order_id) INCLUDE (remaining_quantity_units_num, currency)
  WHERE order_type = 'LIMIT' AND side = 'BUY' AND status IN ('OPEN', 'PARTIALLY_FILLED')
    AND limit_price_num IS NOT NULL AND remaining_quantity_units_num > 0;
CREATE INDEX idx_order_lifecycle_state_book_currency
  ON runtime.order_lifecycle_state (instrument_id, currency DESC NULLS LAST)
  WHERE order_type = 'LIMIT' AND status IN ('OPEN', 'PARTIALLY_FILLED') AND limit_price_num IS NOT NULL
    AND remaining_quantity_units_num > 0;

-- Orders and instruments whose view has to be worked out again. These two tables must stay logged: the results are
-- already marked as shown, so after a crash nothing else would say that the views are behind.
CREATE TABLE runtime.order_lifecycle_dirty (
  order_id   TEXT NOT NULL,
  dirtied_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  run_id     TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (run_id, order_id)
);
CREATE INDEX idx_order_lifecycle_dirty_dirtied_at ON runtime.order_lifecycle_dirty (dirtied_at);

CREATE TABLE runtime.market_data_snapshot_dirty (
  instrument_id TEXT NOT NULL,
  dirtied_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (instrument_id)
);
CREATE INDEX idx_market_data_snapshot_dirty_dirtied_at ON runtime.market_data_snapshot_dirty (dirtied_at);

CREATE TABLE runtime.runtime_event_payloads (
  event_id     TEXT NOT NULL,
  payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
  PRIMARY KEY (event_id)
);

-- Which batches of results the order views have taken, so that a batch sent again after a lost answer has no second
-- effect.
CREATE TABLE runtime.projection_batch_claims (
  batch_identity    TEXT NOT NULL,
  identity_version  SMALLINT NOT NULL,
  projection_name   TEXT NOT NULL,
  event_stream      TEXT NOT NULL,
  projection_stage  TEXT NOT NULL,
  include_fills     BOOLEAN NOT NULL,
  candidate_count   INTEGER NOT NULL,
  status            TEXT NOT NULL,
  result_count      BIGINT,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  retry_deadline_at TIMESTAMPTZ NOT NULL,
  retry_horizon_ms  BIGINT NOT NULL,
  completed_at      TIMESTAMPTZ,
  retain_until      TIMESTAMPTZ,
  PRIMARY KEY (batch_identity),
  CONSTRAINT projection_batch_claims_batch_identity_check CHECK (batch_identity ~ '^[0-9a-f]{64}$'),
  CONSTRAINT projection_batch_claims_candidate_count_check CHECK (candidate_count > 0),
  CONSTRAINT projection_batch_claims_check CHECK ((status = 'in-progress' AND result_count IS NULL AND completed_at IS NULL) OR (status = 'completed' AND result_count IS NOT NULL AND completed_at IS NOT NULL)),
  CONSTRAINT projection_batch_claims_identity_version_check CHECK (identity_version = 1),
  CONSTRAINT projection_batch_claims_projection_stage_check CHECK (projection_stage IN ('full', 'command-status', 'timeline')),
  CONSTRAINT projection_batch_claims_result_count_matches_candidates CHECK (result_count IS NULL OR result_count = candidate_count),
  CONSTRAINT projection_batch_claims_retry_horizon_ms_check CHECK (retry_horizon_ms > 0),
  CONSTRAINT projection_batch_claims_status_check CHECK (status IN ('in-progress', 'completed'))
);
CREATE INDEX idx_projection_batch_claims_cleanup
  ON runtime.projection_batch_claims (retry_deadline_at, batch_identity) WHERE status = 'completed';

CREATE TABLE runtime.projection_batch_claim_frontiers (
  batch_identity      TEXT NOT NULL,
  partition_id        INTEGER NOT NULL,
  max_stream_sequence BIGINT NOT NULL,
  PRIMARY KEY (batch_identity, partition_id),
  CONSTRAINT projection_batch_claim_frontiers_batch_identity_fkey FOREIGN KEY (batch_identity) REFERENCES runtime.projection_batch_claims(batch_identity) ON DELETE CASCADE
);
