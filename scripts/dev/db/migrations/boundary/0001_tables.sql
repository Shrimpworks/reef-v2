CREATE SCHEMA IF NOT EXISTS boundary;

CREATE TABLE boundary.api_idempotency_records (
  client_id       TEXT NOT NULL,
  route           TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  status          TEXT NOT NULL,
  payload         TEXT NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at      TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (client_id, route, idempotency_key)
);

CREATE TABLE boundary.api_command_captures (
  client_id         TEXT NOT NULL,
  route             TEXT NOT NULL,
  idempotency_key   TEXT NOT NULL,
  command_id        TEXT NOT NULL DEFAULT '',
  request_payload   TEXT NOT NULL,
  status            TEXT NOT NULL,
  response_status   INTEGER NOT NULL DEFAULT 0,
  response_payload  TEXT NOT NULL DEFAULT '',
  error_class       TEXT NOT NULL DEFAULT '',
  error_message     TEXT NOT NULL DEFAULT '',
  created_at        TEXT NOT NULL DEFAULT '',
  last_updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  correlation_id    TEXT NOT NULL DEFAULT '',
  first_received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (client_id, route, idempotency_key)
);
CREATE INDEX idx_api_command_captures_status_updated ON boundary.api_command_captures (status, last_updated_at DESC);

CREATE TABLE boundary.stream_command_intake (
  scope           TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  payload_hash    TEXT NOT NULL,
  command_id      TEXT NOT NULL,
  route           TEXT NOT NULL,
  subject         TEXT NOT NULL,
  stream_name     TEXT NOT NULL,
  partition       INTEGER NOT NULL,
  stream_sequence BIGINT NOT NULL DEFAULT 0,
  published       BOOLEAN NOT NULL DEFAULT false,
  first_seen_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at    TIMESTAMPTZ,
  client_id       TEXT NOT NULL DEFAULT '',
  participant_id  TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (scope, idempotency_key),
  CONSTRAINT stream_command_intake_command_id_key UNIQUE (command_id)
);
CREATE INDEX idx_stream_command_intake_command_id ON boundary.stream_command_intake (command_id);

CREATE TABLE boundary.account_risk_controls (
  scope_type         TEXT NOT NULL,
  scope_id           TEXT NOT NULL,
  decision           TEXT NOT NULL,
  reason             TEXT NOT NULL DEFAULT '',
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  max_quantity_units TEXT NOT NULL DEFAULT '',
  max_notional       TEXT NOT NULL DEFAULT '',
  currency           TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (scope_type, scope_id),
  CONSTRAINT account_risk_controls_decision_check CHECK (decision IN ('ALLOW', 'REJECT', 'BACKPRESSURE')),
  CONSTRAINT account_risk_controls_scope_type_check CHECK (scope_type = 'ACCOUNT')
);

CREATE TABLE boundary.account_risk_decisions (
  decision_id      TEXT NOT NULL,
  decided_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  decision         TEXT NOT NULL,
  code             TEXT NOT NULL,
  message          TEXT NOT NULL,
  client_id        TEXT NOT NULL,
  route            TEXT NOT NULL,
  command_type     TEXT NOT NULL,
  command_id       TEXT NOT NULL,
  idempotency_key  TEXT NOT NULL,
  correlation_id   TEXT NOT NULL,
  actor_id         TEXT NOT NULL,
  participant_id   TEXT NOT NULL,
  account_id       TEXT NOT NULL,
  run_id           TEXT NOT NULL,
  venue_session_id TEXT NOT NULL,
  instrument_id    TEXT NOT NULL,
  order_id         TEXT NOT NULL,
  payload_hash     TEXT NOT NULL,
  quantity_units   TEXT NOT NULL DEFAULT '',
  limit_price      TEXT NOT NULL DEFAULT '',
  currency         TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (decision_id),
  CONSTRAINT account_risk_decisions_decision_check CHECK (decision IN ('REJECT', 'BACKPRESSURE'))
);
CREATE INDEX idx_account_risk_decisions_scope_time ON boundary.account_risk_decisions (account_id, decided_at DESC);

CREATE TABLE boundary.command_circuit_breakers (
  scope_type TEXT NOT NULL,
  scope_id   TEXT NOT NULL,
  tripped    BOOLEAN NOT NULL,
  reason     TEXT NOT NULL DEFAULT '',
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (scope_type, scope_id),
  CONSTRAINT command_circuit_breakers_scope_type_check CHECK (scope_type IN ('GLOBAL', 'VENUE_SESSION', 'INSTRUMENT'))
);

CREATE TABLE boundary.instrument_price_collars (
  instrument_id TEXT NOT NULL,
  min_price     TEXT NOT NULL DEFAULT '',
  max_price     TEXT NOT NULL DEFAULT '',
  currency      TEXT NOT NULL DEFAULT '',
  reason        TEXT NOT NULL DEFAULT '',
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (instrument_id)
);

CREATE TABLE boundary.boundary_rejections (
  rejection_id     TEXT NOT NULL,
  rejected_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  guardrail_type   TEXT NOT NULL,
  scope_type       TEXT NOT NULL DEFAULT '',
  scope_id         TEXT NOT NULL DEFAULT '',
  status           INTEGER NOT NULL,
  code             TEXT NOT NULL,
  message          TEXT NOT NULL,
  client_id        TEXT NOT NULL,
  route            TEXT NOT NULL,
  command_type     TEXT NOT NULL,
  command_id       TEXT NOT NULL,
  idempotency_key  TEXT NOT NULL,
  correlation_id   TEXT NOT NULL,
  actor_id         TEXT NOT NULL,
  participant_id   TEXT NOT NULL,
  account_id       TEXT NOT NULL,
  run_id           TEXT NOT NULL,
  venue_session_id TEXT NOT NULL,
  instrument_id    TEXT NOT NULL,
  order_id         TEXT NOT NULL,
  quantity_units   TEXT NOT NULL DEFAULT '',
  limit_price      TEXT NOT NULL DEFAULT '',
  currency         TEXT NOT NULL DEFAULT '',
  payload_hash     TEXT NOT NULL,
  PRIMARY KEY (rejection_id)
);
CREATE INDEX idx_boundary_rejections_guardrail_time ON boundary.boundary_rejections (guardrail_type, rejected_at DESC);
