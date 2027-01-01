-- Orders no longer name a bot, so risk checks are per account only.

-- An account that was stopped as if it were a bot stays stopped. A control on a bot has nothing left to act on.
DELETE FROM boundary.account_risk_controls WHERE scope_type = 'BOT';
UPDATE boundary.account_risk_controls SET decision = 'REJECT' WHERE decision = 'DISABLED_BOT';
ALTER TABLE boundary.account_risk_controls
  DROP CONSTRAINT IF EXISTS account_risk_controls_scope_type_check,
  DROP CONSTRAINT IF EXISTS account_risk_controls_decision_check,
  ADD CONSTRAINT account_risk_controls_scope_type_check CHECK (scope_type = 'ACCOUNT'),
  ADD CONSTRAINT account_risk_controls_decision_check CHECK (decision IN ('ALLOW', 'REJECT', 'BACKPRESSURE'));

-- Past decisions keep their code, BOT_DISABLED, and say in words which bot it was.
UPDATE boundary.account_risk_decisions
  SET decision = 'REJECT', message = message || ' (bot ' || bot_id || ')'
  WHERE decision = 'DISABLED_BOT';
ALTER TABLE boundary.account_risk_decisions
  DROP CONSTRAINT IF EXISTS account_risk_decisions_decision_check,
  ADD CONSTRAINT account_risk_decisions_decision_check CHECK (decision IN ('REJECT', 'BACKPRESSURE')),
  DROP COLUMN bot_id; -- takes the index below with it
CREATE INDEX IF NOT EXISTS idx_account_risk_decisions_scope_time
  ON boundary.account_risk_decisions(account_id, decided_at DESC);

ALTER TABLE boundary.boundary_rejections DROP COLUMN bot_id;
