CREATE SCHEMA IF NOT EXISTS admin;

CREATE TABLE admin.users (
  reef_user_id   TEXT NOT NULL,
  github_user_id BIGINT NOT NULL,
  github_login   TEXT NOT NULL,
  display_name   TEXT NOT NULL DEFAULT '',
  trust_state    TEXT NOT NULL DEFAULT 'new',
  created_at     TIMESTAMPTZ NOT NULL,
  last_seen_at   TIMESTAMPTZ NOT NULL,
  updated_at     TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (reef_user_id),
  CONSTRAINT users_github_user_id_key UNIQUE (github_user_id),
  CONSTRAINT users_github_login_check CHECK (github_login ~ '^[A-Za-z0-9]([A-Za-z0-9-]{0,37}[A-Za-z0-9])?$'),
  CONSTRAINT users_github_user_id_check CHECK (github_user_id > 0),
  CONSTRAINT users_trust_state_check CHECK (trust_state IN ('new', 'trusted', 'limited', 'banned'))
);
CREATE INDEX idx_admin_users_github_login ON admin.users (github_login);

CREATE TABLE admin.roles (
  role_id     TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  created_at  TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (role_id)
);

CREATE TABLE admin.user_roles (
  reef_user_id TEXT NOT NULL,
  role_id      TEXT NOT NULL,
  assigned_by  TEXT NOT NULL,
  assigned_at  TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (reef_user_id, role_id),
  CONSTRAINT user_roles_reef_user_id_fkey FOREIGN KEY (reef_user_id) REFERENCES admin.users(reef_user_id),
  CONSTRAINT user_roles_role_id_fkey FOREIGN KEY (role_id) REFERENCES admin.roles(role_id)
);
CREATE INDEX idx_admin_user_roles_role ON admin.user_roles (role_id);

CREATE TABLE admin.audit_events (
  event_id    TEXT NOT NULL,
  actor_id    TEXT NOT NULL,
  event_type  TEXT NOT NULL,
  target_type TEXT NOT NULL,
  target_id   TEXT NOT NULL,
  detail      TEXT NOT NULL DEFAULT '',
  occurred_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (event_id)
);
CREATE INDEX idx_admin_audit_target ON admin.audit_events (target_type, target_id, occurred_at DESC);

CREATE TABLE admin.oauth_states (
  state_hash    TEXT NOT NULL,
  provider      TEXT NOT NULL,
  redirect_path TEXT NOT NULL DEFAULT '/',
  created_at    TIMESTAMPTZ NOT NULL,
  expires_at    TIMESTAMPTZ NOT NULL,
  consumed_at   TIMESTAMPTZ,
  PRIMARY KEY (state_hash),
  CONSTRAINT oauth_states_check CHECK (expires_at > created_at),
  CONSTRAINT oauth_states_provider_check CHECK (provider = 'github'),
  CONSTRAINT oauth_states_redirect_path_check CHECK ((redirect_path LIKE '/%') AND (redirect_path NOT LIKE '//%')),
  CONSTRAINT oauth_states_state_hash_check CHECK (length(state_hash) = 64)
);
CREATE INDEX idx_admin_oauth_states_expiry ON admin.oauth_states (expires_at);

CREATE TABLE admin.sessions (
  session_hash  TEXT NOT NULL,
  reef_user_id  TEXT NOT NULL,
  auth_provider TEXT NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL,
  expires_at    TIMESTAMPTZ NOT NULL,
  last_seen_at  TIMESTAMPTZ NOT NULL,
  revoked_at    TIMESTAMPTZ,
  PRIMARY KEY (session_hash),
  CONSTRAINT sessions_reef_user_id_fkey FOREIGN KEY (reef_user_id) REFERENCES admin.users(reef_user_id),
  CONSTRAINT sessions_auth_provider_check CHECK (auth_provider = 'github'),
  CONSTRAINT sessions_check CHECK (expires_at > created_at),
  CONSTRAINT sessions_session_hash_check CHECK (length(session_hash) = 64)
);
CREATE INDEX idx_admin_sessions_user ON admin.sessions (reef_user_id, expires_at);

CREATE TABLE admin.service_tokens (
  token_id         TEXT NOT NULL,
  token_hash       TEXT NOT NULL,
  token_family     TEXT NOT NULL,
  subject_actor_id TEXT NOT NULL,
  created_at       TIMESTAMPTZ NOT NULL,
  expires_at       TIMESTAMPTZ,
  last_used_at     TIMESTAMPTZ,
  revoked_at       TIMESTAMPTZ,
  PRIMARY KEY (token_id),
  CONSTRAINT service_tokens_token_hash_key UNIQUE (token_hash),
  CONSTRAINT service_tokens_token_family_check CHECK (token_family IN ('ci', 'sim', 'run-plane', 'admin')),
  CONSTRAINT service_tokens_token_hash_check CHECK (length(token_hash) = 64)
);
CREATE INDEX idx_admin_service_tokens_family ON admin.service_tokens (token_family, expires_at);
