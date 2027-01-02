CREATE SCHEMA IF NOT EXISTS auth;

CREATE TABLE auth.auth_roles (
  role_id     TEXT NOT NULL,
  permissions TEXT NOT NULL,
  PRIMARY KEY (role_id)
);

CREATE TABLE auth.auth_actor_roles (
  actor_id TEXT NOT NULL,
  role_id  TEXT NOT NULL,
  PRIMARY KEY (actor_id, role_id)
);
