-- Isolated fixture schema. This is not wired to the hosted producer.
CREATE SEQUENCE mlflow_hint_order;
CREATE TABLE mlflow_policy (
  scope text NOT NULL, subscriber text NOT NULL, revision integer NOT NULL,
  enabled boolean NOT NULL, receiver text, signing_key_ref text, PRIMARY KEY (scope, subscriber)
);
CREATE TABLE mlflow_delivery (
  id text PRIMARY KEY, scope text NOT NULL, subscriber text NOT NULL,
  revision integer NOT NULL, body bytea NOT NULL, timestamp bigint NOT NULL,
  signing_key_ref text, outcome text NOT NULL DEFAULT 'pending', last_result text,
  epoch integer NOT NULL DEFAULT 0, lease_until bigint NOT NULL DEFAULT 0,
  started_epoch integer NOT NULL DEFAULT 0,
  attempts integer NOT NULL DEFAULT 0, send_limit integer NOT NULL DEFAULT 24 CHECK (send_limit BETWEEN 1 AND 1000), due_at bigint NOT NULL DEFAULT 0,
  hint_after bigint NOT NULL DEFAULT 0, hint_order bigint NOT NULL DEFAULT nextval('mlflow_hint_order'),
  dispatch boolean NOT NULL DEFAULT false, active boolean NOT NULL DEFAULT true,
  FOREIGN KEY (scope, subscriber) REFERENCES mlflow_policy(scope, subscriber)
);
CREATE TABLE mlflow_replay (
  scope text NOT NULL, original_id text NOT NULL REFERENCES mlflow_delivery(id),
  command text NOT NULL, delivery_id text NOT NULL UNIQUE REFERENCES mlflow_delivery(id),
  actor text NOT NULL, guarded boolean NOT NULL DEFAULT false, PRIMARY KEY(scope,original_id,command)
);
CREATE TABLE mlflow_attempt_receipt (
  delivery_id text NOT NULL REFERENCES mlflow_delivery(id), epoch integer NOT NULL,
  outcome text NOT NULL, result_class text NOT NULL, recorded_at bigint NOT NULL,
  retry_delay bigint, PRIMARY KEY(delivery_id,epoch)
);
CREATE TABLE mlflow_attempt_start (
  delivery_id text NOT NULL REFERENCES mlflow_delivery(id), epoch integer NOT NULL,
  started_at bigint, send_authorized_at bigint, PRIMARY KEY(delivery_id,epoch)
);
CREATE TABLE mlflow_legacy_result (
  delivery_id text PRIMARY KEY REFERENCES mlflow_delivery(id),
  outcome text NOT NULL, result_class text NOT NULL
);
CREATE TABLE mlflow_upgrade_state (name text PRIMARY KEY);
INSERT INTO mlflow_upgrade_state VALUES ('attempt-receipt-v1'),('attempt-start-v1');
