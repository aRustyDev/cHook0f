-- Isolated fixture schema. This is not wired to the hosted producer.
CREATE TABLE mlflow_policy (
  scope text NOT NULL, subscriber text NOT NULL, revision integer NOT NULL,
  enabled boolean NOT NULL, receiver text, signing_key_ref text, PRIMARY KEY (scope, subscriber)
);
CREATE TABLE mlflow_delivery (
  id text PRIMARY KEY, scope text NOT NULL, subscriber text NOT NULL,
  revision integer NOT NULL, body bytea NOT NULL, timestamp bigint NOT NULL,
  signing_key_ref text, outcome text NOT NULL DEFAULT 'pending',
  epoch integer NOT NULL DEFAULT 0, lease_until bigint NOT NULL DEFAULT 0,
  started_epoch integer NOT NULL DEFAULT 0,
  dispatch boolean NOT NULL DEFAULT false,
  FOREIGN KEY (scope, subscriber) REFERENCES mlflow_policy(scope, subscriber)
);
