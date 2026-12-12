CREATE TABLE event (
  event_id uuid PRIMARY KEY,
  application_id uuid NOT NULL,
  event_type_name text NOT NULL,
  payload bytea NOT NULL,
  payload_content_type text NOT NULL,
  occurred_at timestamptz NOT NULL,
  received_at timestamptz NOT NULL,
  labels jsonb NOT NULL,
  metadata jsonb,
  fingerprint text NOT NULL,
  latest_run integer NOT NULL DEFAULT 0
);
CREATE INDEX event_scope_history ON event(application_id, received_at DESC, event_id);
CREATE TABLE subscription (
  id text PRIMARY KEY,
  application_id uuid NOT NULL,
  event_type text NOT NULL,
  required_labels jsonb NOT NULL,
  receiver text NOT NULL,
  key_ref text NOT NULL,
  key_version integer NOT NULL CHECK (key_version > 0),
  enabled boolean NOT NULL DEFAULT true
);
CREATE TABLE attempt (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id uuid NOT NULL REFERENCES event,
  run integer NOT NULL,
  subscription_id text NOT NULL REFERENCES subscription,
  previous bigint UNIQUE REFERENCES attempt,
  receiver text NOT NULL,
  key_ref text NOT NULL,
  key_version integer NOT NULL CHECK (key_version > 0),
  due_at bigint NOT NULL,
  epoch integer NOT NULL DEFAULT 0,
  lease_until bigint,
  started_epoch integer NOT NULL DEFAULT 0,
  started_key_version integer,
  state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'leased', 'succeeded', 'retried', 'failed'))
);
CREATE UNIQUE INDEX one_initial_attempt ON attempt(event_id, run, subscription_id) WHERE previous IS NULL;
CREATE INDEX repair_due ON attempt(due_at, id) WHERE state IN ('pending', 'leased');
CREATE TABLE outbox (
  attempt_id bigint PRIMARY KEY REFERENCES attempt,
  published_at bigint
);
