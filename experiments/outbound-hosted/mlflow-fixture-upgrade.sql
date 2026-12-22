-- Fixture-only upgrade. It does not reconstruct overwritten attempt history.
BEGIN;
LOCK TABLE mlflow_delivery IN ACCESS EXCLUSIVE MODE;
CREATE SEQUENCE IF NOT EXISTS mlflow_hint_order;
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS last_result text;
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS epoch integer NOT NULL DEFAULT 0;
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS lease_until bigint NOT NULL DEFAULT 0;
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS started_epoch integer NOT NULL DEFAULT 0;
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0;
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS send_limit integer NOT NULL DEFAULT 24 CHECK (send_limit BETWEEN 1 AND 1000);
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS due_at bigint NOT NULL DEFAULT 0;
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS hint_after bigint NOT NULL DEFAULT 0;
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS hint_order bigint NOT NULL DEFAULT 0;
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS dispatch boolean NOT NULL DEFAULT false;
ALTER TABLE mlflow_delivery ADD COLUMN IF NOT EXISTS active boolean NOT NULL DEFAULT true;
SELECT setval('mlflow_hint_order', GREATEST(COALESCE((SELECT max(hint_order) FROM mlflow_delivery),0),
  (SELECT last_value FROM mlflow_hint_order)), true);
UPDATE mlflow_delivery SET hint_order=nextval('mlflow_hint_order') WHERE hint_order=0;
ALTER TABLE mlflow_delivery ALTER COLUMN hint_order SET DEFAULT nextval('mlflow_hint_order');
CREATE TABLE IF NOT EXISTS mlflow_replay (
  scope text NOT NULL, original_id text NOT NULL REFERENCES mlflow_delivery(id),
  command text NOT NULL, delivery_id text NOT NULL UNIQUE REFERENCES mlflow_delivery(id),
  actor text NOT NULL, PRIMARY KEY(scope,original_id,command)
);
ALTER TABLE mlflow_replay ADD COLUMN IF NOT EXISTS guarded boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS mlflow_attempt_receipt (
  delivery_id text NOT NULL REFERENCES mlflow_delivery(id), epoch integer NOT NULL,
  outcome text NOT NULL, result_class text NOT NULL, recorded_at bigint NOT NULL,
  retry_delay bigint, PRIMARY KEY(delivery_id,epoch)
);
-- Preserve known legacy start epochs without inventing a timestamp.
CREATE TABLE IF NOT EXISTS mlflow_attempt_start (
  delivery_id text NOT NULL REFERENCES mlflow_delivery(id), epoch integer NOT NULL,
  started_at bigint, PRIMARY KEY(delivery_id,epoch)
);
ALTER TABLE mlflow_attempt_start ALTER COLUMN started_at DROP NOT NULL;
ALTER TABLE mlflow_attempt_start ADD COLUMN IF NOT EXISTS send_authorized_at bigint;
CREATE TABLE IF NOT EXISTS mlflow_legacy_result (
  delivery_id text PRIMARY KEY REFERENCES mlflow_delivery(id), outcome text NOT NULL, result_class text NOT NULL
);
CREATE TABLE IF NOT EXISTS mlflow_upgrade_state (name text PRIMARY KEY);
INSERT INTO mlflow_attempt_start(delivery_id,epoch,started_at)
  SELECT id,started_epoch,NULL FROM mlflow_delivery WHERE started_epoch>0
  AND NOT EXISTS(SELECT 1 FROM mlflow_upgrade_state WHERE name='attempt-start-v1')
  ON CONFLICT DO NOTHING;
INSERT INTO mlflow_upgrade_state VALUES ('attempt-start-v1') ON CONFLICT DO NOTHING;
-- Preserve an unattributed snapshot, never assign a guessed attempt or time.
INSERT INTO mlflow_legacy_result(delivery_id,outcome,result_class)
  SELECT id,outcome,last_result FROM mlflow_delivery WHERE last_result IS NOT NULL
  AND NOT EXISTS(SELECT 1 FROM mlflow_upgrade_state WHERE name='attempt-receipt-v1')
  ON CONFLICT DO NOTHING;
INSERT INTO mlflow_upgrade_state VALUES ('attempt-receipt-v1') ON CONFLICT DO NOTHING;
COMMIT;
