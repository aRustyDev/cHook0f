-- Run as the schema owner in the dedicated origin database after creating
-- the named roles and installing outbound-local/origin.sql.
DO $$ BEGIN
  EXECUTE format('REVOKE CONNECT, TEMPORARY ON DATABASE %I FROM PUBLIC', current_database());
  EXECUTE format('GRANT CONNECT ON DATABASE %I TO aethersprite_trial_admit, aethersprite_trial_dispatch, aethersprite_trial_verify', current_database());
END $$;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO aethersprite_trial_admit, aethersprite_trial_dispatch, aethersprite_trial_verify;

GRANT SELECT (event_id, application_id, event_type_name, labels, fingerprint),
  INSERT (event_id, application_id, event_type_name, payload, payload_content_type, occurred_at, received_at, labels, metadata, fingerprint)
  ON event TO aethersprite_trial_admit;
GRANT SELECT ON subscription TO aethersprite_trial_admit;
GRANT SELECT (id),
  INSERT (event_id, run, subscription_id, receiver, key_ref, key_version, due_at)
  ON attempt TO aethersprite_trial_admit;
GRANT INSERT (attempt_id) ON outbox TO aethersprite_trial_admit;

GRANT SELECT (event_id, application_id, event_type_name, payload, payload_content_type)
  ON event TO aethersprite_trial_dispatch;
GRANT SELECT,
  INSERT (event_id, run, subscription_id, previous, receiver, key_ref, key_version, due_at),
  UPDATE (state, lease_until, epoch, started_epoch, started_key_version)
  ON attempt TO aethersprite_trial_dispatch;
GRANT SELECT, INSERT (attempt_id), UPDATE (published_at) ON outbox TO aethersprite_trial_dispatch;

GRANT SELECT (event_id, application_id, received_at, fingerprint) ON event TO aethersprite_trial_verify;
GRANT SELECT ON attempt, outbox TO aethersprite_trial_verify;
