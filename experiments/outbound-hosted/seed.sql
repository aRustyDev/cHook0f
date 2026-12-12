-- Run once on a fresh origin with psql -v ON_ERROR_STOP=1 and the four
-- nonsecret variables. Only the first synthetic scope may dispatch.
BEGIN;
INSERT INTO subscription(id, application_id, event_type, required_labels, receiver, key_ref, key_version)
VALUES
  ('trial-alpha', :'signing_scope', 'status.page.published', '{"tier":"alpha"}', :'receiver_url', :'key_ref', :'key_version'::integer),
  ('trial-beta', :'signing_scope', 'status.page.published', '{"tier":"beta"}', :'receiver_url', :'key_ref', :'key_version'::integer);
COMMIT;
