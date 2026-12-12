-- Run as the schema owner in the independently owned receiver database.
DO $$ BEGIN
  EXECUTE format('REVOKE CONNECT, TEMPORARY ON DATABASE %I FROM PUBLIC', current_database());
  EXECUTE format('GRANT CONNECT ON DATABASE %I TO aethersprite_trial_receiver, aethersprite_trial_verify', current_database());
END $$;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO aethersprite_trial_receiver, aethersprite_trial_verify;
GRANT SELECT, INSERT, UPDATE (sha) ON effect TO aethersprite_trial_receiver;
GRANT SELECT ON effect TO aethersprite_trial_verify;
