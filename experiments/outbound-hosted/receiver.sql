CREATE TABLE effect (
  route text NOT NULL,
  event_id uuid NOT NULL,
  sha text NOT NULL,
  receipt uuid NOT NULL,
  key_version integer NOT NULL CHECK (key_version > 0),
  PRIMARY KEY (route, event_id)
);
