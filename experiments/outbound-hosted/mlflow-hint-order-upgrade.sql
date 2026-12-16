-- Fixture-only upgrade from a database whose new deliveries defaulted to 0.
-- The table lock excludes admission and repair writes while the order changes.
BEGIN;
LOCK TABLE mlflow_delivery IN ACCESS EXCLUSIVE MODE;
SELECT setval('mlflow_hint_order', GREATEST(COALESCE((SELECT max(hint_order) FROM mlflow_delivery),0),
  (SELECT last_value FROM mlflow_hint_order)), true);
UPDATE mlflow_delivery SET hint_order=nextval('mlflow_hint_order') WHERE hint_order=0;
ALTER TABLE mlflow_delivery ALTER COLUMN hint_order SET DEFAULT nextval('mlflow_hint_order');
COMMIT;
