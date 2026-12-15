-- TITLE: count active Tables grouped by connector (aggregation)
-- API call (pyatlan index search):
--   request = (FluentSearch()
--     .where(CompoundQuery.active_assets())
--     .where(Asset.TYPE_NAME.eq("Table"))
--     .aggregate("by_connector", Asset.CONNECTOR_NAME.bucket_by())  # terms agg
--     .to_request())
--   request.dsl.size = 0   # counts only, no hits
--
-- Index aggregations return bucket counts. In the lakehouse that is GROUP BY.
--
-- Translated Lakehouse SQL:
CREATE OR REPLACE VIEW q_actual AS
SELECT connector_name, count(*)::BIGINT AS n
FROM assets
WHERE asset_type = 'Table'
  AND status = 'ACTIVE'
GROUP BY connector_name;

-- Expected: active Tables = g-cust(sf), g-ord(sf), g-vend(dbx); g-old DELETED out
--   snowflake = 2, databricks = 1
CREATE OR REPLACE VIEW q_expected AS
SELECT * FROM (VALUES
  ('snowflake', 2::BIGINT),
  ('databricks', 1::BIGINT)
) AS t(connector_name, n);
