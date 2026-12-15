-- TITLE: type + qualifiedName prefix + active, projecting name & certificate
-- API call (pyatlan index search):
--   FluentSearch()
--     .where(CompoundQuery.active_assets())            # status = ACTIVE
--     .where(Asset.TYPE_NAME.eq("Table"))              # asset_type = 'Table'
--     .where(Asset.QUALIFIED_NAME.startswith("default/snowflake/prod"))
--     .include_on_results(Asset.NAME)
--     .include_on_results(Asset.CERTIFICATE_STATUS)
--     .to_request()                                    # paged, 100s of calls for bulk
--   -> client.asset.search(request)   # iterate .current_page() until exhausted
--
-- Translated Lakehouse SQL (single query, no pagination):
CREATE OR REPLACE VIEW q_actual AS
SELECT guid, asset_name, certificate_status
FROM assets
WHERE asset_type = 'Table'
  AND status = 'ACTIVE'
  AND asset_qualified_name LIKE 'default/snowflake/prod%';

-- Independently hand-computed expected set:
--   g-cust  Table/ACTIVE/snowflake-prod  -> in
--   g-ord   Table/ACTIVE/snowflake-prod  -> in
--   g-old   DELETED                       -> out
--   g-ccid  Column                        -> out (wrong type)
--   g-vact  View (qn is snowflake/prod)   -> out (wrong type)
--   g-vend  databricks                    -> out (wrong qn prefix)
CREATE OR REPLACE VIEW q_expected AS
SELECT * FROM (VALUES
  ('g-cust','CUSTOMERS','VERIFIED'),
  ('g-ord','ORDERS','DRAFT')
) AS t(guid, asset_name, certificate_status);
