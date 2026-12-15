-- TITLE: filter on a detail-table attribute (row count) via join
-- API call (pyatlan index search):
--   FluentSearch()
--     .where(CompoundQuery.active_assets())
--     .where(Asset.TYPE_NAME.eq("Table"))
--     .where(Table.ROW_COUNT.gt(1000000))              # numeric range on a Table attr
--     .include_on_results(Asset.NAME)
--     .include_on_results(Table.ROW_COUNT)
--     .to_request()
--
-- In GOLD, Table-specific attributes live in RELATIONAL_ASSET_DETAILS, joined to
-- ASSETS on guid. (Start from ASSETS, join the detail table — see the GOLD best
-- practices.)
--
-- Translated Lakehouse SQL:
CREATE OR REPLACE VIEW q_actual AS
SELECT a.guid, a.asset_name, r.table_row_count
FROM assets a
JOIN relational_asset_details r ON a.guid = r.guid
WHERE a.asset_type = 'Table'
  AND a.status = 'ACTIVE'
  AND r.table_row_count > 1000000;

-- Expected: active Tables with > 1,000,000 rows = g-cust (1.2M), g-ord (9.8M)
--   (g-vend 4,300 out; g-old 0 and DELETED out)
CREATE OR REPLACE VIEW q_expected AS
SELECT * FROM (VALUES
  ('g-cust','CUSTOMERS', 1200000::BIGINT),
  ('g-ord','ORDERS', 9800000::BIGINT)
) AS t(guid, asset_name, table_row_count);
