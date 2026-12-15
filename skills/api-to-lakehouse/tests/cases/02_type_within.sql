-- TITLE: type within a set (Table OR View) + active
-- API call (pyatlan index search):
--   FluentSearch()
--     .where(CompoundQuery.active_assets())
--     .where(Asset.TYPE_NAME.within(["Table", "View"]))   # terms query
--     .to_request()
--
-- Translated Lakehouse SQL:
CREATE OR REPLACE VIEW q_actual AS
SELECT guid
FROM assets
WHERE status = 'ACTIVE'
  AND asset_type IN ('Table', 'View');

-- Expected: active Tables/Views = g-cust, g-ord, g-vact, g-vend
--   (g-old DELETED out; g-ccid is a Column out)
CREATE OR REPLACE VIEW q_expected AS
SELECT * FROM (VALUES ('g-cust'),('g-ord'),('g-vact'),('g-vend')) AS t(guid);
