-- TITLE: timestamp range (updated since) + type + active
-- API call (pyatlan index search):
--   # epoch millis for 2025-01-01T00:00:00Z = 1735689600000
--   FluentSearch()
--     .where(CompoundQuery.active_assets())
--     .where(Asset.TYPE_NAME.eq("Table"))
--     .where(Asset.UPDATE_TIME.gte(1735689600000))   # range query on epoch millis
--     .to_request()
--
-- GOLD timestamps are already epoch millis, so the bound is used verbatim — no
-- date parsing, no timezone handling.
--
-- Translated Lakehouse SQL:
CREATE OR REPLACE VIEW q_actual AS
SELECT guid
FROM assets
WHERE asset_type = 'Table'
  AND status = 'ACTIVE'
  AND updated_at >= 1735689600000;

-- Expected: active Tables updated on/after 2025-01-01 = g-cust, g-ord, g-vend
--   (g-old updated 2024-01-01 and DELETED -> out)
CREATE OR REPLACE VIEW q_expected AS
SELECT * FROM (VALUES ('g-cust'),('g-ord'),('g-vend')) AS t(guid);
