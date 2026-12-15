-- TITLE: owner membership on a multi-valued field + active
-- API call (pyatlan index search):
--   FluentSearch()
--     .where(CompoundQuery.active_assets())
--     .where(Asset.OWNER_USERS.eq("jsmith"))   # term match against the owners array
--     .to_request()
--
-- owner_users is an ARRAY in GOLD. An index "eq" on a multi-valued field matches
-- any element, so the SQL equivalent is array membership, NOT scalar '='.
--
-- Translated Lakehouse SQL:
CREATE OR REPLACE VIEW q_actual AS
SELECT guid
FROM assets
WHERE status = 'ACTIVE'
  AND list_contains(owner_users, 'jsmith');

-- Expected: assets owned by jsmith and active = g-cust, g-ord
CREATE OR REPLACE VIEW q_expected AS
SELECT * FROM (VALUES ('g-cust'),('g-ord')) AS t(guid);
