-- TITLE: connector + certificate status + active
-- API call (pyatlan index search):
--   FluentSearch()
--     .where(CompoundQuery.active_assets())
--     .where(Asset.CONNECTOR_NAME.eq("snowflake"))
--     .where(Asset.CERTIFICATE_STATUS.eq(CertificateStatus.VERIFIED.value))  # "VERIFIED"
--     .to_request()
--
-- Translated Lakehouse SQL:
CREATE OR REPLACE VIEW q_actual AS
SELECT guid
FROM assets
WHERE status = 'ACTIVE'
  AND connector_name = 'snowflake'
  AND certificate_status = 'VERIFIED';

-- Expected: snowflake + VERIFIED + ACTIVE = g-cust, g-vact
--   (g-ord is DRAFT; g-old DELETED; g-ccid cert NULL; g-vend databricks)
CREATE OR REPLACE VIEW q_expected AS
SELECT * FROM (VALUES ('g-cust'),('g-vact')) AS t(guid);
