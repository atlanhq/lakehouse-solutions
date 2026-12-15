-- ============================================================================
-- fixtures.sql — a tiny, GOLD-namespace-shaped dataset for translation tests.
--
-- These tables mirror the real Atlan Lakehouse GOLD schema (see
-- ../../atlan-lakehouse/references/gold-namespace-schema.md). They are
-- deliberately small and hand-built so that every test case has an
-- independently known-correct expected answer.
--
-- The Atlan Lakehouse executes queries on DuckDB (per-tenant microVMs), so
-- running these on the DuckDB CLI exercises the same SQL dialect the real
-- lakehouse uses. Column names and semantics match GOLD exactly.
--
-- Timestamps are milliseconds since epoch, as in GOLD.
--   1704067200000 = 2024-01-01T00:00:00Z
--   1717200000000 = 2024-06-01T00:00:00Z
--   1735689600000 = 2025-01-01T00:00:00Z
-- ============================================================================

-- GOLD.ASSETS (hub) -----------------------------------------------------------
CREATE OR REPLACE TABLE assets (
  guid                 VARCHAR,
  asset_type           VARCHAR,
  status               VARCHAR,
  asset_name           VARCHAR,
  display_name         VARCHAR,
  asset_qualified_name VARCHAR,
  description          VARCHAR,
  user_description     VARCHAR,
  certificate_status   VARCHAR,
  connector_name       VARCHAR,
  owner_users          VARCHAR[],
  owner_groups         VARCHAR[],
  term_guids           VARCHAR[],
  created_at           BIGINT,
  updated_at           BIGINT,
  popularity_score     DOUBLE,
  has_lineage          BOOLEAN
);

INSERT INTO assets VALUES
-- Snowflake prod RETAIL.PUBLIC tables
 ('g-cust','Table','ACTIVE','CUSTOMERS','Customers',
  'default/snowflake/prod/RETAIL/PUBLIC/CUSTOMERS','Customer master','Curated customer table',
  'VERIFIED','snowflake', ['jsmith','apatel'], ['data-eng'], ['t-pii'],
  1704067200000, 1735689600000, 42.0, true),
 ('g-ord','Table','ACTIVE','ORDERS','Orders',
  'default/snowflake/prod/RETAIL/PUBLIC/ORDERS','Order fact', NULL,
  'DRAFT','snowflake', ['jsmith'], [], [],
  1717200000000, 1735689600000, 88.5, true),
 ('g-old','Table','DELETED','OLD_TABLE','Old Table',
  'default/snowflake/prod/RETAIL/PUBLIC/OLD_TABLE', NULL, NULL,
  'VERIFIED','snowflake', [], [], [],
  1704067200000, 1704067200000, 0.0, false),
-- A column under CUSTOMERS
 ('g-ccid','Column','ACTIVE','C_ID','C_ID',
  'default/snowflake/prod/RETAIL/PUBLIC/CUSTOMERS/C_ID','Customer id', NULL,
  NULL,'snowflake', [], [], [],
  1704067200000, 1735689600000, 5.0, false),
-- A view
 ('g-vact','View','ACTIVE','ACTIVE_CUSTOMERS','Active Customers',
  'default/snowflake/prod/RETAIL/ANALYTICS/ACTIVE_CUSTOMERS','Active cust view', NULL,
  'VERIFIED','snowflake', ['apatel'], [], ['t-pii'],
  1717200000000, 1735689600000, 12.0, true),
-- Databricks prod SUP.PUBLIC table
 ('g-vend','Table','ACTIVE','VENDORS','Vendors',
  'default/databricks/prod/SUP/PUBLIC/VENDORS','Vendor dim', NULL,
  'VERIFIED','databricks', ['bwong'], ['proc'], [],
  1735689600000, 1735689600000, 7.0, false),
-- Glossary term + glossary
 ('t-pii','AtlasGlossaryTerm','ACTIVE','PII','PII',
  'default/glossary/term/pii', 'Personally identifiable info', NULL,
  NULL, NULL, [], [], [],
  1704067200000, 1735689600000, 0.0, false),
 ('gl-main','AtlasGlossary','ACTIVE','Data Glossary','Data Glossary',
  'default/glossary/main', NULL, NULL,
  NULL, NULL, [], [], [],
  1704067200000, 1704067200000, 0.0, false);

-- GOLD.RELATIONAL_ASSET_DETAILS ----------------------------------------------
CREATE OR REPLACE TABLE relational_asset_details (
  guid                     VARCHAR,
  asset_type               VARCHAR,
  status                   VARCHAR,
  database_name            VARCHAR,
  schema_name              VARCHAR,
  table_row_count          BIGINT,
  table_total_read_count   BIGINT,
  column_datatype          VARCHAR
);

INSERT INTO relational_asset_details VALUES
 ('g-cust','Table','ACTIVE','RETAIL','PUBLIC', 1200000, 540, NULL),
 ('g-ord', 'Table','ACTIVE','RETAIL','PUBLIC', 9800000, 2100, NULL),
 ('g-old', 'Table','DELETED','RETAIL','PUBLIC', 0, 0, NULL),
 ('g-ccid','Column','ACTIVE','RETAIL','PUBLIC', NULL, NULL, 'NUMBER'),
 ('g-vact','View','ACTIVE','RETAIL','ANALYTICS', NULL, 15, NULL),
 ('g-vend','Table','ACTIVE','SUP','PUBLIC', 4300, 12, NULL);

-- GOLD.GLOSSARY_DETAILS ------------------------------------------------------
CREATE OR REPLACE TABLE glossary_details (
  guid               VARCHAR,
  asset_type         VARCHAR,
  status             VARCHAR,
  terms              VARCHAR[],
  assigned_entities  VARCHAR[],
  anchor_guid        VARCHAR
);

INSERT INTO glossary_details VALUES
 ('t-pii','AtlasGlossaryTerm','ACTIVE', [], ['g-cust','g-vact'], 'gl-main'),
 ('gl-main','AtlasGlossary','ACTIVE', ['t-pii'], [], NULL);
