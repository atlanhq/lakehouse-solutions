-- TITLE: all assets assigned a glossary term (term export)
-- API call (pyatlan index search):
--   # Two common shapes; both resolve to the same set.
--   # (a) search assets carrying the term guid:
--   FluentSearch()
--     .where(CompoundQuery.active_assets())
--     .where(Asset.ASSIGNED_TERMS.eq("t-pii"))   # meanings/term guids array
--     .to_request()
--   # (b) read the term and expand its assignedEntities relationship.
--
-- In GOLD, a term's assigned assets are in GLOSSARY_DETAILS.assigned_entities
-- (array of guids). Unnest it. (Equivalent: assets WHERE list_contains(term_guids,'t-pii').)
--
-- Translated Lakehouse SQL:
CREATE OR REPLACE VIEW q_actual AS
SELECT unnest(assigned_entities) AS guid
FROM glossary_details
WHERE asset_type = 'AtlasGlossaryTerm'
  AND guid = 't-pii';

-- Expected: assets assigned the PII term = g-cust, g-vact
CREATE OR REPLACE VIEW q_expected AS
SELECT * FROM (VALUES ('g-cust'),('g-vact')) AS t(guid);
