# Translation catalog — index search → Lakehouse SQL

Each index-search building block maps to a SQL fragment over the **GOLD** namespace. Build the
translated query by composing the fragments the original request uses. Every row here is exercised
by a test under `../tests/cases/` (named in the last column) and passes on DuckDB — see
`../tests/RESULTS.md`.

**Ground rules** (from GOLD best practices, `../atlan-lakehouse/references/gold-namespace-schema.md`):
- Start every query from `ASSETS`; join detail tables on `guid`.
- GOLD timestamps are **epoch milliseconds** — index range bounds carry over verbatim.
- Multi-valued fields (owners, terms, domains) are **arrays** — an index `eq` on them is array
  *membership*, not scalar `=`.
- Column names are lowercase snake_case in GOLD (`asset_type`, `asset_qualified_name`,
  `certificate_status`, `connector_name`, `updated_at`, …).

## Field & predicate map

| Index-search block (pyatlan) | GOLD SQL fragment | Notes | Test |
|---|---|---|---|
| `Asset.TYPE_NAME.eq("Table")` | `asset_type = 'Table'` | Exact type. | 01 |
| `Asset.TYPE_NAME.within(["Table","View"])` | `asset_type IN ('Table','View')` | Terms query → `IN`. | 02 |
| `CompoundQuery.active_assets()` / `Asset.STATUS.eq("ACTIVE")` | `status = 'ACTIVE'` | Almost always present. | 01,02,03 |
| `Asset.QUALIFIED_NAME.startswith("p")` | `asset_qualified_name LIKE 'p%'` | Prefix scope (connection/db/schema). Escape `%`/`_` if literal. | 01 |
| `Asset.NAME.eq("CUSTOMERS")` | `asset_name = 'CUSTOMERS'` | Keyword exact match. | — |
| `Asset.CONNECTOR_NAME.eq("snowflake")` | `connector_name = 'snowflake'` | | 03 |
| `Asset.CERTIFICATE_STATUS.eq("VERIFIED")` | `certificate_status = 'VERIFIED'` | Values: `VERIFIED`/`DRAFT`/`DEPRECATED`. | 03 |
| `Asset.OWNER_USERS.eq("jsmith")` | `list_contains(owner_users, 'jsmith')` | **Array membership**, not `=`. Same for `OWNER_GROUPS`, `ASSIGNED_TERMS`→`term_guids`, `DOMAIN_GUIDS`. | 04 |
| `Asset.UPDATE_TIME.gte(ms)` / `.CREATE_TIME` | `updated_at >= ms` / `created_at >= ms` | Epoch millis, verbatim. `lt/lte/gt` → `< <= >`. | 06 |
| `.where_not(predicate)` | `NOT (<fragment>)` / `<>` | De Morgan a negated clause. | — |
| Numeric attr range, e.g. `Table.ROW_COUNT.gt(1e6)` | join `RELATIONAL_ASSET_DETAILS`, `r.table_row_count > 1000000` | Type-specific attrs live in detail tables. | 07 |
| `.include_on_results(Asset.NAME, Asset.DESCRIPTION, …)` | `SELECT guid, asset_name, description, …` | Returned-attributes list → the `SELECT` list. Always keep `guid`. | 01,07 |
| `.aggregate("by_x", Field.bucket_by())` + `dsl.size=0` | `SELECT x, count(*) … GROUP BY x` | Terms agg → `GROUP BY`. Metric aggs → `sum()/avg()/min()/max()`. | 05 |
| `.sort(Field.order(SortOrder.ASCENDING))` | `ORDER BY field ASC` | | — |
| `request.dsl.size = N` on a one-shot peek | `LIMIT N` | A true bulk export has **no** limit — it paginates to exhaustion; the SQL simply omits `LIMIT`. | — |
| Pagination loop (`search_after` / page iteration) | *(nothing)* | One SQL statement returns the whole set — this is the main win. | all |

## Detail-table routing (which join)

Filter or project a type-specific attribute → join the matching GOLD detail table on `guid`:

| Attribute family | GOLD detail table |
|---|---|
| database/schema/table/view/column/function (row counts, sizes, costs, datatypes, query access) | `RELATIONAL_ASSET_DETAILS` |
| glossary / term / category (terms, assigned entities, anchor) | `GLOSSARY_DETAILS` |
| DQ checks (Anomalo/Soda/MC/native) | `DATA_QUALITY_DETAILS` |
| pipelines (ADF/Airflow/dbt/Fivetran/Matillion) | `PIPELINE_DETAILS` |
| BI (PowerBI/Tableau/Looker/Sigma) | `BI_ASSET_DETAILS` |
| data domains / products | `DATA_MESH_DETAILS` |

**Not in GOLD** — needs GOLD + ENTITY_METADATA join (flag this to the user, cost is higher):
`TAGS` (classifications), `CUSTOM_METADATA`, `README`, and lineage (`PROCESS` / `COLUMN_PROCESS` /
`BI_PROCESS`). Templates for these are in `../atlan-lakehouse/references/` (lineage, metadata-export).

## Worked example (composition)

Original:
```python
request = (
    FluentSearch()
    .where(CompoundQuery.active_assets())
    .where(Asset.TYPE_NAME.eq("Table"))
    .where(Asset.QUALIFIED_NAME.startswith("default/snowflake/prod"))
    .where(Asset.CERTIFICATE_STATUS.eq("VERIFIED"))
    .include_on_results(Asset.NAME)
    .include_on_results(Asset.CERTIFICATE_STATUS)
    .sort(Asset.NAME.order(SortOrder.ASCENDING))
    .to_request()
)
for page in client.asset.search(request):   # paginates over every match
    ...
```

Translated:
```sql
SELECT guid, asset_name, certificate_status
FROM gold.assets
WHERE status = 'ACTIVE'
  AND asset_type = 'Table'
  AND asset_qualified_name LIKE 'default/snowflake/prod%'
  AND certificate_status = 'VERIFIED'
ORDER BY asset_name ASC;
```

One statement, no pagination. (`gold.` is the namespace qualifier on Snowflake/Databricks. From
pyatlan's `client.lakehouse`, write `context_store.gold.assets`, or pass `namespace="gold"` and use
`assets`; see [`pyatlan-lakehouse.md`](pyatlan-lakehouse.md).)

## Translation procedure (per call)

1. Read every `.where(...)` / `.where_not(...)` → build the `WHERE` from the field map.
2. Read `.include_on_results(...)` → build the `SELECT` (always keep `guid`).
3. Any `.aggregate(...)` with `size=0` → `GROUP BY` form; drop the SELECT of hits.
4. Any `.sort(...)` → `ORDER BY`.
5. Any filter/projection on a type-specific attribute → add the detail-table join.
6. Drop pagination entirely.
7. Validate column names against the GOLD schema; **add a test case** (`../tests/cases/`) and run
   `../tests/run_tests.sh` before you trust it.
