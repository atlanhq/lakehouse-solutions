---
name: api-to-lakehouse
description: >
  Use this skill when someone has existing Atlan API / SDK (pyatlan) calls — especially
  index-search / FluentSearch reads — and wants to move that work onto the Atlan Lakehouse.
  Given a set of API calls (some reads, some writes), it classifies each as migratable-read
  or stay-on-SDK, translates each migratable read into an equivalent Lakehouse SQL query over
  the GOLD namespace, and ships a runnable harness to prove the SQL returns the same results as
  the API call. Reach for it on "move these reads off the API", "do this index search as a
  lakehouse query", "what's the SQL for this FluentSearch", "migrate this bulk export to the
  lakehouse", or when triaging an integration's API-read volume for migration.
license: Apache-2.0
compatibility: pyatlan 2.x (source); target SQL on DuckDB / Snowflake / Databricks / BigQuery, or pyatlan >= 11.11.0 client.lakehouse
metadata:
  author: atlan-platform-team
  version: "0.2.0"
  category: data-integration
  keywords: pyatlan, index-search, fluent-search, api-migration, lakehouse, gold-namespace, sql-translation, bulk-read, read-migration
---

# API → Lakehouse migration skill

This skill moves an Atlan integration's **bulk read** workload off the application API
(`pyatlan` index search / FluentSearch) and onto the **Atlan Lakehouse**, where the same
questions are answered with one SQL query over the pre-joined GOLD tables instead of thousands
of paginated API calls.

It is the operational companion to the **[SDK → Lakehouse Read-Migration Mapping Guide]**
(Confluence, space *MetadataLakehouse*). That page is the reference; this skill is the thing an
agent runs.

> **Sibling skill, different job.** `../atlan-lakehouse/` teaches you how to *query* the
> lakehouse once you are on it (schema + ~45 SQL templates). **This** skill takes *existing API
> calls* and tells you which to move and exactly how. When you need the GOLD schema or a ready
> query template, read `../atlan-lakehouse/references/`; this skill reuses it rather than
> repeating it.

## When to use

Activate when the user:

- has pyatlan `IndexSearchRequest` / `FluentSearch` code (or an audit-log export of API read
  volume) and wants to reduce API load or move reporting to the lakehouse;
- asks "what is the Lakehouse SQL equivalent of this index search?";
- wants to know which of their API calls *can* move and which must stay on the SDK;
- is scoping a migration and needs the per-call translation plus a way to verify equivalence.

Do **not** use it to design brand-new lakehouse queries from scratch (use `../atlan-lakehouse/`),
or to migrate writes (writes stay on the SDK — see classification below).

## The one rule (what moves, what stays)

> **Bulk, read-only, point-in-time questions move to the Lakehouse. Live single-asset reads,
> anything that writes, and anything that needs sub-15-minute freshness stay on the SDK.**

The lakehouse syncs from Atlan on a ~15-minute cadence and is read-only. That single fact
decides every call. Full table in [`references/classification.md`](references/classification.md).

| Pattern | Decision |
|---|---|
| Bulk index search / FluentSearch export (list/report/scan over many assets) | **MOVE** → GOLD SQL |
| Aggregations / counts over the catalog | **MOVE** → GROUP BY |
| Glossary / tag / lineage export for analytics | **MOVE** (GOLD, or GOLD+ENTITY_METADATA) |
| `get_by_guid` / `get_by_qualified_name` for one live asset | **STAY** (live single read) |
| `save()`, append/remove terms, tag, update, workflow runs | **STAY** (writes / actions) |
| Anything acting on data < 15 min old | **STAY** (freshness) |

## How to run the skill (the four steps)

### 1. Ingest the API calls

Collect the calls to assess, from any of:
- source code (grep for `FluentSearch`, `IndexSearchRequest`, `client.asset.search`,
  `.get_by_guid`, `.get_by_qualified_name`, `.save(`, `.append_terms`, `add_atlan_tags`);
- a pasted list the user gives you;
- an API read-volume export (if available) to prioritise the heaviest callers first.

### 2. Classify each call

Label every call **MOVE** or **STAY** using [`references/classification.md`](references/classification.md).
Report the split plainly: "N of M calls are migratable reads; the other K are writes / live
single reads and stay on the SDK." Never silently drop the STAY calls — the user needs to know
what remains on the API.

### 3. Translate each MOVE call to Lakehouse SQL

For each migratable read, emit the equivalent GOLD SQL using the translation catalog in
[`references/index-search-to-sql.md`](references/index-search-to-sql.md). The catalog maps each
index-search building block (type filter, qualifiedName prefix, active-only, connector,
certificate, owner/term membership, range, aggregation, projection, pagination) to its SQL form.
Then decide where it runs, and render it for that target:

- **The customer's warehouse:** hand over the SQL and point the user at the per-engine setup
  (`../../snowflake/`, `../../databricks/`, `../../bigquery/`).
- **Atlan's lakehouse compute, from pyatlan (11.11.0+):** wrap the same SQL in
  `client.lakehouse.query()` / `query_arrow()` / `download_arrow()`, so a Python integration stays
  in pyatlan and needs no warehouse. How to render it, choose the method and name the tables:
  [`references/pyatlan-lakehouse.md`](references/pyatlan-lakehouse.md).

When the user hasn't said, ask which they want. For a Python integration with no warehouse set up
for the lakehouse, default to the pyatlan rendering.

Every translation in the catalog is backed by a passing test (step 4). Do **not** invent column
names — use the GOLD schema in `../atlan-lakehouse/references/gold-namespace-schema.md`.

### 4. Verify equivalence

A translation is only trustworthy if it returns the same answer as the API call. Two levels:

- **Offline (always possible):** the `tests/` harness runs each translated query on DuckDB — the
  same engine the lakehouse uses — against a GOLD-shaped fixture, and asserts the result set
  equals an independently computed expected set. Run `tests/run_tests.sh`. Current status:
  [`tests/RESULTS.md`](tests/RESULTS.md).
- **Live (when the user has access):** run the real index search and the translated SQL over the
  same tenant and diff the returned GUID sets. Procedure in
  [`references/verification.md`](references/verification.md).

When you add a new translation pattern, add a matching case under `tests/cases/` and re-run the
harness before documenting it. See [`references/verification.md`](references/verification.md) for
how to add a case.

## Caveats to always surface

These come straight from the mapping guide and are not optional — state the relevant ones with
any migration:

1. **Freshness.** Lakehouse is ~15 min behind Atlan. A workflow that reads its own just-written
   change must stay on the SDK.
2. **Compute moves off the API tier.** Lakehouse queries run either on the customer's warehouse
   (Snowflake/Databricks/BigQuery), which is their compute cost, or on Atlan's lakehouse compute
   through `client.lakehouse`, which needs the **Lakehouse Query** persona and has its own rate
   limits (30 queries per user per minute). Either way the bulk reads stop paging through the
   application API.
3. **GOLD is not everything.** Tags, custom metadata, readmes, and lineage are not in GOLD — they
   need GOLD + ENTITY_METADATA joins. The catalog flags which patterns need this.
4. **Not a write path.** The lakehouse cannot create, update, tag, or assign terms. Those stay on
   the SDK, full stop.

## Running the SQL from pyatlan

pyatlan 11.11.0 and later run lakehouse SQL directly with `client.lakehouse`, on Atlan's compute.
That is a second output for every MOVE call, next to raw SQL: the integration keeps its pyatlan
idioms and only swaps how the read runs, from paging the API to one SQL query.

```python
from pyatlan.client.atlan import AtlanClient

client = AtlanClient()
result = client.lakehouse.query(
    "SELECT connector_name, count(*) AS n FROM assets "
    "WHERE asset_type = 'Table' AND status = 'ACTIVE' GROUP BY connector_name",
    namespace="gold",
)
```

The SDK runs the same SQL the catalog produces, so every translation's test still covers it. API,
access, method choice, limits and examples: [`references/pyatlan-lakehouse.md`](references/pyatlan-lakehouse.md).

## Files

| Path | What it is |
|---|---|
| `SKILL.md` | This file — the process. |
| `references/classification.md` | The one rule + full what-moves/what-stays table, with pyatlan call signatures. |
| `references/index-search-to-sql.md` | The translation catalog: each index-search block → GOLD SQL, every row test-backed. |
| `references/verification.md` | How to prove equivalence (offline harness + live diff), and how to add a case. |
| `references/pyatlan-lakehouse.md` | Running the translated SQL from pyatlan with `client.lakehouse` (11.11.0+): API, access, method choice, examples. |
| `tests/fixtures.sql` | GOLD-shaped fixture dataset. |
| `tests/cases/*.sql` | One translation per file: API call, DSL, translated SQL, expected set. |
| `tests/run_tests.sh` | Runs every case on DuckDB; `--emit` regenerates RESULTS.md. |
| `tests/RESULTS.md` | Generated, baked-in test outcome. |

[SDK → Lakehouse Read-Migration Mapping Guide]: https://atlanhq.atlassian.net/wiki/spaces/MetadataLakehouse/pages/2481815553
