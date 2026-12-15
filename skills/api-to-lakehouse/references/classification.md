# Classification — what moves to the Lakehouse, what stays on the SDK

The single question to ask of any API call:

> **Is this a bulk, read-only, point-in-time question?**
> If yes → it can move to the Lakehouse. If it is a live single-asset read, a write, or needs
> data fresher than ~15 minutes → it stays on the SDK.

The Lakehouse is **read-only** and **~15 minutes behind** Atlan. Everything below follows from
those two facts.

## Decision table

| # | API pattern (pyatlan) | Class | Why |
|---|------------------------|-------|-----|
| 1 | `FluentSearch()…to_request()` + `client.asset.search(...)` iterating pages — a list / report / scan over many assets | **MOVE** | Bulk read; pagination over 100s–1000s of hits is exactly what one SQL query replaces. |
| 2 | `IndexSearchRequest` with `dsl.aggregations` (counts, buckets, terms aggs) | **MOVE** | Aggregations become `GROUP BY` / `count()` on the lakehouse. |
| 3 | Glossary / term export, tag inventory, lineage graph export for analytics or a data product | **MOVE** | Point-in-time reporting. GOLD covers glossary/DQ/mesh; tags & lineage need GOLD + ENTITY_METADATA (flagged in the catalog). |
| 4 | `client.asset.get_by_guid(guid)` for **one** asset, to act on it now | **STAY** | Live single read; you want the current value, and often you are about to write. |
| 5 | `client.asset.get_by_qualified_name(qn, asset_type)` for one asset | **STAY** | Same — live single lookup. |
| 6 | `client.asset.save(asset)` / `update` / upsert | **STAY** | Write. Lakehouse has no write path. |
| 7 | `client.asset.append_terms` / `remove_terms` / `add_atlan_tags` / `remove_atlan_tags` | **STAY** | Write. |
| 8 | `client.asset.purge_by_guid` / archive / delete | **STAY** | Write. |
| 9 | Workflow / crawler / playbook / persona / policy operations | **STAY** | Control-plane actions, not catalog reads. |
| 10 | Any read whose result feeds a decision on data written < 15 min ago | **STAY** | Freshness — the lakehouse may not have the change yet. |

**Rule of thumb:** a `get_by_*` for one asset is STAY; a `search` over many is MOVE. A loop that
calls `get_by_guid` thousands of times to build a dataset is really a bulk read in disguise —
MOVE it (fetch the set with one SQL query keyed on the guids), unless each iteration also writes.

## How to recognise them in code

```
# MOVE candidates
FluentSearch(          IndexSearchRequest(      .aggregate(        client.asset.search(
.where(                .to_request()            .bucket_by(        for page in results:

# STAY
.get_by_guid(          .get_by_qualified_name(  .save(             .append_terms(
.add_atlan_tags(       .remove_terms(           .purge_by_guid(    workflow.run(
```

## Reporting the split

After classifying, say it plainly, e.g.:

> Of 7 calls: **4 move** (3 bulk FluentSearch exports + 1 count aggregation) → Lakehouse SQL;
> **3 stay** on the SDK (1 `get_by_guid`, 1 `append_terms`, 1 `save`). Translating the 4 below.

Never drop the STAY calls from the report — the integration still needs the SDK for them, and the
user is deciding what to keep wired to the API.

## The deeper reason (from the mapping guide)

The API tier is optimised for transactional, single-asset, read-write access with live
consistency. Bulk analytical reads (scan everything, aggregate, export) are the workload it is
*worst* at and the lakehouse is *best* at: pre-joined GOLD tables, columnar scan, pushed-down
filters, no pagination. Moving those reads off the API is the whole point — it cuts API load and
gives the integration faster, cheaper bulk reads, at the cost of ~15-minute staleness and running
on the customer's own compute.
