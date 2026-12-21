# Lakehouse via pyatlan / SDK — `client.lakehouse`

> **Status: available.** pyatlan **11.11.0** and later ship `client.lakehouse`, a client for
> Atlan's Lakehouse SQL API. It runs read-only SQL on the tenant's lakehouse on **Atlan's own
> compute** (DuckDB over the tenant's Iceberg tables), so a Python integration can move its bulk
> reads without standing up a warehouse. Release notes:
> <https://github.com/atlanhq/atlan-python/releases/tag/11.11.0>.

## Where it fits in this skill

Each migratable (MOVE) call can now be rendered two ways. Pick by where the customer wants the
query to run:

| Output | Runs on | Use when |
|---|---|---|
| **Raw GOLD SQL** (`index-search-to-sql.md`) | The customer's warehouse: Snowflake, Databricks, BigQuery | They already query the lakehouse from their warehouse, or want to join with their own data. |
| **pyatlan `client.lakehouse` code** (this file) | Atlan's lakehouse compute, through the API | A Python integration that should stay in pyatlan, with no warehouse to set up. |

The SDK path runs **the same SQL** the catalog produces. Only the table references change (see
below), so the `tests/` harness that proves each translation still applies unchanged.

Writes and live single-asset reads still **STAY** on the regular SDK, whichever output you pick.

## The API

```python
# pip install "pyatlan>=11.11.0" pyarrow   (pyarrow only for the Arrow methods)
from pyatlan.client.atlan import AtlanClient

client = AtlanClient()   # ATLAN_BASE_URL + ATLAN_API_KEY from the environment

client.lakehouse.status()                     # LakehouseStatus: allowed, available, catalog
client.lakehouse.query(sql, namespace=None, max_rows=None)
#   -> LakehouseQueryResult: columns, rows (list of dicts), row_count, truncated, request_id
client.lakehouse.query_arrow(sql, namespace=None, max_rows=None)
#   -> pyarrow.Table (a query with no rows gives a 0-row table with its columns)
client.lakehouse.download_arrow(sql, file_path, namespace=None, max_rows=None)
#   -> file_path; streams the Arrow IPC result to disk without holding it in memory
```

The same methods exist on `AsyncAtlanClient` (awaited) and on the v9 client.

### Access

- The caller must hold the tenant's **Lakehouse Query** persona. For an API token, attach the
  persona to the token. Without it every call is `403` (`PermissionError`), admins included.
- Check first with `client.lakehouse.status()`: `allowed` means the persona is held, `available`
  means lakehouse compute is set up for the tenant.

### Table names

The SDK sees one read-only catalog, `context_store`. Either fully qualify tables:

```sql
SELECT guid, asset_name FROM context_store.gold.assets WHERE status = 'ACTIVE'
```

or pass `namespace="gold"` and keep the catalog's unqualified names (`FROM assets`), which is what
the test cases use. Do not use the tenant's internal catalog alias in SQL.

### Choosing the method

| Result size | Method |
|---|---|
| Up to 1,000 rows (lists, counts, aggregations) | `query()`. More rows are cut at 1,000 with `truncated=True`. |
| Up to 10,000,000 rows, in memory | `query_arrow()` |
| Large exports to a file | `download_arrow()` |

Above 10M rows, or for a query that runs longer than ~5 minutes, split it (by type, connector or
time window) or use the raw-SQL output on the customer's warehouse.

## Rendering a MOVE call as SDK code

Take the verified SQL from the catalog and wrap it. Keep `guid` in the projection so results can be
diffed against the API call. Two examples, from the test cases:

**`05_count_by_connector`** (index aggregation → `GROUP BY`, small result → `query()`):

```python
# Before: FluentSearch + .aggregate("by_connector", Asset.CONNECTOR_NAME.bucket_by()), size=0
result = client.lakehouse.query(
    """
    SELECT connector_name, count(*) AS n
    FROM assets
    WHERE asset_type = 'Table' AND status = 'ACTIVE'
    GROUP BY connector_name
    """,
    namespace="gold",
)
counts = {row["connector_name"]: row["n"] for row in result.rows}
```

**`01_type_qn_active`** (bulk export of every match → no pagination, `query_arrow()`):

```python
# Before: paging through FluentSearch(...).execute(client) and collecting results
table = client.lakehouse.query_arrow(
    """
    SELECT guid, asset_name, certificate_status
    FROM context_store.gold.assets
    WHERE asset_type = 'Table'
      AND status = 'ACTIVE'
      AND asset_qualified_name LIKE 'default/snowflake/prod%'
    """
)
for row in table.to_pylist():
    ...
```

## Behaviour to surface with every SDK rendering

- **Read-only and ~15 minutes behind Atlan**, the same as any lakehouse read (see `SKILL.md`).
- **Limits:** 30 queries per user per minute, 300 per tenant, 5 running at once per user. Over a
  limit the SDK raises `RateLimitError` after retrying the `429`s it can.
- **Retries:** the client retries only rate limits and failed connections. A timed-out or failed
  query is never re-run automatically, so callers decide whether to retry.
- **Errors** carry the server's code and request id, e.g. `CG_SQL_INVALID` for a bad column. Quote
  the request id when reporting a problem.
- **Truncated streams** raise `CG_STREAM_INCOMPLETE` instead of returning fewer rows, and
  `download_arrow` never leaves a partial file.

## Verifying the SDK rendering

- **Offline:** nothing new to test. The SDK runs the catalog's SQL, which `tests/run_tests.sh`
  already checks against the fixture.
- **Live:** run the original API call and the SDK rendering against the same tenant and diff the
  `guid` sets, as in [`verification.md`](verification.md). With the SDK both sides run from one
  Python script, so the diff is a set comparison.

## Not in the SDK (yet)

- A FluentSearch-style builder that targets the lakehouse. Today the SDK path is "run this SQL";
  the field map in `index-search-to-sql.md` is how a search becomes SQL.
- Async export jobs for very large or very long queries. They exist on the compute gateway for
  Atlan services, but are not exposed through the public API that pyatlan uses.
