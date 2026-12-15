# Verification — proving the SQL equals the API call

A translation is only trustworthy if the Lakehouse SQL returns the **same rows** as the index
search it replaces. There are two levels; always do level 1, do level 2 when the user has live
access.

## Level 1 — offline harness (always available)

The `../tests/` harness runs each translated query on **DuckDB** — the same engine the Atlan
Lakehouse runs on its per-tenant microVMs, so the SQL dialect is identical — against a small
GOLD-shaped fixture, and checks the result set is **exactly equal** to an independently computed
expected set (symmetric set-difference = 0).

```bash
cd skills/api-to-lakehouse/tests
./run_tests.sh            # prints PASS/FAIL per case, exits 1 on any failure
./run_tests.sh --emit     # also regenerates RESULTS.md
```

Requires the DuckDB CLI on `PATH` (`brew install duckdb`, or set `DUCKDB=/path/to/duckdb`). The
harness pulls in no Python, no network, no credentials.

**What this proves:** the translated SQL is valid on the real engine and encodes the same
selection/projection/aggregation logic as the documented index search, on data where the correct
answer is known by construction. **What it does not prove:** that your tenant's live GOLD data
matches the live API at this instant — that is level 2.

### Add a case when you add a translation

Every pattern in `index-search-to-sql.md` has a case. To add one:

1. Create `../tests/cases/NN_name.sql`. Give it a `-- TITLE:` line (shown in RESULTS.md) and
   comments with the original API call + pyatlan DSL + the translated SQL.
2. Define two relations over the fixtures:
   - `q_actual` — the translated SQL (the thing under test);
   - `q_expected` — the independently hand-computed correct rows (usually a `VALUES` list).
   Both must have the **same column shape** (count + types) so `EXCEPT` can compare them.
3. If the pattern needs data the fixtures don't have, extend `../tests/fixtures.sql` (keep it
   small and keep every existing case passing).
4. Run `./run_tests.sh --emit`.

Pattern of a case file:

```sql
-- TITLE: <one line>
-- API call: <pyatlan>
-- Translated SQL: <sql>
CREATE OR REPLACE VIEW q_actual AS
  <the translated SELECT over the fixtures>;
CREATE OR REPLACE VIEW q_expected AS
  SELECT * FROM (VALUES (...),(...)) AS t(<cols>);
```

The runner loads `fixtures.sql`, loads the case, then computes
`count(q_actual EXCEPT q_expected) + count(q_expected EXCEPT q_actual)`; `0` is a pass.

## Level 2 — live equivalence diff (when the user has tenant access)

Run both sides against the same live tenant and diff the GUID sets. Do this once per migrated
query before cutting an integration over.

1. **Run the API side**, collecting every GUID (paginate to exhaustion):
   ```python
   api_guids = set()
   for asset in client.asset.search(request):   # the original FluentSearch request
       api_guids.add(asset.guid)
   ```
2. **Run the SQL side** on the tenant's engine (Snowflake/Databricks/DuckDB), selecting `guid`
   with the same filters, and collect the GUIDs into `sql_guids`.
3. **Diff:**
   ```python
   only_api = api_guids - sql_guids
   only_sql = sql_guids - api_guids
   ```
   - `only_api` and `only_sql` both empty → **equivalent**. Cut over.
   - Small `only_api` (assets present via API, absent in lakehouse) is usually **freshness** —
     assets changed in the last ~15 min. Re-run after a sync and confirm it drains to empty.
   - `only_sql` non-empty, or a stable non-empty `only_api`, means the **filter logic differs** —
     recheck the translation against the catalog (array membership vs `=`, status filter, prefix
     escaping, a detail-table join you missed).

Always key the diff on **`guid`** (stable), never on names or qualified names.

### Expectation setting

- The lakehouse lag means a perfectly correct translation can still show a few `only_api` GUIDs at
  any instant. Judge equivalence as "diff drains to zero after a sync", not "zero at the first
  millisecond".
- Soft-deleted/archived handling: the API's `active_assets()` maps to `status = 'ACTIVE'`. If the
  original request did not restrict status, do not add the filter in SQL — match what the request
  actually asked for.

## Current offline status

See `../tests/RESULTS.md` (generated). At last run: **8/8 patterns passing** on DuckDB.
