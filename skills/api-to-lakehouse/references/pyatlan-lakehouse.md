# Lakehouse via pyatlan / SDK — COMING SOON

> **Status: provisional. Not yet available.** A pyatlan-native way to read the Atlan Lakehouse is
> in review (PR pending, owner Aryaman). Until it is approved and released, **this skill emits raw
> SQL** (see `index-search-to-sql.md`). The shapes below are a design sketch to think against, not
> a committed API — do not generate code against them yet, and update this file to match whatever
> the merged PR actually ships.

## Why a third output

Today this skill turns an index search into **SQL** the user runs on Snowflake / Databricks /
BigQuery / DuckDB. That is the right first step because it works with the engines customers already
have. But an integration written in pyatlan now has to leave pyatlan to run SQL.

Once the SDK can read the lakehouse directly, the skill gains a **third target** alongside
"MOVE → SQL": **"MOVE → pyatlan-native lakehouse read"** — the integration keeps its Python
idioms and just swaps the *execution path* from the API tier to the lakehouse, with no raw SQL to
manage.

So each migratable call will have up to three renderings:

1. **Raw SQL** (today) — portable, runs on any engine the customer has.
2. **pyatlan-native lakehouse read** (coming) — for Python integrations that want to stay in the SDK.
3. *(unchanged)* **stay on the SDK/API** — for the writes and live single reads that don't move.

## Two plausible SDK shapes (pick when the PR lands)

**Shape A — SDK runs SQL against the lakehouse** (thin wrapper over the engine):
```python
# ILLUSTRATIVE ONLY — not a real API yet
rows = client.lakehouse.sql("""
    SELECT guid, asset_name, certificate_status
    FROM gold.assets
    WHERE status = 'ACTIVE' AND asset_type = 'Table'
""")
```
If the PR takes this form, translation is trivial: reuse the SQL this skill already produces and
tests, and wrap it in the SDK call. The `tests/` harness still validates the SQL unchanged.

**Shape B — FluentSearch-style builder that targets the lakehouse** (same DSL, lakehouse backend):
```python
# ILLUSTRATIVE ONLY — not a real API yet
results = (
    LakehouseSearch()               # same builder vocabulary, GOLD-backed
    .where(Asset.TYPE_NAME.eq("Table"))
    .where(CompoundQuery.active_assets())
    .execute(client)
)
```
If the PR takes this form, the migration becomes almost mechanical: the *same* FluentSearch the
integration already wrote, with the entry point swapped — and this skill's job shifts from
"translate to SQL" to "retarget the builder", with the field map in `index-search-to-sql.md`
becoming the compatibility checklist (which predicates the lakehouse builder supports vs which
still need SQL or stay on the API).

## What to do when the PR is approved

1. Replace this file's "provisional" framing with the real API, from the merged PR.
2. Add a fourth step to `SKILL.md` step 3: after emitting SQL, offer the pyatlan-native rendering.
3. Extend `index-search-to-sql.md` with a column: for each block, the SDK-native equivalent (and
   mark any block the SDK path does *not* yet support, so those fall back to SQL).
4. Add `tests/` coverage for the SDK path (at minimum: the SDK rendering produces the same SQL /
   the same GUID set as the verified SQL for each pattern).
5. Note the minimum pyatlan version that includes it, in `SKILL.md` front-matter `compatibility`.

Until then: emit SQL, and tell the user the SDK-native path is coming.
