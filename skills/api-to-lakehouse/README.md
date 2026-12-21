# api-to-lakehouse

An [Agent Skill](https://agentskills.io) that migrates an Atlan integration's **bulk read**
workload off the application API (pyatlan index search / FluentSearch) onto the **Atlan
Lakehouse**.

Given a set of API calls, it:

1. **Classifies** each call — migratable read vs stay-on-SDK (writes, live single reads);
2. **Translates** each migratable read into an equivalent **GOLD SQL** query;
3. **Verifies** equivalence with a runnable DuckDB harness (the same engine the lakehouse uses).

Each translated read can run on the customer's warehouse as SQL, or from pyatlan 11.11.0+ with
`client.lakehouse` on Atlan's lakehouse compute.

**Start at [`SKILL.md`](./SKILL.md)** for the full process. It is the operational companion to the
*SDK → Lakehouse Read-Migration Mapping Guide* (Confluence, space *MetadataLakehouse*).

## Layout

```
api-to-lakehouse/
├── SKILL.md                      # The process: ingest → classify → translate → verify
├── references/
│   ├── classification.md         # The one rule + what-moves/what-stays (pyatlan signatures)
│   ├── index-search-to-sql.md    # Translation catalog: each DSL block → GOLD SQL (test-backed)
│   ├── verification.md           # Offline harness + live GUID-diff; how to add a case
│   └── pyatlan-lakehouse.md      # Run the SQL from pyatlan: client.lakehouse (11.11.0+)
└── tests/
    ├── fixtures.sql              # GOLD-shaped fixture dataset
    ├── cases/*.sql               # One translation each: API call, DSL, SQL, expected set
    ├── run_tests.sh              # Runs every case on DuckDB; --emit regenerates RESULTS.md
    └── RESULTS.md                # Generated, baked-in test outcome
```

## Run the tests

```bash
cd tests
./run_tests.sh            # PASS/FAIL per case
./run_tests.sh --emit     # also regenerate RESULTS.md
```

Requires the [DuckDB CLI](https://duckdb.org/docs/installation/) on `PATH`
(`brew install duckdb`, or set `DUCKDB=/path/to/duckdb`). No Python, network, or credentials.

## Relationship to `atlan-lakehouse`

The sibling [`../atlan-lakehouse/`](../atlan-lakehouse/) skill teaches you to *query* the lakehouse
(GOLD schema + ~45 SQL templates). This skill decides *what to move* from an existing API
integration and emits the SQL, reusing that schema/templates rather than duplicating them.
