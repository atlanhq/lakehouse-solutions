# Lakehouse Solutions

## Overview

This repository provides a collection of solutions for the Atlan Metadata Lakehouse (MDLH), enabling Atlan customers to deploy production-ready tools on their own compute environments. Solutions include analytical models (Gold Layer), maintenance utilities, and more.

## Supported Platforms

- **Snowflake** ❄️
- **Databricks** 🔷
- **BigQuery** ☁️
- **DuckDB** 🦆 *(coming soon)*
- **Trino** 🚀 *(coming soon)*

## Solutions

### Gold Layer

The Gold Layer provides curated, analytics-ready metadata views that serve as the single entry point for both human and AI consumption of lakehouse metadata.

**What it delivers:**

- **Unified Asset Registry**: Centralized view of all assets across SQL, BI, pipelines, data quality, and object domains
- **Relational Asset Details**: Consolidated metadata for databases, schemas, tables, views, columns, queries, and procedures
- **Governance & Classification**: Tag and custom metadata views for data governance
- **Lineage**: Complete multi-hop upstream and downstream lineage relationships
- **Data Quality**: Views for Atlan-native and third-party data quality rules
- **Pipeline Details**: Orchestration and pipeline asset metadata
- **Glossary**: Business glossary terms, categories, and hierarchies

### Catalog Integration *(Snowflake)*

Snowflake supports native Iceberg REST Catalog federation, allowing you to query the Atlan Lakehouse directly without any external scripts or scheduled refresh jobs. The catalog integration guide walks through creating an External Volume, Catalog Integration, and Linked Database.

### Foreign/External Iceberg Tables *(Databricks, BigQuery)*

Databricks and BigQuery do not currently support querying federated Iceberg REST catalogs natively. These scripts provide a workaround by creating local table references (foreign Iceberg tables in Databricks Unity Catalog, external Iceberg tables in BigQuery) that point directly to the Atlan Lakehouse metadata files. The scripts handle both initial table creation and ongoing metadata refresh to keep tables in sync. Databricks supports both AWS S3 and Azure ADLS storage.

### AI Agent Skills

Two [Agent Skills](https://agentskills.io) for AI coding agents (Claude Code, Cortex Code, Genie Code). They do **different jobs** — pick by the question you're starting from:

| Skill | Use it when | Starting point |
|-------|-------------|----------------|
| **[skills/atlan-lakehouse/](./skills/atlan-lakehouse/)** | *"I'm on the Lakehouse — teach me to query it."* Connect to the lakehouse and run metadata/usage queries. Includes ~45 SQL templates (metadata completeness, lineage, glossary export, usage analytics). | You want to **write new lakehouse queries**. |
| **[skills/api-to-lakehouse/](./skills/api-to-lakehouse/)** | *"I have existing Atlan API / SDK calls — move the reads to the Lakehouse."* Classifies each API call as migratable-read vs stay-on-SDK, translates index-search / FluentSearch reads into equivalent GOLD SQL (to run on your warehouse, or from pyatlan 11.11.0+ with `client.lakehouse` on Atlan's compute), and ships a runnable harness that proves the SQL returns the same results. | You have **existing pyatlan code** to migrate. |

The two compose: `api-to-lakehouse` decides *what* to move and emits the SQL; `atlan-lakehouse` is the schema + template reference it builds on.

### MDLH Table Maintenance *(Snowflake only)*

A native Snowflake Streamlit app that identifies stale Iceberg tables and provides an option to repair them by refreshing metadata and enabling auto-refresh.

## Getting Started

### Prerequisites

- Access to one of the supported compute environments
- Appropriate permissions to create databases, schemas, views, and tables
- Connection to your Atlan metadata catalog

### Platform Guides

Navigate to the platform-specific folder for available solutions and setup instructions:

- [Snowflake](./snowflake/)
- [Databricks](./databricks/)
- [BigQuery](./bigquery/)

## Use Cases

- **Analytics & Reporting**: Query-ready metadata for business intelligence and analytics
- **AI/ML Consumption**: Structured metadata for AI agents and machine learning models
- **Data Governance**: Standardized views for compliance and governance reporting
- **Lineage Analysis**: Complete lineage visualization and impact analysis
- **Asset Discovery**: Unified search and discovery across all metadata types

## Repository Structure

```
lakehouse-solutions/
├── README.md                              # This file
├── snowflake/
│   ├── README.md                          # Snowflake solutions overview
│   ├── catalog-integration/
│   │   └── README.md                      # Catalog integration setup guide
│   ├── gold-layer/
│   │   ├── README.md                      # Gold Layer setup guide
│   │   └── MDLH_Gold_layer.sql            # Gold Layer deployment script
│   └── mdlh-table-maintenance/
│       ├── README.md                      # Table maintenance setup guide
│       └── MDLH_table_refresh_repair.py   # Streamlit app
├── databricks/
│   ├── README.md                          # Databricks solutions overview
│   ├── gold-layer/
│   │   ├── README.md                      # Gold Layer setup guide
│   │   ├── MDLH_Gold_layer.sql            # Gold Layer deployment script
│   │   └── refresh_materialized_views.sql # Scheduled refresh script
│   └── foreign-iceberg-tables/
│       ├── README.md                      # Foreign Iceberg Tables setup guide
│       ├── dbx_foreign_iceberg_tables_create.py   # Table creation script
│       └── dbx_foreign_iceberg_tables_refresh.py  # Table refresh script
├── bigquery/
│   ├── README.md                          # BigQuery solutions overview
│   ├── gold-layer/
│   │   ├── README.md                      # Gold Layer setup guide
│   │   └── MDLH_Gold_layer.sql            # Gold Layer deployment script
│   └── external-iceberg-tables/
│       ├── README.md                      # External Iceberg Tables setup guide
│       └── bq_external_iceberg_tables_create_refresh.py  # Create/refresh script
├── skills/
│   ├── atlan-lakehouse/                    # Skill: query the lakehouse (schema + ~45 templates)
│   │   ├── README.md                      # Installation & usage guide
│   │   ├── SKILL.md                       # Agent skill definition
│   │   └── references/                     # GOLD schema + SQL template library
│   └── api-to-lakehouse/                   # Skill: migrate API/SDK reads -> lakehouse SQL
│       ├── SKILL.md                       # The migration process (classify, translate, verify)
│       ├── references/                     # Classification, translation catalog, verification
│       └── tests/                          # DuckDB harness proving each translation (RESULTS.md)
├── duckdb/                                # Coming soon
└── trino/                                 # Coming soon
```

## Contributing

This repository is maintained by the Atlan team. For issues, questions, or contributions, please contact the Atlan engineering team.

## License

[Specify license here]

## Support

For support and questions:
- Documentation: See platform-specific README files
- Atlan Support: [Contact information]

---

**Note**: This repository contains deployment scripts for customer-managed infrastructure. All scripts are designed to be idempotent and production-ready.
