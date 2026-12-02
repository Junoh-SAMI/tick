# tick — Universal Automatic Database Discovery for Data Engineering, Databricks & Snowflake

[![CI](https://github.com/henrikbernard/tick/actions/workflows/ci.yml/badge.svg)](https://github.com/henrikbernard/tick/actions/workflows/ci.yml)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](https://opensource.org/licenses/MIT)

`tick` points at **any SQLAlchemy-supported database** (**PostgreSQL, SQL Server, DuckDB, SQLite, MySQL/MariaDB, Databricks Unity Catalog, Snowflake, Oracle, IBM DB2/AS400, SAP HANA, BigQuery**) OR **local/data-lake files & landing zones** (**Parquet, CSV, TSV, JSON/JSONL, `.gz`, Hive-partitioned directories, Delta Lake**) and automatically discovers everything a data engineer needs before building pipelines—with first-class **Databricks Lakehouse**, **Snowflake Data Cloud**, **Manufacturing / ERP / MES / OT**, **Data Contracts**, and **standalone offline HTML dashboards**.

```mermaid
flowchart LR
    SRC[("Any DB or File Lake\nPostgres · MSSQL · Oracle · SAP · DB2\nDatabricks · Snowflake · Parquet · CSV · JSONL · Delta")] --> CAT["Catalog & Safe Guardrails\n(NOLOCK / Timeout / Empty Triage)"]
    CAT --> PROF["Parallel Profiler (--workers N)\nStats · Quantiles · Freshness · PII · Governance"]
    PROF --> INT["DE & Manufacturing Intelligence\nFK Inference · SQL Lineage · CDC Audit\nOT Telemetry · BOMs · Legacy Dates · Delta & SF Lint"]
    INT --> HTML["3 Interactive HTML Dashboards\nDiscovery · Multi-Plant · Diff"]
    INT --> DBX["Databricks Bundle\nUC DDL · Lakeflow DLT · Metric Views · Genie"]
    INT --> SF["Snowflake Bundle\nDDL · Dynamic Tables · DMFs · Cortex Analyst"]
    INT --> CTR["Data Contracts\nDatabricks DQX · ODCS v3.0"]
    INT --> DBT["Full dbt Project\ndbt_project.yml · Macros · Staging · Incremental Silver · Gold BOM"]
```

---

## Key Capabilities

### 1. Core Discovery, File Lake Scanning, Profiling & Lineage
- **Universal Schema Catalog & File Lake Mounting**: Introspects RDBMS schemas, tables, views, materialized views, PKs, FKs, indexes, row counts, and sizes—OR point `tick discover` directly at a single file, glob (`./drop/*.csv`), Hive-partitioned folder, Delta Lake directory, or multi-format landing zone (`.parquet`, `.csv`, `.tsv`, `.json`, `.jsonl`, `.gz`).
- **Parallel Data Profiling (`--workers N`)**: Bounded thread-pool profiling for large ERP databases with null rates, distinct counts, cardinality classes, min/max, numeric mean/stddev/quantiles (`p25`/`p50`/`p75`), string lengths, top-K frequencies, and timestamp freshness/staleness checks.
- **Relationship & View SQL Lineage**: Collects explicit FKs, infers missing/unenforced joins with value-overlap verification, and parses view SQL via `sqlglot` for multi-hop lineage graphs.
- **Data Engineering Blueprint**: Classifies entity roles (`fact`, `dimension`, `event_log`, `bridge`, `reference`, `staging`, `view`), recommends ingestion strategies, watermarks, candidate PKs, and 0–100 table health scores.

### 2. Three Standalone Offline HTML Dashboards *(zero external CDNs)*
- **Discovery Dashboard (`tick discover --html`)**:
  - Overview KPIs, inline SVG **CDC Readiness Donut**, Health & Entity Role charts, and a 3-tier **Databricks Migration Wave Planner** (Wave 1 Fast-Track / Wave 2 Needs Config / Wave 3 Remediation Required) with Bronze MB/GB & daily row rollups.
  - Interactive **Catalog & Profiler** with column search/PII/null filters, inline SVG **Numeric Quantile Boxplots**, and proportional **Top-Value Bars**.
  - **Interactive ERD & Lineage DAG** with drag-to-pan, scroll-wheel zoom, live highlight search, Fit View, cycle handling, and one-click **Download SVG**.
  - Persisted Light/Dark theme toggle, **Print / PDF** executive summary layout, and downloadable Unity Catalog DDL / Lakeflow DLT / Snowflake DDL / Dynamic Tables / DMFs / dbt code.
- **Multi-Plant Harmonization Dashboard (`tick compare-sources --html`)**:
  - Interactive **Plant × Table Presence & Drift Heatmap**, alignment donut, drift breakdown bars, click-to-inspect column conflict & cast matrices, and copy/download **Unified Multi-Plant Databricks or Snowflake (`--target snowflake`) `UNION ALL` SQL**.
- **Schema & Data Drift Dashboard (`tick diff --html`)**:
  - Breaking vs Safe CI gate banner, added/removed tables & PK change lists, filterable column diffs (including breaking type narrowings), newly detected PII alerts, and Before vs After metric drift bars.

### 3. Databricks & Snowflake Target Readiness (`--target databricks | snowflake | both`)
- **Unity Catalog & Snowflake Connectors**: Connect directly to Databricks SQL Warehouses (`databricks://...`) or Snowflake (`snowflake://...`) alongside upstream OLTP/ERP databases (`SAMPLE (N ROWS)`, `INFORMATION_SCHEMA.TABLES`, `STATEMENT_TIMEOUT_IN_SECONDS`).
- **CDC Readiness Audit**: Inspects SQL Server Change Tracking/CDC, PostgreSQL `wal_level`/`REPLICA IDENTITY`, Oracle `ARCHIVELOG`/supplemental logging, MySQL `binlog_format`, Snowflake Streams/Change Tracking, PK presence, and unsupported column types.
- **Dual-Platform Compatibility Linters**:
  - **Spark / Delta Lake**: Flags illegal column names, `DECIMAL` > 38, `MONEY`/exotic types, timezone-naive `TIMESTAMP_NTZ`, and recommends **Liquid Clustering (`CLUSTER BY`)**.
  - **Snowflake**: Maps native `NUMBER`/`TIMESTAMP_NTZ`/`TIMESTAMP_LTZ`/`TIME`/`VARIANT`/`GEOGRAPHY`, flags quoted identifiers, `NUMBER` > 38, `VARIANT` 16 MB limits, Automatic Clustering cost advisories, and Virtual Warehouse sizing (`XSMALL`–`LARGE`).
- **Databricks Asset Bundle (`--databricks-dir`)**:
  - `unity_catalog_ddl.sql`: Delta `CREATE TABLE` with Liquid Clustering, CDF, Deletion Vectors, UC tags, and type-matched row-filter / column-mask templates.
  - `lakeflow_pipeline.py`: Ready-to-run **Lakeflow Declarative Pipelines (DLT)** Bronze → Silver Python with atomic column renaming, legacy date stitching, `@dlt.expect_all`, `dlt.apply_changes`, batch Materialized Views, and streaming watermarks.
  - `ingestion_sizing.md`: Backfill size, daily velocity, cadence, and Databricks compute tier plan.
- **Snowflake Asset Bundle (`--snowflake-dir`)**:
  - `snowflake_ddl.sql`: `CREATE TABLE` with `CHANGE_TRACKING = TRUE`, Object Tags (`CREATE TAG`), type-matched **Row Access Policies** (multi-plant isolation), and type-matched **Dynamic Data Masking Policies** (PII / cost / ITAR).
  - `snowflake_dynamic_tables.sql`: Bronze → Silver **Snowflake Dynamic Tables** (`TARGET_LAG`, `WAREHOUSE`, native `TRY_TO_TIMESTAMP_NTZ` / `DATEADD` legacy date parsing, OT quality `WHERE` filters, and `QUALIFY ROW_NUMBER()` deduplication).
  - `snowflake_dmf.sql`: **Snowflake Data Metric Functions (DMFs)** (`SNOWFLAKE.CORE.ROW_COUNT`, `DUPLICATE_COUNT`, `NULL_COUNT`, `FRESHNESS`, plus custom `BAD_OPC_QUALITY_COUNT` for numeric OPC Classic sensors).
  - `snowflake_sizing.md`: Openflow / Snowpipe Streaming / COPY INTO connector plan, Dynamic Table lag, clustering advisory, and Virtual Warehouse sizing.
- **Full Runnable dbt Project Generator (`--dbt-dir`, also bundled in `dbt/`)**:
  - `dbt_project.yml`, env-var-safe `profiles.yml.example` (`dbt-databricks`, `dbt-snowflake`, and offline `dev_duckdb`), `packages.yml` (`dbt_utils`), and `macros/tick_platform_macros.sql` (cross-platform legacy ERP date/time parsers & recursive hierarchy array helpers for Databricks, Snowflake, DuckDB & PostgreSQL).
  - **Bronze → Staging (`models/staging/`)**: `sources.yml` (freshness, quoting, PII meta, FK tests) + adapter-portable `stg_*` renaming views.
  - **Incremental Silver (`models/silver/`)**: `slv_*` models with `materialized='incremental'`, `unique_key`, `is_incremental()` watermark predicates, `ROW_NUMBER() ... NULLS LAST` dedup, legacy ERP date stitching, OT sensor quality filtering, Liquid Clustering / Snowflake clustering keys, and `_slv_models.yml` tests (`unique`, `not_null`, `dbt_utils.unique_combination_of_columns`, `relationships`, safe `accepted_values`).
  - **Gold Analytics (`models/gold/`)**: Recursive BOM/hierarchy explosion models (`gold_*_exploded.sql`), OT telemetry hourly/daily rollups (`gold_*_hourly.sql`), and fan-out-safe star-schema enriched fact marts (`fct_*.sql`).
- **Data Contract Exporter (`--contracts-dir`)**:
  - `dqx_checks.yml`: **Databricks Labs DQX** quality checks (`is_unique`, `is_not_null`, `is_in_list`, `is_in_range`, OT quality checks) with sensitive values excluded.
  - `data_contract.odcs.yml`: **Open Data Contract Standard (ODCS v3.0.0)** YAML targeting Databricks, Snowflake, or both.
- **AI & Semantic Layer Exporter (`--semantic-dir`, also bundled in `databricks/` & `snowflake/`)**:
  - `cortex_analyst_semantic_model.yml`: **Snowflake Cortex Analyst** semantic model YAML grounded in discovered Silver Dynamic Tables, Gold exploded BOM tables, ERP/SAP glossary names & synonyms, parsed legacy date time dimensions, verified `many_to_one` joins, safe non-PII `sample_values`/`is_enum`, PII/ITAR exclusions, and Snowflake-validated **Verified Queries (VQRs)**.
  - `metric_views.sql`: **Databricks Unity Catalog Metric Views** (`WITH METRICS LANGUAGE YAML`, spec v1.1) with governed `dimensions`, calendar grain helpers, star-schema `joins`, `measures` (`SUM`/`AVG`/`COUNT`/`MAX` with currency/percent format hints), OT telemetry views, and Gold BOM rollups.
  - `genie_context.md`: Copy-paste **Databricks AI/BI Genie Space** setup guide with recommended Silver/Gold assets, Genie general instructions, ERP acronym glossary, verified join paths, PII-free filter value dictionary, and starter benchmark SQL queries.

### 4. Manufacturing, ERP & OT Intelligence
- **Production Shop-Floor Safety Guardrails**: `--read-uncommitted` (`WITH (NOLOCK)` / `WITH UR`), `--query-timeout`, `--skip-empty-tables`, `--skip-tables-over-mb`, `--use-tablesample`, and credential masking in URLs/ODBC strings.
- **ERP / SAP Semantic Glossary**: Built-in SAP/MES glossary (`MARA`, `AUFK`, `WERKS`, `MATNR`, `STPRS`, etc.), automatic SAP `DD02T`/`DD03T` extraction, and custom `--glossary custom.yml` overrides.
- **Legacy Date/Time Detection**: `YYYYMMDD`, JDE/SAP Julian (`CYYDDD`/`YYYYDDD`), Excel serial dates, `HHMMSS`, and split DATE + TIME pairs (`ERDAT` + `ERZET`) with PySpark stitching expressions.
- **OT Historian & PLC Telemetry**: Narrow EAV tag tables & wide PLC polling tables, per-tag polling cadence, flatlined sensor detection, OPC Classic/UA bad quality code rates, and watermark delay recommendations.
- **Recursive BOM & Lot Genealogy**: Detects self-referential parent/child part, lot, work-order, and asset trees.
- **Manufacturing Governance**: Plant isolation keys (`plant_id`, `WERKS` → UC row filters), commercial pricing/cost (`unit_cost`, `STPRS` → UC column masks), and ITAR/CAD/IP (`cad_drawing_path` → UC compliance tags).

---

## Installation

```bash
git clone https://github.com/henrikbernard/tick.git
cd tick
pip install -e .

# Optional database drivers:
pip install -e ".[duckdb]"      # DuckDB
pip install -e ".[databricks]"  # Databricks Unity Catalog SQL Warehouse
pip install -e ".[postgres]"    # PostgreSQL (psycopg3)
pip install -e ".[mssql]"       # SQL Server (pyodbc)
pip install -e ".[oracle]"      # Oracle (oracledb)
pip install -e ".[mysql]"       # MySQL / MariaDB (pymysql)
pip install -e ".[db2]"         # IBM DB2 / AS400
pip install -e ".[hana]"        # SAP HANA
pip install -e ".[snowflake]"   # Snowflake
pip install -e ".[bigquery]"    # BigQuery
```

---

## Quick Start

```bash
# 1. Check installed SQLAlchemy database drivers
tick drivers

# 2. Generate Smart Factory (SAP + MES + OT Historian + BOM) demos for two plants
tick demo ./plant_ohio.duckdb --domain manufacturing --plant plant_ohio
tick demo ./plant_munich.duckdb --domain manufacturing --plant plant_munich

# 3. Discover Plant Ohio with parallel workers, safety guardrails, and full artifact bundle
#    Writes: report.html, report.md, snapshot.json, dbt/, databricks/, snowflake/, contracts/
#    (Add `--target snowflake` or `--target databricks` to emit only one cloud platform)
tick discover ./plant_ohio.duckdb \
  --out-dir ./ohio-discovery \
  --workers 4 \
  --skip-empty-tables \
  --use-tablesample \
  --databricks-catalog manufacturing \
  --databricks-schema bronze_ohio \
  --snowflake-db MANUFACTURING \
  --snowflake-schema BRONZE_OHIO \
  --snowflake-warehouse COMPUTE_WH

# 4. Discover Plant Munich
tick discover ./plant_munich.duckdb --out-dir ./munich-discovery --workers 4 --quiet

# 5. Harmonize schemas across plants & generate interactive HTML dashboard + unified SQL
#    (Add `--use-glossary` or `--glossary custom.yml` to unify heterogeneous ERP/MES names like SAP AUFK <-> MES work_orders;
#     pass `--target snowflake --database MANUFACTURING` to generate Snowflake UNION ALL views)
tick compare-sources ./ohio-discovery/snapshot.json ./munich-discovery/snapshot.json \
  --target databricks \
  --use-glossary \
  --html ./harmonization.html \
  --md ./harmonization.md \
  --sql ./unified_silver_views.sql

# 6. Compare snapshots for CI schema drift & breaking change gating
tick diff ./ohio-discovery/snapshot.json ./munich-discovery/snapshot.json \
  --html ./drift.html \
  --md ./drift.md \
  --fail-on-breaking

# 7. Discover a multi-format Data Lake / SFTP file landing zone (Parquet, CSV, JSONL, Hive partitions)
tick demo ./lake_drop --domain files
tick discover ./lake_drop --out-dir ./lake-discovery

# 8. Start the zero-dependency MCP server for AI coding & analytics agents (Claude Desktop, Cursor, Antigravity)
tick mcp --snapshot ohio=./ohio-discovery/snapshot.json --snapshot munich=./munich-discovery/snapshot.json
tick mcp --snapshot ohio=./ohio-discovery/snapshot.json --print-config
```

---

## MCP Server (`tick mcp`)

`tick` ships with a built-in, zero-extra-dependency **Model Context Protocol (MCP)** stdio server so AI coding and analytics agents can inspect discovered schemas, lineage, verified join paths, PII/governance rules, diffs, multi-plant harmonization, and generated Databricks/Snowflake/dbt code—without unrestricted raw database access.

* **Security-first defaults:** PII, ITAR/IP, and commercial-sensitive sample/top/min/max values are automatically redacted (even for unredacted snapshots) unless `--allow-raw-pii` is passed; `plant_isolation_key` values stay visible for filtering. When `--snapshot` or `--target` is passed, live discovery is locked off by default (`--allow-live-discovery` to opt in).
* **Tools (11 read-only + 2 opt-in live):** `list_sources`, `get_overview`, `list_tables`, `describe_table`, `search_columns`, `get_relationships` (with shortest BFS join-path finder), `get_lineage`, `get_governance_report`, `generate_code` (21 Databricks/Snowflake/dbt/Contract/Semantic/Markdown artifacts), `diff_sources`, `harmonize_sources`, plus `load_snapshot` and `discover_source`.
* **Resources & Prompts:** `tick://sources`, `tick://sources/<name>/{overview,report.md,governance,lineage}`, `tick://sources/{source}/tables/{table}`, plus guided prompts (`migration_plan`, `sql_query_assistant`, `governance_audit`, `multi_plant_harmonization`).

Generate a ready-to-paste client configuration snippet with:

```bash
tick mcp --snapshot ./ohio-discovery/snapshot.json --print-config
```

---

## Output Bundle (`tick discover -o <dir>`)

| Artifact | Purpose |
|---|---|
| `report.html` | Standalone interactive Discovery Dashboard (Overview charts, Wave Planner, Catalog, ERD, Lineage, Quality, Code) |
| `report.md` | GitHub-flavored Markdown data dictionary with Mermaid ERD & Lineage diagrams |
| `snapshot.json` | Machine-readable Pydantic snapshot for `tick diff` and `tick compare-sources` |
| `databricks/unity_catalog_ddl.sql` | Unity Catalog Delta DDL with Liquid Clustering, CDF, tags, and type-matched mask/row-filter stubs |
| `databricks/lakeflow_pipeline.py` | Databricks Lakeflow Declarative Pipeline (DLT) Bronze → Silver Python code (uses Auto Loader `cloudFiles` for files) |
| `databricks/autoloader_ingest.sql` | Databricks SQL `COPY INTO` / Volume / `SHALLOW CLONE` ingestion script *(emitted for file sources)* |
| `databricks/gold_hierarchies.sql` | Recursive CTE Gold Delta SQL for detected BOMs, lot genealogy & asset trees (cycle-safe, plant-scoped) |
| `databricks/metric_views.sql` | **Databricks Unity Catalog Metric Views** (`WITH METRICS LANGUAGE YAML` v1.1) with joins, dimensions & measures |
| `databricks/genie_context.md` | **Databricks AI/BI Genie Space** instructions, verified joins, PII-free filter reference & benchmark SQL |
| `databricks/databricks.yml` | Deployment-ready **Databricks Asset Bundle (DABs)** manifest (`dev`/`prod` jobs, serverless DLT & dashboard) |
| `databricks/lakeview_dashboard.lvdash.json` | **Databricks AI/BI Lakeview** operational & manufacturing dashboard definition |
| `databricks/ingestion_sizing.md` | Backfill volume, daily row velocity, cadence, CDC audit, and Delta linter report |
| `snowflake/snowflake_ddl.sql` | Snowflake `CREATE TABLE` with `CHANGE_TRACKING`, Object Tags, Row Access Policies & Masking Policies |
| `snowflake/snowflake_file_ingest.sql` | Snowflake `CREATE FILE FORMAT`, `STAGE`, `COPY INTO` & Snowpipe templates *(emitted for file sources)* |
| `snowflake/snowflake_dynamic_tables.sql` | Bronze → Silver Snowflake Dynamic Tables with `TARGET_LAG`, legacy dates, OT filters & `QUALIFY` dedup |
| `snowflake/snowflake_gold_hierarchies.sql` | Recursive CTE Gold Dynamic Tables for BOMs, lot genealogy & asset trees (`ARRAY_CONTAINS` cycle guard) |
| `snowflake/cortex_analyst_semantic_model.yml` | **Snowflake Cortex Analyst** semantic model YAML with glossary synonyms, joins, safe enums & verified queries |
| `snowflake/snowflake_dmf.sql` | Snowflake Data Metric Functions (DMFs) for row count, nulls, duplicates, freshness & OPC quality |
| `snowflake/snowflake.yml` | Deployment-ready **Snowflake CLI (`snow`) v2** project manifest |
| `snowflake/streamlit_app.py` | **Streamlit in Snowflake (SiS)** observability, Dynamic Table lag, DMF, OT telemetry & BOM monitor app |
| `snowflake/snowflake_sizing.md` | Snowflake connector, Dynamic Table lag, clustering advisory, and Virtual Warehouse sizing plan |
| `contracts/dqx_checks.yml` | Databricks Labs DQX data quality rules YAML |
| `contracts/data_contract.odcs.yml` | Open Data Contract Standard (ODCS v3.0.0) YAML contract |
| `dbt/dbt_project.yml` + `profiles.yml.example` + `packages.yml` | Runnable dbt Core / dbt Cloud project manifests & env-var-safe Databricks/Snowflake/DuckDB profiles |
| `dbt/macros/tick_platform_macros.sql` | Cross-platform dbt macros for legacy ERP date parsing & recursive BOM/hierarchy arrays |
| `dbt/models/staging/` + `silver/` + `gold/` | Staging views (`sources.yml`), incremental Silver models (`_slv_models.yml` tests), Gold BOM/OT/fact marts |

---

## Development & Testing

```bash
pip install -e ".[dev]"
pytest -v
```

---

## License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
