"""Generate a complete, runnable dbt Core / dbt Cloud project (Bronze -> Incremental Silver -> Gold).

Produces:
- dbt_project.yml, profiles.yml.example (Databricks / Snowflake / local DuckDB), packages.yml, README.md
- macros/tick_platform_macros.sql (portable legacy date/time parsing & recursive hierarchy array helpers)
- models/staging/sources.yml, _stg_models.yml, stg_<schema>__<table>.sql
- models/silver/_slv_models.yml (data tests: unique, not_null, composite PKs, relationships, accepted_values),
  slv_<name>.sql (incremental merge/append, watermarks, legacy dates, OT quality filters, dedup)
- models/gold/_gold_models.yml, gold_<name>_exploded.sql (recursive BOM/hierarchy CTEs),
  gold_<name>_hourly.sql (OT telemetry rollups), fct_<name>.sql (star-schema enriched fact marts)
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

from tick.exporters.gold_sql import (
    _find_plant_column,
    _find_quantity_column,
    get_hierarchy_tables,
)
from tick.models import ColumnInfo, DiscoveryResult, RelationshipInfo, TableInfo

_SIMPLE_DBT_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")
_BACKTICK_DIALECTS = {"databricks", "spark", "bigquery", "mysql", "mariadb"}

# SQL reserved keywords that must be quoted via adapter.quote() when used as identifiers
_RESERVED_SQL_IDENTS = {
    "all", "alter", "and", "any", "array", "as", "authorization", "between", "both", "by", "case",
    "cast", "check", "collate", "column", "connect", "constraint", "create", "cross", "current",
    "current_catalog", "current_date", "current_role", "current_schema", "current_time",
    "current_timestamp", "current_user", "default", "delete", "desc", "distinct", "do", "drop",
    "else", "end", "except", "exists", "false", "fetch", "filter", "following", "for", "foreign",
    "from", "full", "grant", "group", "having", "ilike", "in", "index", "inner", "insert",
    "intersect", "into", "is", "join", "key", "lateral", "leading", "left", "like", "limit",
    "localtime", "localtimestamp", "match_recognize", "merge", "minus", "natural", "not", "null",
    "offset", "on", "only", "or", "order", "outer", "over", "partition", "preceding", "primary",
    "qualify", "range", "references", "regexp", "returning", "revoke", "right", "rlike", "row",
    "rows", "sample", "select", "set", "some", "start", "table", "tablesample", "then", "to",
    "trailing", "true", "try_cast", "union", "unique", "update", "user", "using", "value",
    "values", "view", "when", "where", "window", "with",
}


def _slug(text: str) -> str:
    cleaned = re.sub(r"[^a-z0-9_]+", "_", text.lower()).strip("_") or "default"
    if cleaned[0].isdigit():
        cleaned = f"c_{cleaned}"
    return cleaned


def _jinja_str(val: str) -> str:
    return val.replace("\\", "\\\\").replace("'", "\\'")


def _needs_quoting(ident: str) -> bool:
    return not _SIMPLE_DBT_IDENT_RE.match(ident) or ident.lower() in _RESERVED_SQL_IDENTS


def _quote_dbt_ident(val: str, dialect: str) -> str:
    if dialect.lower() in _BACKTICK_DIALECTS:
        return f"`{val.replace('`', '``')}`"
    return f'"{val.replace(chr(34), chr(34) * 2)}"'


def _target_aware_quoted_ident(val: str) -> str:
    """Quote an identifier in a YAML property (e.g. loaded_at_field) for whichever dbt target runs it.

    Properties are rendered without `adapter`, so pick backticks vs double quotes from `target.type`.
    """
    backtick = _quote_dbt_ident(val, "databricks")
    double = _quote_dbt_ident(val, "snowflake")
    backtick_targets = ", ".join(f"'{d}'" for d in sorted(_BACKTICK_DIALECTS))
    return (
        f"{{% if target.type in [{backtick_targets}] %}}{backtick}"
        f"{{% else %}}{double}{{% endif %}}"
    )


def _dbt_col_ref(alias: str) -> str:
    """Reference an identifier safely across all dbt adapters using adapter.quote() when needed."""
    if _needs_quoting(alias):
        return f"{{{{ adapter.quote('{_jinja_str(alias)}') }}}}"
    return alias


def _dbt_macro_col_arg(alias: str, table_alias: str | None = None) -> str:
    """Build a Jinja expression argument for a tick_* macro (never nesting '{{' inside '{{')."""
    if _needs_quoting(alias):
        quoted = f"adapter.quote('{_jinja_str(alias)}')"
        return f"'{table_alias}.' ~ {quoted}" if table_alias else quoted
    return f"'{table_alias}.{alias}'" if table_alias else f"'{alias}'"


def _dbt_config_col_literal(alias: str) -> str:
    """Format a column identifier inside dbt's {{ config(...) }} block (quotes reserved words)."""
    if _needs_quoting(alias):
        return f"adapter.quote('{_jinja_str(alias)}')"
    return f"'{_jinja_str(alias)}'"


def _resolve_target_dialect(result: DiscoveryResult, target_dialect: str = "auto") -> str:
    if target_dialect != "auto":
        return target_dialect.lower()
    tp = result.config.target_platform
    if tp == "snowflake":
        return "snowflake"
    if tp == "databricks":
        return "databricks"
    if result.overview.dialect in {"snowflake", "databricks"}:
        return result.overview.dialect
    return "databricks"


def _build_schema_source_names(schemas: list[str], prefix: str) -> dict[str, str]:
    """Deterministically map each schema name to a unique dbt source name (avoids slug collisions)."""
    sorted_schemas = sorted(set(schemas))
    if len(sorted_schemas) <= 1:
        return {s: prefix for s in sorted_schemas}
    seen: set[str] = set()
    mapping: dict[str, str] = {}
    for schema_name in sorted_schemas:
        base = f"{prefix}_{_slug(schema_name)}"
        cand = base
        sfx = 2
        while cand in seen:
            cand = f"{base}_{sfx}"
            sfx += 1
        seen.add(cand)
        mapping[schema_name] = cand
    return mapping


def _build_column_alias_map(tbl: TableInfo) -> dict[str, str]:
    """Deterministically map raw column names -> unique snake_case Staging/Silver aliases."""
    seen: set[str] = set()
    mapping: dict[str, str] = {}
    for col in tbl.columns:
        base = _slug(col.name)
        alias = base
        sfx = 2
        while alias in seen:
            alias = f"{base}_{sfx}"
            sfx += 1
        seen.add(alias)
        mapping[col.name] = alias
    return mapping


def _resolve_col_ci(mapping: dict[str, str], raw_col: str) -> str | None:
    if raw_col in mapping:
        return mapping[raw_col]
    low = raw_col.lower()
    for k, v in mapping.items():
        if k.lower() == low:
            return v
    return None


def _find_col_ci(tbl: TableInfo, raw_col: str) -> ColumnInfo | None:
    for c in tbl.columns:
        if c.name == raw_col:
            return c
    low = raw_col.lower()
    for c in tbl.columns:
        if c.name.lower() == low:
            return c
    return None


def _is_direct_pii(col: ColumnInfo) -> bool:
    return bool(col.profile and col.profile.pii_findings)


def _is_itar_or_ip(col: ColumnInfo) -> bool:
    return bool(
        col.profile
        and any(g.category == "ip_or_export_controlled" for g in col.profile.governance_findings)
    )


def _is_unique_single_key(tbl: TableInfo, col_name: str) -> bool:
    """True only when uniqueness is enforced by the database (PK, unique column or unique index).

    Sample-based primary_key_candidates are deliberately NOT trusted here: a join onto a key that was
    merely unique in the profiling sample can fan out fact rows in the Gold mart.
    """
    col_low = col_name.lower()
    if len(tbl.primary_key) == 1 and tbl.primary_key[0].lower() == col_low:
        return True
    if any(c.name.lower() == col_low and c.is_unique for c in tbl.columns):
        return True
    if any(idx.unique and len(idx.columns) == 1 and idx.columns[0].lower() == col_low for idx in tbl.indexes):
        return True
    return False


def _relationship_test_args(to: str, field: str, rel: RelationshipInfo) -> dict[str, Any]:
    """dbt `relationships` test args; inferred (non-declared) FKs warn instead of failing the build."""
    args: dict[str, Any] = {"to": to, "field": field}
    if rel.kind != "explicit_fk":
        args["config"] = {"severity": "warn"}
    return args


def _is_unique_column_set(tbl: TableInfo, col_names: list[str]) -> bool:
    if not col_names:
        return False
    if len(col_names) == 1:
        return _is_unique_single_key(tbl, col_names[0])
    target_set = {c.lower() for c in col_names}
    if tbl.primary_key and {p.lower() for p in tbl.primary_key} == target_set and len(tbl.primary_key) == len(col_names):
        return True
    for idx in tbl.indexes:
        if idx.unique and {c.lower() for c in idx.columns} == target_set and len(idx.columns) == len(col_names):
            return True
    return False


def _resolve_referred_table(
    src_tbl: TableInfo,
    referred_schema: str | None,
    referred_table: str,
    tables_by_full: dict[str, TableInfo],
) -> TableInfo | None:
    cand_schema = referred_schema or src_tbl.schema_name
    cand_full = f"{cand_schema}.{referred_table}"
    if cand_full in tables_by_full:
        return tables_by_full[cand_full]
    low = cand_full.lower()
    for full, tbl in tables_by_full.items():
        if full.lower() == low:
            return tbl
    matches = [t for t in tables_by_full.values() if t.name.lower() == referred_table.lower()]
    return matches[0] if len(matches) == 1 else None


# =============================================================================
# 1. Project Scaffolding: dbt_project.yml, profiles.yml.example, packages.yml, macros
# =============================================================================


def render_dbt_project_yml(
    result: DiscoveryResult,
    project_name: str | None = None,
    target_dialect: str = "auto",
) -> str:
    """Render a runnable dbt_project.yml with staging/silver/gold schemas, macros & vars."""
    proj = f"tick_{_slug(project_name or result.overview.database_name)}"
    dialect = _resolve_target_dialect(result, target_dialect)

    silver_cfg: dict[str, Any] = {
        "+materialized": "table",
        "+schema": "SILVER" if dialect == "snowflake" else "silver",
        "+tags": ["silver"],
    }
    gold_cfg: dict[str, Any] = {
        "+materialized": "table",
        "+schema": "GOLD" if dialect == "snowflake" else "gold",
        "+tags": ["gold"],
    }
    staging_cfg: dict[str, Any] = {
        "+materialized": "view",
        "+schema": "STAGING" if dialect == "snowflake" else "staging",
        "+tags": ["staging"],
    }
    # Only emit Databricks-specific +file_format when exclusively targeting Databricks (avoids dbt1060 on Snowflake/DuckDB)
    if dialect == "databricks" and result.config.target_platform == "databricks":
        silver_cfg["+file_format"] = "delta"
        gold_cfg["+file_format"] = "delta"

    doc: dict[str, Any] = {
        "name": proj,
        "version": "1.0.0",
        "config-version": 2,
        "profile": proj,
        "model-paths": ["models"],
        "macro-paths": ["macros"],
        "test-paths": ["tests"],
        "seed-paths": ["seeds"],
        "analysis-paths": ["analyses"],
        "clean-targets": ["target", "dbt_packages"],
        "vars": {
            "tick_source_system": result.overview.database_name,
            "tick_bom_max_depth": 20,
            "tick_opc_good_threshold": 192,
        },
        "models": {
            proj: {
                "staging": staging_cfg,
                "silver": silver_cfg,
                "gold": gold_cfg,
            }
        },
    }
    header = (
        f"# Auto-generated by tick: runnable dbt Core / dbt Cloud project for {result.overview.database_name}\n"
        f"# Source: {result.overview.dialect} | Default target dialect: {dialect}\n"
        "# Run: dbt deps && dbt build\n\n"
    )
    return header + yaml.safe_dump(doc, sort_keys=False, width=100)


def render_dbt_profiles_yml(
    result: DiscoveryResult,
    project_name: str | None = None,
    target_dialect: str = "auto",
) -> str:
    """Render an env-var-safe profiles.yml.example matching the target cloud platform(s) + local DuckDB."""
    proj = f"tick_{_slug(project_name or result.overview.database_name)}"
    tp = result.config.target_platform
    default_target = _resolve_target_dialect(result, target_dialect)

    outputs: dict[str, Any] = {}
    if tp in {"databricks", "both"} or default_target == "databricks":
        outputs["databricks"] = {
            "type": "databricks",
            "catalog": result.config.databricks_catalog,
            "schema": result.config.databricks_schema,
            "host": "{{ env_var('DATABRICKS_HOST') }}",
            "http_path": "{{ env_var('DATABRICKS_HTTP_PATH') }}",
            "token": "{{ env_var('DATABRICKS_TOKEN') }}",
            "threads": 4,
        }
    if tp in {"snowflake", "both"} or default_target == "snowflake":
        outputs["snowflake"] = {
            "type": "snowflake",
            "account": "{{ env_var('SNOWFLAKE_ACCOUNT') }}",
            "user": "{{ env_var('SNOWFLAKE_USER') }}",
            "password": "{{ env_var('SNOWFLAKE_PASSWORD') }}",
            "role": "{{ env_var('SNOWFLAKE_ROLE', 'TRANSFORMER') }}",
            "database": result.config.snowflake_database,
            "warehouse": result.config.snowflake_warehouse,
            "schema": result.config.snowflake_schema,
            "threads": 4,
            "client_session_keep_alive": False,
        }
    if default_target == "postgres":
        outputs["postgres"] = {
            "type": "postgres",
            "host": "{{ env_var('PGHOST', 'localhost') }}",
            "port": 5432,
            "user": "{{ env_var('PGUSER', 'postgres') }}",
            "pass": "{{ env_var('PGPASSWORD') }}",
            "dbname": result.overview.database_name,
            "schema": "public",
            "threads": 4,
        }
    outputs["dev_duckdb"] = {
        "type": "duckdb",
        "path": f"./{_slug(result.overview.database_name)}_dev.duckdb",
        "threads": 4,
    }

    if default_target == "duckdb":
        default_target = "dev_duckdb"
    elif default_target not in outputs:
        default_target = next(iter(outputs))

    payload = {
        proj: {
            "target": default_target,
            "outputs": outputs,
        }
    }
    header = (
        "# Copy to ~/.dbt/profiles.yml (or pass --profiles-dir .) and export the required env vars.\n"
        "# Zero credentials are hardcoded in this template.\n\n"
    )
    return header + yaml.safe_dump(payload, sort_keys=False, width=100)


def render_dbt_packages_yml(result: DiscoveryResult) -> str:
    """Render packages.yml (includes dbt-labs/dbt_utils for composite PK & generic tests)."""
    payload = {
        "packages": [
            {
                "package": "dbt-labs/dbt_utils",
                "version": [">=1.1.0", "<2.0.0"],
            }
        ]
    }
    header = "# Install dbt packages with: dbt deps\n\n"
    return header + yaml.safe_dump(payload, sort_keys=False, width=100)


def render_dbt_macros_sql() -> str:
    """Render cross-platform dbt Jinja macros for legacy ERP date/time parsing & recursive hierarchy arrays."""
    return """-- Auto-generated by tick: cross-platform dbt macros (Databricks, Snowflake, DuckDB, PostgreSQL)

{% macro tick_as_string(expr) -%}
  {%- if target.type in ['databricks', 'spark'] -%}
    CAST({{ expr }} AS STRING)
  {%- else -%}
    CAST({{ expr }} AS VARCHAR)
  {%- endif -%}
{%- endmacro %}

{% macro tick_as_double(expr) -%}
  {%- if target.type in ['databricks', 'spark', 'snowflake', 'duckdb'] -%}
    CAST({{ expr }} AS DOUBLE)
  {%- else -%}
    CAST({{ expr }} AS DOUBLE PRECISION)
  {%- endif -%}
{%- endmacro %}

{% macro tick_try_int(expr) -%}
  {#- Integer value of a string column when it is all digits (e.g. OPC quality code '64'), else NULL -#}
  {%- set s = 'TRIM(' ~ tick_as_string(expr) ~ ')' -%}
  {%- if target.type == 'snowflake' -%}
    TRY_TO_NUMBER({{ s }})
  {%- elif target.type in ['databricks', 'spark', 'duckdb'] -%}
    TRY_CAST({{ s }} AS BIGINT)
  {%- else -%}
    CASE WHEN {{ s }} ~ '^[0-9]+$' THEN CAST({{ s }} AS BIGINT) END
  {%- endif -%}
{%- endmacro %}

{% macro tick_int_str(expr, is_decimal=false) -%}
  {%- if is_decimal -%}
    {%- if target.type == 'snowflake' -%}
      TO_VARCHAR(CAST(TRUNC({{ expr }}) AS BIGINT))
    {%- elif target.type in ['databricks', 'spark'] -%}
      CAST(CAST({{ expr }} AS BIGINT) AS STRING)
    {%- else -%}
      CAST(CAST(TRUNC({{ expr }}) AS BIGINT) AS VARCHAR)
    {%- endif -%}
  {%- else -%}
    {{ tick_as_string(expr) }}
  {%- endif -%}
{%- endmacro %}

{% macro tick_pad_hhmmss(expr, is_decimal=false) -%}
  LPAD({{ tick_int_str(expr, is_decimal) }}, 6, '0')
{%- endmacro %}

{% macro tick_parse_yyyymmdd(expr, is_decimal=false) -%}
  {%- set s = tick_int_str(expr, is_decimal) -%}
  {%- if target.type == 'snowflake' -%}
    TRY_TO_DATE({{ s }}, 'YYYYMMDD')
  {%- elif target.type in ['databricks', 'spark'] -%}
    CAST(TRY_TO_TIMESTAMP({{ s }}, 'yyyyMMdd') AS DATE)
  {%- elif target.type == 'duckdb' -%}
    CAST(TRY_STRPTIME({{ s }}, '%Y%m%d') AS DATE)
  {%- else -%}
    CASE
      WHEN {{ s }} ~ '^[0-9]{8}$'
       AND CAST(SUBSTR({{ s }}, 1, 4) AS INTEGER) BETWEEN 1900 AND 2999
       AND CAST(SUBSTR({{ s }}, 5, 2) AS INTEGER) BETWEEN 1 AND 12
       AND CAST(SUBSTR({{ s }}, 7, 2) AS INTEGER) BETWEEN 1 AND 31
      THEN TO_DATE({{ s }}, 'YYYYMMDD')
      ELSE NULL
    END
  {%- endif -%}
{%- endmacro %}

{% macro tick_parse_yyyymmdd_ts(date_expr, time_expr, date_is_decimal=false, time_is_decimal=false) -%}
  {%- set ds = tick_int_str(date_expr, date_is_decimal) -%}
  {%- set ts = tick_pad_hhmmss(time_expr, time_is_decimal) -%}
  {%- if target.type == 'snowflake' -%}
    TRY_TO_TIMESTAMP_NTZ({{ ds }} || {{ ts }}, 'YYYYMMDDHH24MISS')
  {%- elif target.type in ['databricks', 'spark'] -%}
    TRY_TO_TIMESTAMP(CONCAT({{ ds }}, {{ ts }}), 'yyyyMMddHHmmss')
  {%- elif target.type == 'duckdb' -%}
    TRY_STRPTIME({{ ds }} || {{ ts }}, '%Y%m%d%H%M%S')
  {%- else -%}
    CASE
      WHEN {{ ds }} ~ '^[0-9]{8}$'
       AND {{ ts }} ~ '^[0-9]{6}$'
       AND CAST(SUBSTR({{ ds }}, 1, 4) AS INTEGER) BETWEEN 1900 AND 2999
       AND CAST(SUBSTR({{ ds }}, 5, 2) AS INTEGER) BETWEEN 1 AND 12
       AND CAST(SUBSTR({{ ds }}, 7, 2) AS INTEGER) BETWEEN 1 AND 31
       AND CAST(SUBSTR({{ ts }}, 1, 2) AS INTEGER) BETWEEN 0 AND 23
       AND CAST(SUBSTR({{ ts }}, 3, 2) AS INTEGER) BETWEEN 0 AND 59
       AND CAST(SUBSTR({{ ts }}, 5, 2) AS INTEGER) BETWEEN 0 AND 59
      THEN TO_TIMESTAMP({{ ds }} || {{ ts }}, 'YYYYMMDDHH24MISS')
      ELSE NULL
    END
  {%- endif -%}
{%- endmacro %}

{% macro tick_parse_julian_cyyddd(expr, is_decimal=false) -%}
  {%- set raw_s = tick_int_str(expr, is_decimal) -%}
  {%- set s = "LPAD(" ~ raw_s ~ ", 6, '0')" -%}
  {%- if target.type == 'snowflake' -%}
    IFF(
      LENGTH({{ raw_s }}) IN (5, 6) AND TRY_TO_NUMBER(SUBSTR({{ s }}, 4, 3)) BETWEEN 1 AND 366,
      DATEADD('DAY', TRY_TO_NUMBER(SUBSTR({{ s }}, 4, 3)) - 1, DATE_FROM_PARTS(TRY_TO_NUMBER(SUBSTR({{ s }}, 1, 1)) * 100 + 1900 + TRY_TO_NUMBER(SUBSTR({{ s }}, 2, 2)), 1, 1)),
      NULL
    )
  {%- elif target.type in ['databricks', 'spark'] -%}
    CASE
      WHEN LENGTH({{ raw_s }}) IN (5, 6) AND TRY_CAST(SUBSTRING({{ s }}, 4, 3) AS INT) BETWEEN 1 AND 366
      THEN DATE_ADD(MAKE_DATE(TRY_CAST(SUBSTRING({{ s }}, 1, 1) AS INT) * 100 + 1900 + TRY_CAST(SUBSTRING({{ s }}, 2, 2) AS INT), 1, 1), TRY_CAST(SUBSTRING({{ s }}, 4, 3) AS INT) - 1)
      ELSE NULL
    END
  {%- elif target.type == 'duckdb' -%}
    CASE
      WHEN LENGTH({{ raw_s }}) IN (5, 6) AND TRY_CAST(SUBSTR({{ s }}, 4, 3) AS INTEGER) BETWEEN 1 AND 366
      THEN MAKE_DATE(TRY_CAST(SUBSTR({{ s }}, 1, 1) AS INTEGER) * 100 + 1900 + TRY_CAST(SUBSTR({{ s }}, 2, 2) AS INTEGER), 1, 1) + CAST(TRY_CAST(SUBSTR({{ s }}, 4, 3) AS INTEGER) - 1 AS INTEGER)
      ELSE NULL
    END
  {%- else -%}
    CASE
      WHEN {{ raw_s }} ~ '^[0-9]{5,6}$' AND CAST(SUBSTR({{ s }}, 4, 3) AS INTEGER) BETWEEN 1 AND 366
      THEN MAKE_DATE(CAST(SUBSTR({{ s }}, 1, 1) AS INTEGER) * 100 + 1900 + CAST(SUBSTR({{ s }}, 2, 2) AS INTEGER), 1, 1) + (CAST(SUBSTR({{ s }}, 4, 3) AS INTEGER) - 1)
      ELSE NULL
    END
  {%- endif -%}
{%- endmacro %}

{% macro tick_parse_julian_yyyyddd(expr, is_decimal=false) -%}
  {%- set s = tick_int_str(expr, is_decimal) -%}
  {%- if target.type == 'snowflake' -%}
    IFF(
      LENGTH({{ s }}) = 7 AND TRY_TO_NUMBER(SUBSTR({{ s }}, 5, 3)) BETWEEN 1 AND 366,
      DATEADD('DAY', TRY_TO_NUMBER(SUBSTR({{ s }}, 5, 3)) - 1, DATE_FROM_PARTS(TRY_TO_NUMBER(SUBSTR({{ s }}, 1, 4)), 1, 1)),
      NULL
    )
  {%- elif target.type in ['databricks', 'spark'] -%}
    CASE
      WHEN LENGTH({{ s }}) = 7 AND TRY_CAST(SUBSTRING({{ s }}, 5, 3) AS INT) BETWEEN 1 AND 366
      THEN DATE_ADD(MAKE_DATE(TRY_CAST(SUBSTRING({{ s }}, 1, 4) AS INT), 1, 1), TRY_CAST(SUBSTRING({{ s }}, 5, 3) AS INT) - 1)
      ELSE NULL
    END
  {%- elif target.type == 'duckdb' -%}
    CASE
      WHEN LENGTH({{ s }}) = 7 AND TRY_CAST(SUBSTR({{ s }}, 5, 3) AS INTEGER) BETWEEN 1 AND 366
      THEN MAKE_DATE(TRY_CAST(SUBSTR({{ s }}, 1, 4) AS INTEGER), 1, 1) + CAST(TRY_CAST(SUBSTR({{ s }}, 5, 3) AS INTEGER) - 1 AS INTEGER)
      ELSE NULL
    END
  {%- else -%}
    CASE
      WHEN {{ s }} ~ '^[0-9]{7}$' AND CAST(SUBSTR({{ s }}, 5, 3) AS INTEGER) BETWEEN 1 AND 366
      THEN MAKE_DATE(CAST(SUBSTR({{ s }}, 1, 4) AS INTEGER), 1, 1) + (CAST(SUBSTR({{ s }}, 5, 3) AS INTEGER) - 1)
      ELSE NULL
    END
  {%- endif -%}
{%- endmacro %}

{% macro tick_parse_excel_serial(expr) -%}
  {%- if target.type == 'snowflake' -%}
    DATEADD('DAY', CAST(FLOOR(TRY_TO_DOUBLE(TO_VARCHAR({{ expr }}))) AS INTEGER), TO_DATE('1899-12-30'))
  {%- elif target.type in ['databricks', 'spark'] -%}
    DATE_ADD(DATE '1899-12-30', CAST(FLOOR(TRY_CAST({{ expr }} AS DOUBLE)) AS INT))
  {%- elif target.type == 'duckdb' -%}
    DATE '1899-12-30' + CAST(FLOOR(TRY_CAST({{ expr }} AS DOUBLE)) AS INTEGER)
  {%- else -%}
    CASE
      WHEN TRIM(CAST({{ expr }} AS VARCHAR)) ~ '^-?[0-9]+(\\.[0-9]+)?$'
      THEN DATE '1899-12-30' + CAST(FLOOR(CAST(TRIM(CAST({{ expr }} AS VARCHAR)) AS DOUBLE PRECISION)) AS INTEGER)
      ELSE NULL
    END
  {%- endif -%}
{%- endmacro %}

{% macro tick_stitch_date_and_hhmmss(date_expr, time_expr, time_is_decimal=false) -%}
  {%- set ts = tick_pad_hhmmss(time_expr, time_is_decimal) -%}
  {%- if target.type == 'snowflake' -%}
    TRY_TO_TIMESTAMP_NTZ(TO_CHAR({{ date_expr }}, 'YYYYMMDD') || {{ ts }}, 'YYYYMMDDHH24MISS')
  {%- elif target.type in ['databricks', 'spark'] -%}
    TRY_TO_TIMESTAMP(CONCAT(DATE_FORMAT({{ date_expr }}, 'yyyyMMdd'), {{ ts }}), 'yyyyMMddHHmmss')
  {%- elif target.type == 'duckdb' -%}
    TRY_STRPTIME(STRFTIME({{ date_expr }}, '%Y%m%d') || {{ ts }}, '%Y%m%d%H%M%S')
  {%- else -%}
    CASE
      WHEN {{ date_expr }} IS NOT NULL
       AND {{ ts }} ~ '^[0-9]{6}$'
       AND CAST(SUBSTR({{ ts }}, 1, 2) AS INTEGER) BETWEEN 0 AND 23
       AND CAST(SUBSTR({{ ts }}, 3, 2) AS INTEGER) BETWEEN 0 AND 59
       AND CAST(SUBSTR({{ ts }}, 5, 2) AS INTEGER) BETWEEN 0 AND 59
      THEN TO_TIMESTAMP(TO_CHAR({{ date_expr }}, 'YYYYMMDD') || {{ ts }}, 'YYYYMMDDHH24MISS')
      ELSE NULL
    END
  {%- endif -%}
{%- endmacro %}

{% macro tick_array_1(val_expr) -%}
  {%- if target.type == 'snowflake' -%}
    ARRAY_CONSTRUCT({{ tick_as_string(val_expr) }})
  {%- elif target.type in ['databricks', 'spark'] -%}
    ARRAY({{ tick_as_string(val_expr) }})
  {%- elif target.type == 'duckdb' -%}
    LIST_VALUE({{ tick_as_string(val_expr) }})
  {%- else -%}
    ARRAY[{{ tick_as_string(val_expr) }}]
  {%- endif -%}
{%- endmacro %}

{% macro tick_array_2(val1_expr, val2_expr) -%}
  {%- if target.type == 'snowflake' -%}
    ARRAY_CONSTRUCT({{ tick_as_string(val1_expr) }}, {{ tick_as_string(val2_expr) }})
  {%- elif target.type in ['databricks', 'spark'] -%}
    ARRAY({{ tick_as_string(val1_expr) }}, {{ tick_as_string(val2_expr) }})
  {%- elif target.type == 'duckdb' -%}
    LIST_VALUE({{ tick_as_string(val1_expr) }}, {{ tick_as_string(val2_expr) }})
  {%- else -%}
    ARRAY[{{ tick_as_string(val1_expr) }}, {{ tick_as_string(val2_expr) }}]
  {%- endif -%}
{%- endmacro %}

{% macro tick_array_append(arr_expr, val_expr) -%}
  {%- if target.type == 'snowflake' -%}
    ARRAY_APPEND({{ arr_expr }}, {{ tick_as_string(val_expr) }}::VARIANT)
  {%- elif target.type in ['databricks', 'spark'] -%}
    CONCAT({{ arr_expr }}, ARRAY({{ tick_as_string(val_expr) }}))
  {%- elif target.type == 'duckdb' -%}
    LIST_APPEND({{ arr_expr }}, {{ tick_as_string(val_expr) }})
  {%- else -%}
    ARRAY_APPEND({{ arr_expr }}, {{ tick_as_string(val_expr) }})
  {%- endif -%}
{%- endmacro %}

{% macro tick_array_contains(arr_expr, val_expr) -%}
  {%- if target.type == 'snowflake' -%}
    ARRAY_CONTAINS({{ tick_as_string(val_expr) }}::VARIANT, {{ arr_expr }})
  {%- elif target.type in ['databricks', 'spark'] -%}
    ARRAY_CONTAINS({{ arr_expr }}, {{ tick_as_string(val_expr) }})
  {%- elif target.type == 'duckdb' -%}
    LIST_CONTAINS({{ arr_expr }}, {{ tick_as_string(val_expr) }})
  {%- else -%}
    ({{ tick_as_string(val_expr) }} = ANY({{ arr_expr }}))
  {%- endif -%}
{%- endmacro %}

{% macro tick_array_join(arr_expr, delim=' -> ') -%}
  {%- if target.type == 'snowflake' -%}
    ARRAY_TO_STRING({{ arr_expr }}, '{{ delim }}')
  {%- elif target.type in ['databricks', 'spark'] -%}
    ARRAY_JOIN({{ arr_expr }}, '{{ delim }}')
  {%- elif target.type == 'duckdb' -%}
    ARRAY_TO_STRING({{ arr_expr }}, '{{ delim }}')
  {%- else -%}
    ARRAY_TO_STRING({{ arr_expr }}, '{{ delim }}')
  {%- endif -%}
{%- endmacro %}
"""


# =============================================================================
# 2. Bronze Sources & Staging Layer
# =============================================================================


def render_dbt_sources_yaml(
    result: DiscoveryResult,
    source_prefix: str | None = None,
    target_dialect: str = "auto",
) -> str:
    """Render a dbt version 2 sources.yml with freshness, metadata, and data tests.

    target_dialect is accepted for API compatibility; identifier quoting is resolved at dbt run time.
    """
    rel_by_source_col: dict[tuple[str, str], RelationshipInfo] = {}
    for rel in sorted(
        result.relationships,
        key=lambda r: (0 if r.kind == "explicit_fk" else 1, -r.confidence),
    ):
        if rel.kind == "explicit_fk" or rel.confidence >= 0.85:
            rel_by_source_col.setdefault((rel.source_table, rel.source_column.lower()), rel)

    schemas_map: dict[str, list[TableInfo]] = {}
    included_tables: dict[str, TableInfo] = {}
    for tbl in result.tables:
        if tbl.table_type == "table":
            schemas_map.setdefault(tbl.schema_name, []).append(tbl)
            included_tables[tbl.full_name] = tbl

    sources_list: list[dict[str, Any]] = []
    prefix = _slug(source_prefix or result.overview.database_name)
    source_name_map = _build_schema_source_names(list(schemas_map.keys()), prefix)

    for schema_name, tbls in sorted(schemas_map.items()):
        source_name = source_name_map[schema_name]
        source_tables: list[dict[str, Any]] = []

        for tbl in tbls:
            t_entry: dict[str, Any] = {"name": tbl.name}
            if _needs_quoting(tbl.name):
                t_entry["quoting"] = {"identifier": True}
            desc_parts = []
            if tbl.business_description or tbl.comment:
                desc_parts.append(tbl.business_description or tbl.comment or "")
            if tbl.recommendations:
                desc_parts.append(
                    f"Discovered role: {tbl.recommendations.entity_role}; "
                    f"recommended ingestion: {tbl.recommendations.ingestion_strategy}."
                )
            if desc_parts:
                t_entry["description"] = " ".join(desc_parts)

            if tbl.recommendations:
                temporal_wm = next(
                    (
                        w
                        for w in tbl.recommendations.watermark_candidates
                        if w.kind in {"updated_at", "event_timestamp", "created_at"}
                    ),
                    None,
                )
                if temporal_wm:
                    wm_col_obj = _find_col_ci(tbl, temporal_wm.column)
                    wm_col_ref = (
                        temporal_wm.column
                        if not _needs_quoting(temporal_wm.column)
                        else _target_aware_quoted_ident(temporal_wm.column)
                    )
                    loaded_field = (
                        f"cast({wm_col_ref} as timestamp)"
                        if (wm_col_obj is not None and wm_col_obj.canonical_type == "date")
                        else wm_col_ref
                    )
                    t_entry["loaded_at_field"] = loaded_field
                    t_entry["freshness"] = {
                        "warn_after": {"count": 24, "period": "hour"},
                        "error_after": {"count": 72, "period": "hour"},
                    }

            col_entries: list[dict[str, Any]] = []
            for col in tbl.columns:
                c_entry: dict[str, Any] = {"name": col.name}
                if _needs_quoting(col.name):
                    c_entry["quote"] = True
                if col.business_description or col.comment:
                    c_entry["description"] = col.business_description or col.comment

                tests: list[Any] = []
                if col.is_primary_key and len(tbl.primary_key) == 1:
                    tests.extend(["unique", "not_null"])
                else:
                    if not col.nullable:
                        tests.append("not_null")
                    if col.is_unique:
                        tests.append("unique")

                rel = rel_by_source_col.get((tbl.full_name, col.name.lower()))
                if rel and rel.target_table != tbl.full_name and rel.target_table in included_tables:
                    tgt_obj = included_tables[rel.target_table]
                    tgt_source_name = source_name_map[tgt_obj.schema_name]
                    rel_field = (
                        rel.target_column
                        if not _needs_quoting(rel.target_column)
                        else _dbt_col_ref(rel.target_column)
                    )
                    tests.append(
                        {
                            "relationships": _relationship_test_args(
                                f"source('{_jinja_str(tgt_source_name)}', '{_jinja_str(tgt_obj.name)}')",
                                rel_field,
                                rel,
                            )
                        }
                    )

                if tests:
                    c_entry["data_tests"] = tests

                if col.profile and col.profile.pii_findings:
                    c_entry["meta"] = {
                        "pii": True,
                        "pii_categories": [f.category for f in col.profile.pii_findings],
                    }

                col_entries.append(c_entry)

            t_entry["columns"] = col_entries
            source_tables.append(t_entry)

        src_entry: dict[str, Any] = {
            "name": source_name,
            "schema": schema_name,
            "description": f"Auto-discovered by tick from {result.overview.dialect} ({result.overview.database_name})",
            "tables": source_tables,
        }
        if _needs_quoting(schema_name):
            src_entry["quoting"] = {"schema": True}
        sources_list.append(src_entry)

    payload = {"version": 2, "sources": sources_list}
    return yaml.safe_dump(payload, sort_keys=False, width=100)


def _render_staging_sql(source_name: str, tbl: TableInfo) -> str:
    """Render an adapter-portable dbt Staging view model using adapter.quote() for special/reserved names."""
    rec = tbl.recommendations
    col_map = _build_column_alias_map(tbl)
    header_lines = [
        f"-- Auto-generated staging model for {tbl.full_name}",
    ]
    if tbl.semantic_name:
        header_lines.append(f"-- Business entity: {tbl.semantic_name}")
    if rec:
        header_lines.append(
            f"-- Role: {rec.entity_role} | Recommended strategy: {rec.ingestion_strategy}"
        )
        if rec.watermark_candidates:
            header_lines.append(
                f"-- Watermark candidate: {rec.watermark_candidates[0].column} ({rec.watermark_candidates[0].kind})"
            )

    col_lines: list[str] = []
    total_cols = len(tbl.columns)
    for idx, col in enumerate(tbl.columns):
        alias = col_map[col.name]
        comma = "" if idx == total_cols - 1 else ","
        pii_comment = ""
        if col.profile and col.profile.pii_findings:
            cats = ", ".join(f.category for f in col.profile.pii_findings)
            pii_comment = f" -- PII: {cats}"

        src_expr = _dbt_col_ref(col.name)
        alias_expr = _dbt_col_ref(alias)
        if alias != col.name:
            col_lines.append(f"        {src_expr} as {alias_expr}{comma}{pii_comment}")
        else:
            col_lines.append(f"        {alias_expr}{comma}{pii_comment}")

    if not col_lines:
        col_lines.append("        *")

    body = [
        *header_lines,
        "",
        "{{ config(materialized='view') }}",
        "",
        "with source as (",
        f"    select * from {{{{ source('{_jinja_str(source_name)}', '{_jinja_str(tbl.name)}') }}}}",
        "),",
        "",
        "renamed as (",
        "    select",
        *col_lines,
        "    from source",
        ")",
        "",
        "select * from renamed",
        "",
    ]
    return "\n".join(body)


def _render_staging_models_yml(
    base_tables: list[TableInfo],
    stg_name_map: dict[str, str],
) -> str:
    models: list[dict[str, Any]] = []
    for tbl in base_tables:
        entry: dict[str, Any] = {
            "name": stg_name_map[tbl.full_name],
            "description": (
                tbl.business_description
                or tbl.comment
                or f"Clean renamed staging view for {tbl.full_name}."
            ),
        }
        models.append(entry)
    return yaml.safe_dump({"version": 2, "models": models}, sort_keys=False, width=100)


# =============================================================================
# 3. Incremental Silver Layer (Legacy Dates, OT Quality Filter, Dedup, Data Tests)
# =============================================================================


def _compute_silver_derived_legacy_cols(
    tbl: TableInfo,
    col_map: dict[str, str],
) -> list[tuple[str, str, ColumnInfo]]:
    """Return [(output_alias, jinja_sql_expr, source_col)] for legacy ERP date/time columns."""
    emitted: set[str] = set(col_map.values())
    derived: list[tuple[str, str, ColumnInfo]] = []

    for col in tbl.columns:
        if not (col.profile and col.profile.legacy_date):
            continue
        ld = col.profile.legacy_date
        if ld.encoding == "hhmmss" and ld.paired_column:
            continue

        alias = col_map[col.name]
        arg = _dbt_macro_col_arg(alias)
        is_dec = col.canonical_type in {"decimal", "float"}

        paired_obj = _find_col_ci(tbl, ld.paired_column) if ld.paired_column else None
        paired_alias = _resolve_col_ci(col_map, ld.paired_column) if ld.paired_column else None
        paired_arg = _dbt_macro_col_arg(paired_alias) if paired_alias else None
        paired_dec = bool(paired_obj and paired_obj.canonical_type in {"decimal", "float"})

        base_target = f"{alias}_ts" if paired_arg else f"{alias}_parsed"
        target_col = base_target
        sfx = 2
        while target_col in emitted:
            target_col = f"{base_target}_{sfx}"
            sfx += 1
        emitted.add(target_col)

        if ld.encoding in {"yyyymmdd_int", "yyyymmdd_str"}:
            if paired_arg:
                expr = (
                    f"{{{{ tick_parse_yyyymmdd_ts({arg}, {paired_arg}, "
                    f"date_is_decimal={'true' if is_dec else 'false'}, "
                    f"time_is_decimal={'true' if paired_dec else 'false'}) }}}}"
                )
            else:
                expr = f"{{{{ tick_parse_yyyymmdd({arg}, is_decimal={'true' if is_dec else 'false'}) }}}}"
        elif ld.encoding == "julian_cyyddd":
            base_expr = f"tick_parse_julian_cyyddd({arg}, is_decimal={'true' if is_dec else 'false'})"
            if paired_arg:
                expr = f"{{{{ tick_stitch_date_and_hhmmss({base_expr}, {paired_arg}, time_is_decimal={'true' if paired_dec else 'false'}) }}}}"
            else:
                expr = f"{{{{ {base_expr} }}}}"
        elif ld.encoding == "julian_yyyyddd":
            base_expr = f"tick_parse_julian_yyyyddd({arg}, is_decimal={'true' if is_dec else 'false'})"
            if paired_arg:
                expr = f"{{{{ tick_stitch_date_and_hhmmss({base_expr}, {paired_arg}, time_is_decimal={'true' if paired_dec else 'false'}) }}}}"
            else:
                expr = f"{{{{ {base_expr} }}}}"
        elif ld.encoding == "excel_serial":
            base_expr = f"tick_parse_excel_serial({arg})"
            if paired_arg:
                expr = f"{{{{ tick_stitch_date_and_hhmmss({base_expr}, {paired_arg}, time_is_decimal={'true' if paired_dec else 'false'}) }}}}"
            else:
                expr = f"{{{{ {base_expr} }}}}"
        else:
            # Unpaired hhmmss -> zero-padded 6-char string
            expr = f"{{{{ tick_pad_hhmmss({arg}, is_decimal={'true' if is_dec else 'false'}) }}}}"

        derived.append((target_col, expr, col))

    return derived


def _choose_silver_watermark(
    tbl: TableInfo,
    col_map: dict[str, str],
    allow_date: bool = True,
) -> tuple[str, ColumnInfo, str] | None:
    """Return (staged_alias, col_obj, kind) for the best incremental watermark column.

    allow_date=False is used for append models: their strict `>` filter on a DATE watermark would
    permanently skip rows that arrive later on the same day as the last run.
    """
    allowed_types = {"timestamp", "date", "integer"} if allow_date else {"timestamp", "integer"}
    if tbl.telemetry_profile:
        ts_obj = _find_col_ci(tbl, tbl.telemetry_profile.timestamp_column)
        ts_alias = _resolve_col_ci(col_map, tbl.telemetry_profile.timestamp_column)
        if ts_obj and ts_alias and (allow_date or ts_obj.canonical_type != "date"):
            return ts_alias, ts_obj, "event_timestamp"
    if tbl.recommendations and tbl.recommendations.watermark_candidates:
        for wm in tbl.recommendations.watermark_candidates:
            cobj = _find_col_ci(tbl, wm.column)
            calias = _resolve_col_ci(col_map, wm.column)
            if cobj and calias and cobj.canonical_type in allowed_types:
                return calias, cobj, wm.kind
    return None


def _render_silver_sql(
    tbl: TableInfo,
    stg_model_name: str,
    target_dialect: str,
) -> str:
    col_map = _build_column_alias_map(tbl)
    rec = tbl.recommendations
    strategy = rec.ingestion_strategy if rec else "full_refresh"
    role = rec.entity_role if rec else "unknown"

    raw_pks = tbl.primary_key or (rec.primary_key_candidates[:1] if rec else [])
    pk_aliases = [a for p in raw_pks if (a := _resolve_col_ci(col_map, p))]
    wm_pick = _choose_silver_watermark(tbl, col_map)

    can_incremental_merge = strategy == "incremental_merge" and bool(pk_aliases) and wm_pick is not None
    if not can_incremental_merge:
        # Append uses a strict `>` filter, which is only lossless on timestamp / monotonic integer watermarks
        wm_pick = _choose_silver_watermark(tbl, col_map, allow_date=False)
    can_incremental_append = (
        not can_incremental_merge
        and (strategy == "incremental_append" or tbl.telemetry_profile is not None)
        and wm_pick is not None
    )
    is_incremental = can_incremental_merge or can_incremental_append

    tags = ["silver", role]
    if tbl.telemetry_profile:
        tags.append("ot_telemetry")
    if tbl.hierarchy:
        tags.append("hierarchy")
    if any(_is_direct_pii(c) for c in tbl.columns):
        tags.append("pii")

    # Select clustering keys aligned to target_dialect & resolve against col_map case-insensitively
    raw_cluster_keys: list[str] = []
    if target_dialect == "snowflake":
        if tbl.snowflake_compatibility and tbl.snowflake_compatibility.clustering_keys:
            raw_cluster_keys = list(tbl.snowflake_compatibility.clustering_keys)
        elif tbl.delta_compatibility and tbl.delta_compatibility.liquid_clustering_keys:
            raw_cluster_keys = list(tbl.delta_compatibility.liquid_clustering_keys)
    elif target_dialect == "databricks":
        if tbl.delta_compatibility and tbl.delta_compatibility.liquid_clustering_keys:
            raw_cluster_keys = list(tbl.delta_compatibility.liquid_clustering_keys)
        elif tbl.snowflake_compatibility and tbl.snowflake_compatibility.clustering_keys:
            raw_cluster_keys = list(tbl.snowflake_compatibility.clustering_keys)

    alias_set = set(col_map.values())
    cluster_aliases: list[str] = []
    for ck in raw_cluster_keys:
        resolved = _resolve_col_ci(col_map, ck)
        if not resolved:
            cand = _slug(ck)
            resolved = cand if cand in alias_set else None
        if resolved and resolved not in cluster_aliases:
            cluster_aliases.append(resolved)

    cfg_items: list[str] = []
    if is_incremental:
        cfg_items.append("materialized='incremental'")
        if can_incremental_merge:
            if len(pk_aliases) == 1:
                cfg_items.append(f"unique_key={_dbt_config_col_literal(pk_aliases[0])}")
            else:
                pk_list = ", ".join(_dbt_config_col_literal(p) for p in pk_aliases)
                cfg_items.append(f"unique_key=[{pk_list}]")
            # Resolved at dbt run time so one project works on every target in profiles.yml.example
            cfg_items.append(
                "incremental_strategy=('merge' if target.type in ['databricks', 'snowflake'] else 'delete+insert')"
            )
        else:
            cfg_items.append("incremental_strategy='append'")
        cfg_items.append("on_schema_change='append_new_columns'")
    else:
        cfg_items.append("materialized='table'")

    # Platform-correct clustering config key (liquid_clustered_by on Databricks, cluster_by on Snowflake, omitted on Postgres/DuckDB)
    if cluster_aliases and target_dialect == "databricks":
        cl_list = ", ".join(_dbt_config_col_literal(c) for c in cluster_aliases[:4])
        cfg_items.append(f"liquid_clustered_by=[{cl_list}]")
    elif cluster_aliases and target_dialect == "snowflake":
        cl_list = ", ".join(_dbt_config_col_literal(c) for c in cluster_aliases[:4])
        cfg_items.append(f"cluster_by=[{cl_list}]")

    tag_list = ", ".join(f"'{_jinja_str(t)}'" for t in dict.fromkeys(tags))
    cfg_items.append(f"tags=[{tag_list}]")

    config_block = "{{\n    config(\n        " + ",\n        ".join(cfg_items) + "\n    )\n}}"

    derived_legacy = _compute_silver_derived_legacy_cols(tbl, col_map)

    base_aliases = [col_map[c.name] for c in tbl.columns]
    derived_names = [d[0] for d in derived_legacy]
    all_emitted = set(base_aliases) | set(derived_names)
    audit_col = "_silver_loaded_at"
    if audit_col in all_emitted:
        sfx = 2
        while f"_silver_loaded_at_{sfx}" in all_emitted:
            sfx += 1
        audit_col = f"_silver_loaded_at_{sfx}"

    lines: list[str] = [
        f"-- Auto-generated Silver model for {tbl.full_name}"
        + (f" ({tbl.semantic_name})" if tbl.semantic_name else ""),
        f"-- Role: {role} | Strategy: {strategy} | Materialization: {'incremental' if is_incremental else 'table'}",
        "",
        config_block,
        "",
        "with staged as (",
        f"    select * from {{{{ ref('{_jinja_str(stg_model_name)}') }}}}",
    ]

    # Incremental watermark filter (>= for merge with dedup, strictly > for append to prevent duplicate boundary rows!)
    if is_incremental and wm_pick is not None:
        wm_alias, wm_col_obj, _ = wm_pick
        wm_ref = _dbt_col_ref(wm_alias)
        op = ">=" if can_incremental_merge else ">"
        if wm_col_obj.canonical_type == "integer":
            fallback = "0"
        elif wm_col_obj.canonical_type == "date":
            fallback = "cast('1900-01-01' as date)"
        else:
            fallback = "cast('1900-01-01 00:00:00' as timestamp)"
        lines.extend(
            [
                "    {% if is_incremental() %}",
                f"    where {wm_ref} {op} (select coalesce(max({wm_ref}), {fallback}) from {{{{ this }}}})",
                "    {% endif %}",
            ]
        )

    lines.extend(["),", ""])

    select_exprs: list[str] = []
    if tbl.columns:
        for col in tbl.columns:
            alias = col_map[col.name]
            select_exprs.append(f"        {_dbt_col_ref(alias)}")
        for d_name, d_expr, _ in derived_legacy:
            select_exprs.append(f"        {d_expr} as {_dbt_col_ref(d_name)}")
    else:
        select_exprs.append("        *")
    select_exprs.append(f"        current_timestamp as {audit_col}")

    where_clauses: list[str] = []
    if tbl.telemetry_profile and tbl.telemetry_profile.quality_column:
        raw_qcol = tbl.telemetry_profile.quality_column
        q_alias = _resolve_col_ci(col_map, raw_qcol)
        q_obj = _find_col_ci(tbl, raw_qcol)
        if q_alias and q_obj:
            q_ref = _dbt_col_ref(q_alias)
            if q_obj.canonical_type in {"integer", "decimal", "float"}:
                where_clauses.append(f"{q_ref} >= {{{{ var('tick_opc_good_threshold', 192) }}}}")
            elif q_obj.canonical_type == "boolean":
                where_clauses.append(f"{q_ref} = true")
            else:
                # Mirror manufacturing.py bad-quality detection: bad words, 'false', and numeric OPC codes < 192
                q_arg = _dbt_macro_col_arg(q_alias)
                where_clauses.append(
                    f"upper(trim({{{{ tick_as_string({q_arg}) }}}})) "
                    "not in ('BAD', 'UNCERTAIN', '0', 'FAULT', 'ERROR', 'FALSE')"
                )
                where_clauses.append(
                    f"coalesce({{{{ tick_try_int({q_arg}) }}}}, {{{{ var('tick_opc_good_threshold', 192) }}}}) "
                    f">= {{{{ var('tick_opc_good_threshold', 192) }}}}"
                )

    lines.append("transformed as (")
    lines.append("    select")
    lines.append(",\n".join(select_exprs))
    lines.append("    from staged")
    if where_clauses:
        lines.append("    where " + " and ".join(where_clauses))
    lines.append(")")

    # Deduplication CTE for incremental_merge (NULLS LAST prevents Snowflake/Postgres from keeping NULL-watermark rows!)
    if can_incremental_merge and pk_aliases and wm_pick is not None:
        wm_alias, _, _ = wm_pick
        part_sql = ", ".join(_dbt_col_ref(p) for p in pk_aliases)
        wm_ref = _dbt_col_ref(wm_alias)
        final_cols = [_dbt_col_ref(a) for a in base_aliases] + [_dbt_col_ref(d) for d in derived_names] + [audit_col]
        lines[-1] = "),"
        lines.extend(
            [
                "",
                "deduped as (",
                "    select",
                "        transformed.*,",
                f"        row_number() over (partition by {part_sql} order by {wm_ref} desc nulls last) as _tick_rn",
                "    from transformed",
                ")",
                "",
                "select",
                ",\n".join(f"    {c}" for c in final_cols),
                "from deduped",
                "where _tick_rn = 1",
                "",
            ]
        )
    else:
        lines.extend(["", "select * from transformed", ""])

    return "\n".join(lines)


def render_dbt_silver_models_yml(
    result: DiscoveryResult,
    base_tables: list[TableInfo],
    slv_name_map: dict[str, str],
    target_dialect: str = "auto",
) -> str:
    """Render models/silver/_slv_models.yml with rich dbt data_tests, docs & governance meta."""
    included_by_full = {t.full_name: t for t in base_tables}
    col_maps = {t.full_name: _build_column_alias_map(t) for t in base_tables}

    rel_by_source_col: dict[tuple[str, str], RelationshipInfo] = {}
    for rel in sorted(
        result.relationships,
        key=lambda r: (0 if r.kind == "explicit_fk" else 1, -r.confidence),
    ):
        if rel.kind == "explicit_fk" or rel.confidence >= 0.85:
            rel_by_source_col.setdefault((rel.source_table, rel.source_column.lower()), rel)

    models: list[dict[str, Any]] = []
    for tbl in base_tables:
        slv_name = slv_name_map[tbl.full_name]
        cmap = col_maps[tbl.full_name]
        role = tbl.recommendations.entity_role if tbl.recommendations else "unknown"

        m_entry: dict[str, Any] = {
            "name": slv_name,
            "description": (
                tbl.business_description
                or tbl.comment
                or f"Curated Silver model for {tbl.full_name} (role: {role})."
            ),
            "meta": {
                "source_table": tbl.full_name,
                "entity_role": role,
                **(
                    {"semantic_name": tbl.semantic_name}
                    if tbl.semantic_name
                    else {}
                ),
            },
        }

        # Table-level composite primary key test via dbt_utils (safely quotes reserved column names)
        if len(tbl.primary_key) > 1:
            pk_aliases = [a for p in tbl.primary_key if (a := _resolve_col_ci(cmap, p))]
            if len(pk_aliases) == len(tbl.primary_key):
                combo_cols = [_dbt_col_ref(a) for a in pk_aliases]
                m_entry["data_tests"] = [
                    {
                        "dbt_utils.unique_combination_of_columns": {
                            "combination_of_columns": combo_cols,
                        }
                    }
                ]

        # Only emit accepted_values when the full table was profiled (never on sampled subsets!)
        # Set by the profiler only when every row was read (no TABLESAMPLE, no sample-size / fast-mode cap)
        fully_profiled = tbl.fully_profiled

        col_entries: list[dict[str, Any]] = []
        for col in tbl.columns:
            alias = cmap[col.name]
            c_entry: dict[str, Any] = {"name": alias}
            if _needs_quoting(alias):
                c_entry["quote"] = True
            if col.business_description or col.comment:
                c_entry["description"] = col.business_description or col.comment

            tests: list[Any] = []
            if col.is_primary_key and len(tbl.primary_key) == 1:
                tests.extend(["unique", "not_null"])
            else:
                if not col.nullable and (col.profile is None or col.profile.null_rate == 0.0):
                    tests.append("not_null")
                if col.is_unique:
                    tests.append("unique")

            # Silver-to-Silver relationships test using cross-dialect adapter.quote() if needed
            rel = rel_by_source_col.get((tbl.full_name, col.name.lower()))
            if rel and rel.target_table != tbl.full_name and rel.target_table in included_by_full:
                tgt_slv = slv_name_map[rel.target_table]
                tgt_col_alias = _resolve_col_ci(col_maps[rel.target_table], rel.target_column)
                if tgt_col_alias:
                    rel_field = _dbt_col_ref(tgt_col_alias)
                    tests.append(
                        {
                            "relationships": _relationship_test_args(
                                f"ref('{_jinja_str(tgt_slv)}')", rel_field, rel
                            )
                        }
                    )

            # Safe low-cardinality accepted_values test (complete domain, non-sampled, strictly PII/gov-free!)
            if (
                fully_profiled
                and col.profile
                and not col.profile.profile_error
                and col.canonical_type == "string"
                and col.profile.cardinality_class == "low"
                and 2 <= (col.profile.distinct_count or 0) <= 10
                and col.profile.null_rate < 0.05
                and len(col.profile.top_values) >= (col.profile.distinct_count or 0)
                and not col.profile.pii_findings
                and not col.profile.governance_findings
            ):
                safe_vals = [
                    str(v.value)
                    for v in col.profile.top_values[: col.profile.distinct_count]
                    if str(v.value) and "[REDACTED]" not in str(v.value)
                ]
                if len(safe_vals) == col.profile.distinct_count:
                    tests.append({"accepted_values": {"values": safe_vals}})

            if tests:
                c_entry["data_tests"] = tests

            meta: dict[str, Any] = {}
            if col.semantic_name:
                meta["semantic_name"] = col.semantic_name
            if col.profile and col.profile.pii_findings:
                meta["pii"] = True
                meta["pii_categories"] = [f.category for f in col.profile.pii_findings]
            if col.profile and col.profile.governance_findings:
                meta["governance_policies"] = [
                    f"{g.uc_policy}:{g.uc_tag_value}" for g in col.profile.governance_findings
                ]
            if meta:
                c_entry["meta"] = meta

            col_entries.append(c_entry)

        for d_name, _, src_col in _compute_silver_derived_legacy_cols(tbl, cmap):
            col_entries.append(
                {
                    "name": d_name,
                    "description": f"Parsed legacy date/time column derived from {src_col.name}.",
                }
            )

        m_entry["columns"] = col_entries
        models.append(m_entry)

    return yaml.safe_dump({"version": 2, "models": models}, sort_keys=False, width=100)


# =============================================================================
# 4. Gold Layer: Recursive BOM/Hierarchy CTEs, OT Hourly Rollups, Enriched Fact Marts
# =============================================================================


def _render_gold_hierarchy_sql(
    tbl: TableInfo,
    slv_model_name: str,
) -> str:
    """Render a cross-platform Gold recursive CTE hierarchy/BOM explosion dbt model."""
    assert tbl.hierarchy is not None
    col_map = _build_column_alias_map(tbl)
    parent_alias = _resolve_col_ci(col_map, tbl.hierarchy.parent_column) or _slug(tbl.hierarchy.parent_column)
    child_alias = _resolve_col_ci(col_map, tbl.hierarchy.child_column) or _slug(tbl.hierarchy.child_column)
    parent_ref = _dbt_col_ref(parent_alias)
    child_ref = _dbt_col_ref(child_alias)

    # Safe Jinja expression args (never nest '{{' inside '{{' when parent/child is a reserved word!)
    e_parent_arg = _dbt_macro_col_arg(parent_alias, table_alias="e")
    e_child_arg = _dbt_macro_col_arg(child_alias, table_alias="e")

    plant_obj = _find_plant_column(tbl)
    qty_obj = _find_quantity_column(tbl)
    plant_alias = col_map[plant_obj.name] if plant_obj else None
    qty_alias = col_map[qty_obj.name] if qty_obj else None
    plant_ref = _dbt_col_ref(plant_alias) if plant_alias else None

    cte_cols = (
        ([plant_alias] if plant_alias else [])
        + ["root_node_id", "parent_node_id", "child_node_id"]
        + (["edge_qty", "extended_qty"] if qty_alias else [])
        + ["depth", "path_nodes"]
    )
    cte_col_sql = ", ".join(_dbt_col_ref(c) for c in cte_cols)

    plant_e = f"        e.{plant_ref},\n" if plant_ref else ""
    plant_r = f"        r.{plant_ref},\n" if plant_ref else ""
    plant_anti = f" and c.{plant_ref} is not distinct from e.{plant_ref}" if plant_ref else ""
    plant_rec = f" and e.{plant_ref} is not distinct from r.{plant_ref}" if plant_ref else ""
    plant_out = f"    {plant_ref},\n" if plant_ref else ""

    if qty_alias:
        e_qty_arg = _dbt_macro_col_arg(qty_alias, table_alias="e")
        mult_qty_arg = f"'r.extended_qty * ' ~ {e_qty_arg}"
        qty_root = (
            f"        {{{{ tick_as_double({e_qty_arg}) }}}} as edge_qty,\n"
            f"        {{{{ tick_as_double({e_qty_arg}) }}}} as extended_qty,\n"
        )
        qty_rec = (
            f"        {{{{ tick_as_double({e_qty_arg}) }}}} as edge_qty,\n"
            f"        {{{{ tick_as_double({mult_qty_arg}) }}}} as extended_qty,\n"
        )
        qty_out = "    edge_qty,\n    extended_qty,\n"
    else:
        qty_root = qty_rec = qty_out = ""

    e_parent = f"e.{parent_ref}"
    e_child = f"e.{child_ref}"

    lines = [
        f"-- Auto-generated Gold recursive {tbl.hierarchy.pattern} explosion model for {tbl.full_name}",
        f"-- Hierarchy: {tbl.hierarchy.parent_column} -> {tbl.hierarchy.child_column}",
        "",
        f"{{{{ config(materialized='table', tags=['gold', 'hierarchy', '{_jinja_str(tbl.hierarchy.pattern)}']) }}}}",
        "",
        f"with recursive hierarchy_edges ({cte_col_sql}) as (",
        "    select",
        f"{plant_e}        coalesce({e_parent}, {e_child}) as root_node_id,",
        f"        {e_parent} as parent_node_id,",
        f"        {e_child} as child_node_id,",
        f"{qty_root}        1 as depth,",
        f"        case when {e_parent} is null then {{{{ tick_array_1({e_child_arg}) }}}} else {{{{ tick_array_2({e_parent_arg}, {e_child_arg}) }}}} end as path_nodes",
        f"    from {{{{ ref('{_jinja_str(slv_model_name)}') }}}} as e",
        f"    where {e_child} is not null",
        f"        and ({e_parent} is null or not exists (",
        f"            select 1 from {{{{ ref('{_jinja_str(slv_model_name)}') }}}} as c",
        f"            where c.{child_ref} = {e_parent}{plant_anti}",
        "        ))",
        "    union all",
        "    select",
        f"{plant_r}        r.root_node_id,",
        f"        {e_parent} as parent_node_id,",
        f"        {e_child} as child_node_id,",
        f"{qty_rec}        r.depth + 1 as depth,",
        f"        {{{{ tick_array_append('r.path_nodes', {e_child_arg}) }}}} as path_nodes",
        "    from hierarchy_edges as r",
        f"    join {{{{ ref('{_jinja_str(slv_model_name)}') }}}} as e",
        f"        on {e_parent} = r.child_node_id{plant_rec}",
        f"    where {e_parent} is not null",
        f"        and {e_child} is not null",
        "        and r.depth < {{ var('tick_bom_max_depth', 20) }}",
        f"        and not {{{{ tick_array_contains('r.path_nodes', {e_child_arg}) }}}}",
        ")",
        "select",
        f"{plant_out}    root_node_id,",
        "    parent_node_id,",
        "    child_node_id,",
        f"{qty_out}    depth,",
        "    {{ tick_array_join('path_nodes', ' -> ') }} as hierarchy_path,",
        "    current_timestamp as _gold_refreshed_at",
        "from hierarchy_edges",
        "",
    ]
    return "\n".join(lines)


def _render_gold_telemetry_rollup_sql(
    tbl: TableInfo,
    slv_model_name: str,
) -> str:
    """Render a Gold hourly/daily OT telemetry aggregation model from a Silver OT table."""
    assert tbl.telemetry_profile is not None
    tp = tbl.telemetry_profile
    col_map = _build_column_alias_map(tbl)
    ts_alias = _resolve_col_ci(col_map, tp.timestamp_column) or _slug(tp.timestamp_column)
    ts_obj = _find_col_ci(tbl, tp.timestamp_column)
    is_ts = ts_obj is None or ts_obj.canonical_type == "timestamp"
    trunc_unit = "hour" if is_ts else "day"
    bucket_col = "reading_hour" if is_ts else "reading_day"
    ts_ref = _dbt_col_ref(ts_alias)

    plant_obj = _find_plant_column(tbl)
    plant_alias = col_map[plant_obj.name] if plant_obj else None
    tag_alias = _resolve_col_ci(col_map, tp.tag_column) if tp.tag_column else None

    group_cols: list[str] = [f"date_trunc('{trunc_unit}', {ts_ref}) as {bucket_col}"]
    group_indices = ["1"]
    if plant_alias:
        group_cols.append(_dbt_col_ref(plant_alias))
        group_indices.append(str(len(group_cols)))
    if tag_alias and tag_alias != plant_alias:
        group_cols.append(_dbt_col_ref(tag_alias))
        group_indices.append(str(len(group_cols)))

    agg_cols: list[str] = ["count(*) as reading_count"]
    for vraw in tp.value_columns[:4]:
        valias = _resolve_col_ci(col_map, vraw)
        if not valias:
            continue
        vref = _dbt_col_ref(valias)
        agg_cols.append(f"avg({vref}) as avg_{valias}")
        agg_cols.append(f"min({vref}) as min_{valias}")
        agg_cols.append(f"max({vref}) as max_{valias}")

    all_selects = group_cols + agg_cols
    lines = [
        f"-- Auto-generated Gold OT telemetry {trunc_unit}ly rollup for {tbl.full_name} ({tp.pattern})",
        "",
        "{{ config(materialized='table', tags=['gold', 'ot_telemetry']) }}",
        "",
        "select",
        ",\n".join(f"    {s}" for s in all_selects),
        f"from {{{{ ref('{_jinja_str(slv_model_name)}') }}}}",
        f"where {ts_ref} is not null",
        f"group by {', '.join(group_indices)}",
        "",
    ]
    return "\n".join(lines)


def _collect_safe_fact_joins(
    tbl: TableInfo,
    tables_by_full: dict[str, TableInfo],
    verified_rels: list[RelationshipInfo],
    col_maps: dict[str, dict[str, str]],
) -> list[tuple[str, TableInfo, list[tuple[str, str]]]]:
    """Return [(join_alias, target_tbl, [(src_alias, tgt_alias), ...])] with strict target uniqueness (no fan-out)."""
    joins: list[tuple[str, TableInfo, list[tuple[str, str]]]] = []
    seen_targets: set[str] = set()
    seen_aliases: set[str] = {"f"}
    src_cmap = col_maps[tbl.full_name]

    def _alloc_alias(tgt: TableInfo) -> str:
        base = f"d_{_slug(tgt.semantic_name or tgt.name)}"
        cand = base
        sfx = 2
        while cand in seen_aliases:
            cand = f"{base}_{sfx}"
            sfx += 1
        seen_aliases.add(cand)
        return cand

    # 1. Explicit FKs (supports composite FKs cleanly!)
    for fk in tbl.foreign_keys:
        if len(joins) >= 5:
            break
        if not fk.constrained_columns or len(fk.constrained_columns) != len(fk.referred_columns):
            continue
        tgt = _resolve_referred_table(tbl, fk.referred_schema, fk.referred_table, tables_by_full)
        if tgt is None or tgt.full_name == tbl.full_name or tgt.full_name in seen_targets:
            continue
        if not _is_unique_column_set(tgt, fk.referred_columns):
            continue
        tgt_cmap = col_maps[tgt.full_name]
        pairs: list[tuple[str, str]] = []
        ok = True
        for sc, tc in zip(fk.constrained_columns, fk.referred_columns):
            sa = _resolve_col_ci(src_cmap, sc)
            ta = _resolve_col_ci(tgt_cmap, tc)
            if not sa or not ta:
                ok = False
                break
            pairs.append((sa, ta))
        if ok:
            seen_targets.add(tgt.full_name)
            joins.append((_alloc_alias(tgt), tgt, pairs))

    # 2. Single-col verified relationships onto unique targets
    for rel in verified_rels:
        if len(joins) >= 5:
            break
        if rel.source_table != tbl.full_name or rel.target_table in seen_targets:
            continue
        tgt = tables_by_full.get(rel.target_table)
        if tgt is None or not _is_unique_single_key(tgt, rel.target_column):
            continue
        sa = _resolve_col_ci(src_cmap, rel.source_column)
        ta = _resolve_col_ci(col_maps[tgt.full_name], rel.target_column)
        if sa and ta:
            seen_targets.add(tgt.full_name)
            joins.append((_alloc_alias(tgt), tgt, [(sa, ta)]))

    return joins


def _render_gold_fact_mart_sql(
    tbl: TableInfo,
    slv_model_name: str,
    slv_name_map: dict[str, str],
    joins: list[tuple[str, TableInfo, list[tuple[str, str]]]],
    col_maps: dict[str, dict[str, str]],
) -> tuple[str, list[str]] | None:
    """Render an enriched Gold fact mart joining verified non-PII dimension attributes (None if no safe cols)."""
    src_cmap = col_maps[tbl.full_name]
    select_lines: list[str] = []
    emitted_cols: list[str] = []
    seen_out: set[str] = set()

    for col in tbl.columns:
        if col.canonical_type == "binary":
            continue
        if (_is_direct_pii(col) or _is_itar_or_ip(col)) and not col.is_primary_key:
            continue
        alias = src_cmap[col.name]
        select_lines.append(f"    f.{_dbt_col_ref(alias)}")
        emitted_cols.append(alias)
        seen_out.add(alias)

    for d_name, _, src_col in _compute_silver_derived_legacy_cols(tbl, src_cmap):
        # A parsed date derived from a PII/ITAR column (e.g. birth_dt -> birth_dt_parsed) is just as sensitive
        if (_is_direct_pii(src_col) or _is_itar_or_ip(src_col)) and not src_col.is_primary_key:
            continue
        if d_name not in seen_out:
            select_lines.append(f"    f.{_dbt_col_ref(d_name)}")
            emitted_cols.append(d_name)
            seen_out.add(d_name)

    join_clauses: list[str] = []
    for j_alias, tgt_tbl, key_pairs in joins:
        tgt_slv = slv_name_map[tgt_tbl.full_name]
        tgt_cmap = col_maps[tgt_tbl.full_name]
        on_cond = " and ".join(
            f"f.{_dbt_col_ref(sa)} = {j_alias}.{_dbt_col_ref(ta)}"
            for sa, ta in key_pairs
        )
        join_clauses.append(
            f"left join {{{{ ref('{_jinja_str(tgt_slv)}') }}}} as {j_alias}\n    on {on_cond}"
        )

        added = 0
        dim_prefix = _slug(tgt_tbl.semantic_name or tgt_tbl.name)
        for dcol in tgt_tbl.columns:
            if added >= 4:
                break
            if dcol.canonical_type not in {"string", "boolean"}:
                continue
            if dcol.is_primary_key or dcol.is_foreign_key:
                continue
            if _is_direct_pii(dcol) or _is_itar_or_ip(dcol):
                continue
            d_alias = tgt_cmap[dcol.name]
            base_out = f"{dim_prefix}_{d_alias}"
            out_name = base_out
            sfx = 2
            while out_name in seen_out:
                out_name = f"{base_out}_{sfx}"
                sfx += 1
            seen_out.add(out_name)
            select_lines.append(f"    {j_alias}.{_dbt_col_ref(d_alias)} as {_dbt_col_ref(out_name)}")
            emitted_cols.append(out_name)
            added += 1

    # Never fall back to `f.*` which would re-expose stripped PII/ITAR columns
    if not select_lines:
        return None

    lines = [
        f"-- Auto-generated Gold enriched fact mart for {tbl.full_name}",
        "",
        "{{ config(materialized='table', tags=['gold', 'mart', 'fact']) }}",
        "",
        "select",
        ",\n".join(select_lines),
        f"from {{{{ ref('{_jinja_str(slv_model_name)}') }}}} as f",
        *join_clauses,
        "",
    ]
    return "\n".join(lines), emitted_cols


def render_dbt_gold_models_yml(gold_meta: list[dict[str, Any]]) -> str:
    """Render models/gold/_gold_models.yml with descriptions and data_tests."""
    return yaml.safe_dump({"version": 2, "models": gold_meta}, sort_keys=False, width=100)


def _render_dbt_readme(
    result: DiscoveryResult,
    project_name: str,
    stg_count: int,
    slv_count: int,
    gold_count: int,
    target_dialect: str,
) -> str:
    return "\n".join(
        [
            f"# dbt Project: `{project_name}`",
            "",
            f"Auto-generated by `tick` from `{result.overview.dialect}` (`{result.overview.database_name}`).",
            "",
            "## Layers Generated",
            "",
            f"- **Staging (`models/staging/`)**: `{stg_count}` clean renaming views + `sources.yml` (freshness, quoting, PII meta)",
            f"- **Silver (`models/silver/`)**: `{slv_count}` curated models (incremental merge/append, legacy ERP date parsing, OT sensor quality filtering, deduplication, and `schema.yml` data tests)",
            f"- **Gold (`models/gold/`)**: `{gold_count}` analytics models (recursive BOM/hierarchy explosions, OT hourly rollups, and star-schema enriched fact marts)",
            "- **Cross-Platform Macros (`macros/tick_platform_macros.sql`)**: Portable SQL across Databricks, Snowflake, DuckDB & PostgreSQL",
            "",
            "## Quick Start",
            "",
            "```bash",
            "# 1. Configure credentials via environment variables",
            "cp profiles.yml.example ~/.dbt/profiles.yml",
            "",
            "# 2. Install dbt_utils package",
            "dbt deps",
            "",
            f"# 3. Run & test all models (default target: {target_dialect})",
            "dbt build",
            "",
            "# Or test locally with DuckDB:",
            "# dbt build --target dev_duckdb",
            "```",
            "",
        ]
    )


# =============================================================================
# 5. Top-Level dbt Project Exporter
# =============================================================================


def export_dbt_project(
    result: DiscoveryResult,
    output_dir: str | Path,
    source_prefix: str | None = None,
    generate_staging: bool = True,
    generate_silver: bool = True,
    generate_gold: bool = True,
    target_dialect: str = "auto",
) -> list[Path]:
    """Write a complete, runnable dbt Core / dbt Cloud project to output_dir."""
    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    dialect = _resolve_target_dialect(result, target_dialect)
    proj_name = f"tick_{_slug(source_prefix or result.overview.database_name)}"

    # 1. Root project manifests & cross-platform macros
    proj_yml = root / "dbt_project.yml"
    proj_yml.write_text(
        render_dbt_project_yml(result, project_name=source_prefix, target_dialect=dialect),
        encoding="utf-8",
    )
    written.append(proj_yml)

    prof_yml = root / "profiles.yml.example"
    prof_yml.write_text(
        render_dbt_profiles_yml(result, project_name=source_prefix, target_dialect=dialect),
        encoding="utf-8",
    )
    written.append(prof_yml)

    pkg_yml = root / "packages.yml"
    pkg_yml.write_text(render_dbt_packages_yml(result), encoding="utf-8")
    written.append(pkg_yml)

    macros_dir = root / "macros"
    macros_dir.mkdir(parents=True, exist_ok=True)
    macros_path = macros_dir / "tick_platform_macros.sql"
    macros_path.write_text(render_dbt_macros_sql(), encoding="utf-8")
    written.append(macros_path)

    # 2. Models directory layout
    models_dir = root / "models"
    staging_dir = models_dir / "staging"
    staging_dir.mkdir(parents=True, exist_ok=True)

    sources_path = staging_dir / "sources.yml"
    sources_path.write_text(
        render_dbt_sources_yaml(result, source_prefix=source_prefix, target_dialect=dialect),
        encoding="utf-8",
    )
    written.append(sources_path)

    base_tables = [t for t in result.tables if t.table_type == "table"]
    prefix = _slug(source_prefix or result.overview.database_name)
    source_name_map = _build_schema_source_names([t.schema_name for t in base_tables], prefix)
    distinct_schemas = {t.schema_name for t in base_tables}
    tables_by_full = {t.full_name: t for t in base_tables}
    col_maps = {t.full_name: _build_column_alias_map(t) for t in base_tables}

    # Global model-name registry (dbt requires unique model filenames across ALL model subdirectories)
    seen_all_models: set[str] = set()

    def _alloc_model(base: str) -> str:
        cand = base
        sfx = 2
        while cand in seen_all_models:
            cand = f"{base}_{sfx}"
            sfx += 1
        seen_all_models.add(cand)
        return cand

    stg_name_map: dict[str, str] = {}
    slv_name_map: dict[str, str] = {}

    # 3. Staging SQL models
    if generate_staging and base_tables:
        for tbl in base_tables:
            source_name = source_name_map[tbl.schema_name]
            model_stem = _alloc_model(f"stg_{_slug(tbl.schema_name)}__{_slug(tbl.name)}")
            stg_name_map[tbl.full_name] = model_stem
            sql_path = staging_dir / f"{model_stem}.sql"
            sql_path.write_text(_render_staging_sql(source_name, tbl), encoding="utf-8")
            written.append(sql_path)

        stg_yml_path = staging_dir / "_stg_models.yml"
        stg_yml_path.write_text(_render_staging_models_yml(base_tables, stg_name_map), encoding="utf-8")
        written.append(stg_yml_path)

    # 4. Silver SQL models + _slv_models.yml
    if generate_silver and generate_staging and base_tables:
        silver_dir = models_dir / "silver"
        silver_dir.mkdir(parents=True, exist_ok=True)
        for tbl in base_tables:
            raw_base = tbl.semantic_name or tbl.name
            if len(distinct_schemas) > 1 and not tbl.semantic_name:
                slv_base = f"slv_{_slug(tbl.schema_name)}_{_slug(raw_base)}"
            else:
                slv_base = f"slv_{_slug(raw_base)}"
            slv_stem = _alloc_model(slv_base)
            slv_name_map[tbl.full_name] = slv_stem

        for tbl in base_tables:
            slv_stem = slv_name_map[tbl.full_name]
            sql_path = silver_dir / f"{slv_stem}.sql"
            sql_path.write_text(
                _render_silver_sql(tbl, stg_name_map[tbl.full_name], target_dialect=dialect),
                encoding="utf-8",
            )
            written.append(sql_path)

        slv_yml_path = silver_dir / "_slv_models.yml"
        slv_yml_path.write_text(
            render_dbt_silver_models_yml(result, base_tables, slv_name_map, target_dialect=dialect),
            encoding="utf-8",
        )
        written.append(slv_yml_path)

    # 5. Gold SQL models (hierarchies, OT hourly rollups, star-schema enriched fact marts)
    gold_meta: list[dict[str, Any]] = []
    if generate_gold and generate_silver and generate_staging and base_tables:
        gold_dir = models_dir / "gold"
        verified_rels = [
            r
            for r in result.relationships
            if (r.kind == "explicit_fk" or r.confidence >= 0.75)
            and r.source_table != r.target_table
            and r.source_table in tables_by_full
            and r.target_table in tables_by_full
        ]

        # 5a. Recursive BOM / Hierarchy Explosion models
        for htbl in get_hierarchy_tables(result):
            if htbl.full_name not in slv_name_map or htbl.row_count == 0:
                continue
            assert htbl.hierarchy is not None
            gold_dir.mkdir(parents=True, exist_ok=True)
            base_slug = slv_name_map[htbl.full_name].removeprefix("slv_")
            g_stem = _alloc_model(f"gold_{base_slug}_exploded")
            g_path = gold_dir / f"{g_stem}.sql"
            g_path.write_text(_render_gold_hierarchy_sql(htbl, slv_name_map[htbl.full_name]), encoding="utf-8")
            written.append(g_path)
            g_cols: list[dict[str, Any]] = [
                {"name": "root_node_id", "data_tests": ["not_null"]},
                {"name": "child_node_id", "data_tests": ["not_null"]},
                {"name": "depth", "data_tests": ["not_null"]},
                {"name": "hierarchy_path", "data_tests": ["not_null"]},
            ]
            if _find_quantity_column(htbl) is not None:
                g_cols.append({"name": "extended_qty", "description": "Cumulative rolled-up quantity from root node."})
            gold_meta.append(
                {
                    "name": g_stem,
                    "description": f"Pre-exploded recursive {htbl.hierarchy.pattern} tree for {htbl.full_name}.",
                    "columns": g_cols,
                }
            )

        # 5b. OT Telemetry Hourly/Daily Rollup models
        for ot_tbl in base_tables:
            if ot_tbl.telemetry_profile is None or ot_tbl.row_count == 0:
                continue
            gold_dir.mkdir(parents=True, exist_ok=True)
            base_slug = slv_name_map[ot_tbl.full_name].removeprefix("slv_")
            ts_obj = _find_col_ci(ot_tbl, ot_tbl.telemetry_profile.timestamp_column)
            is_ts = ts_obj is None or ts_obj.canonical_type == "timestamp"
            gran = "hourly" if is_ts else "daily"
            bucket_col = "reading_hour" if is_ts else "reading_day"
            g_stem = _alloc_model(f"gold_{base_slug}_{gran}")
            g_path = gold_dir / f"{g_stem}.sql"
            g_path.write_text(_render_gold_telemetry_rollup_sql(ot_tbl, slv_name_map[ot_tbl.full_name]), encoding="utf-8")
            written.append(g_path)
            gold_meta.append(
                {
                    "name": g_stem,
                    "description": f"Gold {gran} OT telemetry rollup ({ot_tbl.telemetry_profile.pattern}) for {ot_tbl.full_name}.",
                    "columns": [
                        {"name": bucket_col, "data_tests": ["not_null"]},
                        {"name": "reading_count", "data_tests": ["not_null"]},
                    ],
                }
            )

        # 5c. Star-Schema Enriched Fact Marts (for non-empty tables with verified safe many-to-one joins)
        for tbl in base_tables:
            if tbl.telemetry_profile is not None or tbl.hierarchy is not None or tbl.row_count == 0:
                continue
            joins = _collect_safe_fact_joins(tbl, tables_by_full, verified_rels, col_maps)
            if not joins:
                continue
            rendered = _render_gold_fact_mart_sql(
                tbl,
                slv_name_map[tbl.full_name],
                slv_name_map,
                joins,
                col_maps,
            )
            if rendered is None:
                continue
            f_sql, emitted_cols = rendered
            gold_dir.mkdir(parents=True, exist_ok=True)
            base_slug = slv_name_map[tbl.full_name].removeprefix("slv_")
            f_stem = _alloc_model(f"fct_{base_slug}")
            f_path = gold_dir / f"{f_stem}.sql"
            f_path.write_text(f_sql, encoding="utf-8")
            written.append(f_path)

            f_cols: list[dict[str, Any]] = []
            if len(tbl.primary_key) == 1:
                pk_a = _resolve_col_ci(col_maps[tbl.full_name], tbl.primary_key[0])
                if pk_a and pk_a in emitted_cols:
                    pk_entry: dict[str, Any] = {"name": pk_a, "data_tests": ["unique", "not_null"]}
                    if _needs_quoting(pk_a):
                        pk_entry["quote"] = True
                    f_cols.append(pk_entry)
            gold_meta.append(
                {
                    "name": f_stem,
                    "description": f"Gold enriched fact mart for {tbl.full_name} joined with {len(joins)} dimension table(s).",
                    **({"columns": f_cols} if f_cols else {}),
                }
            )

        if gold_meta:
            gold_yml_path = gold_dir / "_gold_models.yml"
            gold_yml_path.write_text(render_dbt_gold_models_yml(gold_meta), encoding="utf-8")
            written.append(gold_yml_path)

    # 6. dbt project README.md
    readme_path = root / "README.md"
    readme_path.write_text(
        _render_dbt_readme(
            result,
            project_name=proj_name,
            stg_count=len(stg_name_map),
            slv_count=len(slv_name_map),
            gold_count=len(gold_meta),
            target_dialect=dialect,
        ),
        encoding="utf-8",
    )
    written.append(readme_path)

    return written
