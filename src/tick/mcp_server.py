"""Zero-dependency Model Context Protocol (MCP) stdio server for tick.

Exposes tick discovery snapshots and safe live database/file-lake discovery over
standard MCP JSON-RPC 2.0 stdio transport so AI coding and analytics agents can
inspect schemas, PII/governance tags, lineage, verified join paths, ERP glossaries,
diffs, multi-plant harmonization, and generated Databricks/Snowflake/dbt code
without unrestricted raw database access.
"""

from __future__ import annotations

import fnmatch
import json
import re
import sys
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, TextIO
from urllib.parse import quote, unquote, urlparse

from tick import __version__
from tick.dialects import sanitize_url
from tick.diff import diff_snapshots, load_snapshot
from tick.engine import discover_database
from tick.exporters import (
    render_cortex_analyst_yaml,
    render_databricks_autoloader_sql,
    render_databricks_genie_context_md,
    render_databricks_gold_hierarchies_sql,
    render_databricks_metric_views_sql,
    render_databricks_sizing_md,
    render_dbt_macros_sql,
    render_dbt_profiles_yml,
    render_dbt_project_yml,
    render_dbt_sources_yaml,
    render_dqx_yaml,
    render_lakeflow_pipeline_py,
    render_markdown_report,
    render_odcs_yaml,
    render_snowflake_ddl,
    render_snowflake_dmf_sql,
    render_snowflake_dynamic_tables_sql,
    render_snowflake_file_ingest_sql,
    render_snowflake_gold_hierarchies_sql,
    render_snowflake_sizing_md,
    render_unity_catalog_ddl,
)
from tick.harmonize import harmonize_snapshots
from tick.models import (
    ColumnInfo,
    DiscoveryConfig,
    DiscoveryResult,
    RelationshipInfo,
    TableInfo,
    ValueFrequency,
)
from tick.pii import redact_value

SUPPORTED_PROTOCOL_VERSIONS = (
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
)
LATEST_PROTOCOL_VERSION = SUPPORTED_PROTOCOL_VERSIONS[0]

_SENSITIVE_GOV_CATEGORIES = frozenset({"ip_or_export_controlled", "commercial_sensitive"})

_SERVER_INSTRUCTIONS = (
    "You are connected to the tick database & data-lake discovery MCP server. "
    "Use `list_sources` first to see loaded snapshots or databases. "
    "Use `get_overview` and `list_tables` before `describe_table` to stay token-efficient on large ERP schemas. "
    "Use `get_relationships` (with `from_table` and `to_table`) to find verified join paths before writing SQL, "
    "and always check `get_governance_report` / PII & governance annotations before exposing columns downstream."
)


class McpToolError(Exception):
    """Expected user/agent-recoverable error returned with isError=true."""


class JsonRpcError(Exception):
    """Protocol-level JSON-RPC 2.0 error."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data


def redact_result_for_llm(result: DiscoveryResult) -> DiscoveryResult:
    """Return a deep copy of DiscoveryResult with PII, ITAR, and commercial values redacted.

    Also clears numeric distribution stats (mean/stddev/quantiles) and timestamps on sensitive
    columns so raw pricing or DOB data cannot leak indirectly. Preserves `plant_isolation_key`
    sample values (e.g. plant codes) so agents can still write accurate plant-scoped filters.
    """
    cloned = result.model_copy(deep=True)
    for tbl in cloned.tables:
        sensitive_cols: set[str] = set()
        for col in tbl.columns:
            prof = col.profile
            if prof is None:
                continue
            is_sensitive = False
            if prof.pii_findings:
                is_sensitive = True
                prof.sample_values = [redact_value(v, prof.pii_findings) for v in prof.sample_values]
                prof.top_values = [
                    ValueFrequency(
                        value=redact_value(vf.value, prof.pii_findings),
                        count=vf.count,
                        rate=vf.rate,
                    )
                    for vf in prof.top_values
                ]
                if prof.min_value is not None:
                    prof.min_value = redact_value(prof.min_value, prof.pii_findings)
                if prof.max_value is not None:
                    prof.max_value = redact_value(prof.max_value, prof.pii_findings)
            else:
                sens_gov = [g for g in prof.governance_findings if g.category in _SENSITIVE_GOV_CATEGORIES]
                if sens_gov:
                    is_sensitive = True
                    tag = f"[REDACTED:{sens_gov[0].category}]"
                    prof.sample_values = [tag for _ in prof.sample_values]
                    prof.top_values = [
                        ValueFrequency(value=tag, count=vf.count, rate=vf.rate)
                        for vf in prof.top_values
                    ]
                    if prof.min_value is not None:
                        prof.min_value = tag
                    if prof.max_value is not None:
                        prof.max_value = tag

            if is_sensitive:
                sensitive_cols.add(col.name.lower())
                prof.mean = None
                prof.stddev = None
                prof.p25 = None
                prof.p50 = None
                prof.p75 = None
                prof.freshness_max_timestamp = None

        if sensitive_cols and tbl.recommendations:
            for wm in tbl.recommendations.watermark_candidates:
                if wm.column.lower() in sensitive_cols and wm.max_value is not None:
                    wm.max_value = "[REDACTED]"
    return cloned


def parse_named_arg(spec: str) -> tuple[str | None, str]:
    """Parse optional `name=value` CLI syntax without breaking URLs or Windows drive letters."""
    if "=" in spec:
        prefix, rest = spec.split("=", 1)
        if (
            prefix
            and rest
            and "://" not in prefix
            and "/" not in prefix
            and "\\" not in prefix
            and ":" not in prefix
        ):
            return prefix.strip(), rest.strip()
    return None, spec.strip()


def derive_source_name(path_or_result: Path | DiscoveryResult, existing: set[str]) -> str:
    """Derive a clean, unique source name from a snapshot path or DiscoveryResult."""
    if isinstance(path_or_result, Path):
        if path_or_result.stem.lower() == "snapshot":
            base = path_or_result.resolve().parent.name or "snapshot"
        else:
            base = path_or_result.stem
    else:
        base = path_or_result.overview.database_name or "source"
    cleaned = "".join(ch if (ch.isalnum() or ch in {"_", "-"}) else "_" for ch in base.strip()).strip("_")
    cleaned = cleaned or "source"
    cand = cleaned
    idx = 2
    while cand in existing:
        cand = f"{cleaned}_{idx}"
        idx += 1
    return cand


_URL_PASS_RE = re.compile(r"(://[^:/@\s]+):([^@\s]+)@")
_KV_SECRET_RE = re.compile(r"(?i)\b(pwd|password|access_token|token|secret)\s*=\s*([^;\s,'\")]+)")


def sanitize_error_text(exc: Exception, raw_secret: str | None = None) -> str:
    """Format an exception message while scrubbing embedded URL passwords and ODBC/token secrets."""
    msg = f"{type(exc).__name__}: {exc}"
    if raw_secret:
        if raw_secret in msg:
            msg = msg.replace(raw_secret, sanitize_url(raw_secret))
        if "://" in raw_secret:
            try:
                parsed = urlparse(raw_secret)
                if parsed.password:
                    msg = msg.replace(parsed.password, "***")
                    decoded_pw = unquote(parsed.password)
                    if decoded_pw:
                        msg = msg.replace(decoded_pw, "***")
            except ValueError:
                pass
        for m in _KV_SECRET_RE.finditer(raw_secret):
            secret_val = m.group(2)
            if secret_val:
                msg = msg.replace(secret_val, "***")
    msg = _URL_PASS_RE.sub(r"\1:***@", msg)
    msg = _KV_SECRET_RE.sub(r"\1=***", msg)
    return msg


def _parse_str_list(val: Any, field_name: str) -> list[str]:
    if val is None:
        return []
    if not isinstance(val, list) or not all(isinstance(item, str) for item in val):
        raise McpToolError(f"`{field_name}` must be an array of strings.")
    return list(val)


def _compact_table_summary(tbl: TableInfo) -> dict[str, Any]:
    rec = tbl.recommendations
    cdc = tbl.cdc_readiness
    pii_cols = [c.name for c in tbl.columns if c.profile and c.profile.pii_findings]
    gov_cols = [c.name for c in tbl.columns if c.profile and c.profile.governance_findings]
    flags: list[str] = []
    if tbl.table_type == "table" and not tbl.primary_key:
        flags.append("NO_PK")
    if pii_cols:
        flags.append(f"PII:{len(pii_cols)}")
    if gov_cols:
        flags.append(f"GOV:{len(gov_cols)}")
    if tbl.telemetry_profile:
        flags.append("OT_TELEMETRY")
    if tbl.hierarchy:
        flags.append(f"HIERARCHY:{tbl.hierarchy.pattern}")
    if tbl.file_source:
        flags.append(f"FILE:{tbl.file_source.file_format.upper()}")
    if tbl.row_count == 0 and tbl.table_type == "table":
        flags.append("EMPTY")

    return {
        "full_name": tbl.full_name,
        "schema": tbl.schema_name,
        "name": tbl.name,
        "table_type": tbl.table_type,
        "semantic_name": tbl.semantic_name,
        "business_description": tbl.business_description or tbl.comment,
        "entity_role": rec.entity_role if rec else "unknown",
        "ingestion_strategy": rec.ingestion_strategy if rec else None,
        "row_count": tbl.row_count,
        "column_count": len(tbl.columns),
        "primary_key": tbl.primary_key,
        "cdc_status": cdc.status if cdc else None,
        "quality_score": tbl.quality_score,
        "flags": flags,
    }


def _serialize_column(col: ColumnInfo) -> dict[str, Any]:
    data: dict[str, Any] = {
        "name": col.name,
        "raw_type": col.raw_type,
        "canonical_type": col.canonical_type,
        "spark_type": col.spark_type,
        "snowflake_type": col.snowflake_type,
        "nullable": col.nullable,
        "is_primary_key": col.is_primary_key,
        "is_foreign_key": col.is_foreign_key,
        "is_unique": col.is_unique,
    }
    if col.semantic_name:
        data["semantic_name"] = col.semantic_name
    if col.business_description or col.comment:
        data["description"] = col.business_description or col.comment
    if col.profile:
        p = col.profile
        prof_dict: dict[str, Any] = {
            "sample_size": p.sample_size,
            "null_rate": p.null_rate,
            "distinct_count": p.distinct_count,
            "distinct_rate": p.distinct_rate,
            "cardinality_class": p.cardinality_class,
        }
        if p.min_value is not None:
            prof_dict["min_value"] = p.min_value
        if p.max_value is not None:
            prof_dict["max_value"] = p.max_value
        if p.mean is not None:
            prof_dict["mean"] = p.mean
            prof_dict["stddev"] = p.stddev
            prof_dict["p25"] = p.p25
            prof_dict["p50"] = p.p50
            prof_dict["p75"] = p.p75
        if p.freshness_max_timestamp is not None:
            prof_dict["freshness_max_timestamp"] = p.freshness_max_timestamp
            prof_dict["freshness_age_hours"] = p.freshness_age_hours
            prof_dict["is_stale"] = p.is_stale
        if p.top_values:
            prof_dict["top_values"] = [vf.model_dump() for vf in p.top_values]
        if p.sample_values:
            prof_dict["sample_values"] = p.sample_values[:5]
        if p.pii_findings:
            prof_dict["pii_findings"] = [f.model_dump() for f in p.pii_findings]
        if p.governance_findings:
            prof_dict["governance_findings"] = [g.model_dump() for g in p.governance_findings]
        if p.legacy_date:
            prof_dict["legacy_date"] = p.legacy_date.model_dump()
        if p.profile_error:
            prof_dict["profile_error"] = p.profile_error
        data["profile"] = prof_dict
    return data


_CODE_ARTIFACTS: dict[str, tuple[str, Callable[[DiscoveryResult], str]]] = {
    "unity_catalog_ddl": ("Databricks Unity Catalog Delta DDL SQL", lambda r: render_unity_catalog_ddl(r)),
    "lakeflow_pipeline": ("Databricks Lakeflow DLT Python pipeline", lambda r: render_lakeflow_pipeline_py(r)),
    "databricks_sizing": ("Databricks ingestion sizing & CDC guide (Markdown)", lambda r: render_databricks_sizing_md(r)),
    "databricks_gold_hierarchies": ("Databricks recursive Gold BOM/hierarchy SQL", lambda r: render_databricks_gold_hierarchies_sql(r)),
    "databricks_autoloader": ("Databricks Auto Loader / COPY INTO SQL", lambda r: render_databricks_autoloader_sql(r)),
    "databricks_metric_views": ("Databricks Unity Catalog Metric Views SQL", lambda r: render_databricks_metric_views_sql(r)),
    "databricks_genie_context": ("Databricks AI/BI Genie Space context guide (Markdown)", lambda r: render_databricks_genie_context_md(r)),
    "snowflake_ddl": ("Snowflake DDL with tags, row access & masking policies", lambda r: render_snowflake_ddl(r)),
    "snowflake_dynamic_tables": ("Snowflake Dynamic Tables SQL", lambda r: render_snowflake_dynamic_tables_sql(r)),
    "snowflake_dmf": ("Snowflake Data Metric Functions SQL", lambda r: render_snowflake_dmf_sql(r)),
    "snowflake_sizing": ("Snowflake ingestion sizing & warehouse plan (Markdown)", lambda r: render_snowflake_sizing_md(r)),
    "snowflake_gold_hierarchies": ("Snowflake recursive Gold BOM/hierarchy Dynamic Tables SQL", lambda r: render_snowflake_gold_hierarchies_sql(r)),
    "snowflake_file_ingest": ("Snowflake FILE FORMAT, STAGE, COPY INTO & Snowpipe SQL", lambda r: render_snowflake_file_ingest_sql(r)),
    "cortex_analyst": ("Snowflake Cortex Analyst semantic model YAML", lambda r: render_cortex_analyst_yaml(r)),
    "dbt_project_yml": ("dbt_project.yml manifest", lambda r: render_dbt_project_yml(r)),
    "dbt_profiles_yml": ("dbt profiles.yml.example", lambda r: render_dbt_profiles_yml(r)),
    "dbt_sources": ("dbt sources.yml with freshness, metadata & tests", lambda r: render_dbt_sources_yaml(r)),
    "dbt_macros": ("dbt cross-platform tick_platform_macros.sql", lambda _r: render_dbt_macros_sql()),
    "dqx_checks": ("Databricks Labs DQX quality checks YAML", lambda r: render_dqx_yaml(r)),
    "odcs_contract": ("Open Data Contract Standard (ODCS v3.0.0) YAML", lambda r: render_odcs_yaml(r)),
    "markdown_report": ("Full Markdown data dictionary with Mermaid ERD & lineage", lambda r: render_markdown_report(r)),
}


@dataclass
class TickMcpServer:
    """In-process and stdio MCP server exposing tick discovery & governance capabilities."""

    sources: dict[str, DiscoveryResult] = field(default_factory=dict)
    allow_live_discovery: bool = True
    allow_raw_pii: bool = False
    server_name: str = "tick"
    server_version: str = __version__
    _initialized: bool = False

    def register_result(self, name: str, result: DiscoveryResult) -> DiscoveryResult:
        """Register a DiscoveryResult under `name`, applying PII redaction unless allow_raw_pii=True."""
        safe = result if self.allow_raw_pii else redact_result_for_llm(result)
        self.sources[name] = safe
        return safe

    def register_snapshot_file(self, path: Path | str, name: str | None = None) -> tuple[str, DiscoveryResult]:
        """Load a snapshot.json file from disk and register it."""
        p = Path(path)
        res = load_snapshot(p)
        resolved_name = name or derive_source_name(p, set(self.sources.keys()))
        return resolved_name, self.register_result(resolved_name, res)

    def _resolve_source(self, source_name: str | None) -> tuple[str, DiscoveryResult]:
        if source_name:
            if source_name in self.sources:
                return source_name, self.sources[source_name]
            # Case-insensitive fallback
            low = source_name.lower()
            for k, v in self.sources.items():
                if k.lower() == low:
                    return k, v
            avail = ", ".join(sorted(self.sources.keys())) or "(none)"
            raise McpToolError(f"Unknown source '{source_name}'. Loaded sources: {avail}")

        if len(self.sources) == 1:
            only_name = next(iter(self.sources))
            return only_name, self.sources[only_name]
        if not self.sources:
            hint = (
                "Call `load_snapshot` or `discover_source` first, or restart `tick mcp` with `--snapshot`."
                if self.allow_live_discovery
                else "Restart `tick mcp` with `--snapshot <path/to/snapshot.json>`."
            )
            raise McpToolError(f"No discovery sources are loaded. {hint}")
        avail = ", ".join(sorted(self.sources.keys()))
        raise McpToolError(
            f"Multiple sources are loaded ({avail}). Pass the `source` parameter to select one."
        )

    def _resolve_table(self, result: DiscoveryResult, table_ref: str) -> TableInfo:
        needle = table_ref.strip().lower()
        if not needle:
            raise McpToolError("`table` parameter must not be empty.")

        # 1. Exact full_name match
        for tbl in result.tables:
            if tbl.full_name.lower() == needle:
                return tbl

        # 2. Short name match
        short_matches = [t for t in result.tables if t.name.lower() == needle]
        if len(short_matches) == 1:
            return short_matches[0]
        if len(short_matches) > 1:
            names = ", ".join(t.full_name for t in short_matches)
            raise McpToolError(f"Ambiguous table name '{table_ref}'. Specify one of: {names}")

        # 3. Semantic name match
        sem_matches = [t for t in result.tables if t.semantic_name and t.semantic_name.lower() == needle]
        if len(sem_matches) == 1:
            return sem_matches[0]
        if len(sem_matches) > 1:
            names = ", ".join(t.full_name for t in sem_matches)
            raise McpToolError(f"Ambiguous semantic name '{table_ref}'. Specify one of: {names}")

        # Suggestions
        suggestions = [
            t.full_name
            for t in result.tables
            if needle in t.full_name.lower() or (t.semantic_name and needle in t.semantic_name.lower())
        ][:8]
        hint = f" Did you mean: {', '.join(suggestions)}?" if suggestions else ""
        raise McpToolError(f"Table '{table_ref}' not found.{hint}")

    # ------------------------------------------------------------------
    # MCP Tool definitions & dispatch
    # ------------------------------------------------------------------
    def list_tools(self) -> list[dict[str, Any]]:
        read_only_ann = {
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        }
        live_ann = {
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": False,
            "openWorldHint": True,
        }

        tools: list[dict[str, Any]] = [
            {
                "name": "list_sources",
                "description": (
                    "List all loaded tick discovery sources (databases, file lakes, and snapshots) "
                    "along with server capabilities (live discovery enabled, PII redaction policy)."
                ),
                "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
                "annotations": read_only_ann,
            },
            {
                "name": "get_overview",
                "description": (
                    "Return database/file-lake overview KPIs, schema summaries, CDC database audit, "
                    "health score, platform warning counts, and top high/medium quality & governance alerts."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "source": {"type": "string", "description": "Loaded source name (optional if only 1 source is loaded)."},
                    },
                    "additionalProperties": False,
                },
                "annotations": read_only_ann,
            },
            {
                "name": "list_tables",
                "description": (
                    "List discovered tables and views with compact metadata (role, row count, PK, CDC status, "
                    "health score, PII/governance/OT/BOM flags). Supports rich filtering for large schemas."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "source": {"type": "string", "description": "Loaded source name (optional if only 1 source is loaded)."},
                        "schema": {"type": "string", "description": "Filter by schema name or glob pattern (e.g. 'erp*')."},
                        "search": {"type": "string", "description": "Case-insensitive substring match on table name, semantic name, description, or column names."},
                        "entity_role": {
                            "type": "string",
                            "enum": ["fact", "dimension", "event_log", "bridge", "reference", "staging", "view", "unknown"],
                            "description": "Filter by classified entity role.",
                        },
                        "has_pii": {"type": "boolean", "description": "Filter tables that do/do not contain PII columns."},
                        "has_governance": {"type": "boolean", "description": "Filter tables with governance findings (plant isolation, commercial, ITAR)."},
                        "has_telemetry": {"type": "boolean", "description": "Filter OT historian / PLC telemetry tables."},
                        "has_hierarchy": {"type": "boolean", "description": "Filter recursive BOM / lot / asset hierarchy tables."},
                        "cdc_status": {"type": "string", "enum": ["ready", "needs_config", "blocked", "not_applicable"]},
                        "include_empty": {"type": "boolean", "default": True, "description": "Include 0-row tables (default true)."},
                        "limit": {"type": "integer", "minimum": 1, "maximum": 500, "default": 50},
                    },
                    "additionalProperties": False,
                },
                "annotations": read_only_ann,
            },
            {
                "name": "describe_table",
                "description": (
                    "Get the full profile of a single table or view: columns, types (raw/canonical/Spark/Snowflake), "
                    "statistics, PII & governance findings, legacy dates, PKs/FKs/indexes, CDC readiness, "
                    "Delta & Snowflake compatibility issues, OT telemetry, BOM hierarchy, and ingestion recommendations."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "table": {"type": "string", "description": "Table full_name (e.g. 'main.work_orders'), short name, or ERP semantic name."},
                        "source": {"type": "string", "description": "Loaded source name (optional if only 1 source is loaded)."},
                        "column_filter": {"type": "string", "description": "Optional substring filter to return only matching columns."},
                        "include_view_sql": {"type": "boolean", "default": True, "description": "Include raw view SQL definition if object is a view."},
                    },
                    "required": ["table"],
                    "additionalProperties": False,
                },
                "annotations": read_only_ann,
            },
            {
                "name": "search_columns",
                "description": (
                    "Search columns across all tables by name, semantic name, description, canonical type, "
                    "PII category, governance category, or legacy date encoding."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "source": {"type": "string", "description": "Loaded source name (optional if only 1 source is loaded)."},
                        "query": {"type": "string", "description": "Case-insensitive substring match against column name, semantic_name, or description."},
                        "canonical_type": {"type": "string", "description": "Filter by canonical type (e.g. 'timestamp', 'decimal', 'string')."},
                        "pii_category": {"type": "string", "description": "Filter by PII category (e.g. 'email', 'ssn', 'phone', 'date_of_birth')."},
                        "governance_category": {
                            "type": "string",
                            "enum": ["plant_isolation_key", "commercial_sensitive", "ip_or_export_controlled"],
                        },
                        "has_legacy_date": {"type": "boolean", "description": "Filter columns detected as legacy ERP date/time encodings."},
                        "limit": {"type": "integer", "minimum": 1, "maximum": 200, "default": 50},
                    },
                    "additionalProperties": False,
                },
                "annotations": read_only_ann,
            },
            {
                "name": "get_relationships",
                "description": (
                    "Inspect explicit foreign keys and value-verified inferred relationships. "
                    "When both `from_table` and `to_table` are given, computes the shortest verified join path."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "source": {"type": "string", "description": "Loaded source name (optional if only 1 source is loaded)."},
                        "table": {"type": "string", "description": "Filter relationships touching this table (as source or target)."},
                        "from_table": {"type": "string", "description": "Start table for shortest join-path search (use with `to_table`)."},
                        "to_table": {"type": "string", "description": "End table for shortest join-path search (use with `from_table`)."},
                        "kind": {"type": "string", "enum": ["explicit_fk", "inferred_name_and_values", "inferred_name"]},
                        "min_confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0, "default": 0.0},
                        "max_hops": {"type": "integer", "minimum": 1, "maximum": 8, "default": 4},
                    },
                    "additionalProperties": False,
                },
                "annotations": read_only_ann,
            },
            {
                "name": "get_lineage",
                "description": (
                    "Trace upstream and/or downstream table and view lineage from a table using view SQL "
                    "dependencies and/or foreign-key edges."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "table": {"type": "string", "description": "Starting table/view full_name, short name, or semantic name."},
                        "source": {"type": "string", "description": "Loaded source name (optional if only 1 source is loaded)."},
                        "direction": {"type": "string", "enum": ["upstream", "downstream", "both"], "default": "both"},
                        "max_depth": {"type": "integer", "minimum": 1, "maximum": 20, "default": 5},
                        "include_fk_edges": {"type": "boolean", "default": True, "description": "Include FK relationship edges alongside view SQL dependencies."},
                    },
                    "required": ["table"],
                    "additionalProperties": False,
                },
                "annotations": read_only_ann,
            },
            {
                "name": "get_governance_report",
                "description": (
                    "Summarize PII findings, manufacturing governance policies (plant row filters, commercial masks, "
                    "ITAR/IP tags), CDC blockers, Delta/Snowflake compatibility issues, and quality issues."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "source": {"type": "string", "description": "Loaded source name (optional if only 1 source is loaded)."},
                        "table": {"type": "string", "description": "Optional table filter."},
                        "severity": {"type": "string", "enum": ["high", "medium", "low"], "description": "Optional exact severity filter ('high', 'medium', or 'low') for quality & platform issues."},
                    },
                    "additionalProperties": False,
                },
                "annotations": read_only_ann,
            },
            {
                "name": "generate_code",
                "description": (
                    "Render production Databricks, Snowflake, dbt, Data Contract, Semantic Layer, or Markdown "
                    "artifacts in-memory from a loaded discovery source."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "artifact": {
                            "type": "string",
                            "enum": sorted(_CODE_ARTIFACTS.keys()),
                            "description": "Which artifact to generate.",
                        },
                        "source": {"type": "string", "description": "Loaded source name (optional if only 1 source is loaded)."},
                        "max_chars": {"type": "integer", "minimum": 500, "maximum": 200000, "default": 40000},
                    },
                    "required": ["artifact"],
                    "additionalProperties": False,
                },
                "annotations": read_only_ann,
            },
            {
                "name": "diff_sources",
                "description": (
                    "Compare two loaded discovery sources/snapshots for breaking schema changes, added/removed "
                    "tables, column type narrowings, PK changes, newly detected PII, and metric drifts."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "before_source": {"type": "string", "description": "Baseline loaded source name."},
                        "after_source": {"type": "string", "description": "New/comparison loaded source name."},
                    },
                    "required": ["before_source", "after_source"],
                    "additionalProperties": False,
                },
                "annotations": read_only_ann,
            },
            {
                "name": "harmonize_sources",
                "description": (
                    "Harmonize schemas across 2+ loaded plant/site sources, detecting column/type/PK drift "
                    "and optionally generating unified multi-plant Databricks or Snowflake UNION ALL SQL."
                ),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "sources": {
                            "type": "array",
                            "items": {"type": "string"},
                            "minItems": 2,
                            "description": "List of 2+ loaded source names (defaults to all loaded sources if omitted and >=2 exist).",
                        },
                        "target_platform": {"type": "string", "enum": ["databricks", "snowflake"], "default": "databricks"},
                        "catalog": {"type": "string", "default": "manufacturing", "description": "Target catalog (Databricks) or database (Snowflake)."},
                        "bronze_schema": {"type": "string", "default": "bronze"},
                        "use_glossary": {"type": "boolean", "default": True, "description": "Match heterogeneous ERP/MES table & column names via semantic glossary."},
                        "include_sql": {"type": "boolean", "default": False, "description": "Include full unified UNION ALL SQL in the response."},
                    },
                    "additionalProperties": False,
                },
                "annotations": read_only_ann,
            },
        ]

        if self.allow_live_discovery:
            tools.extend(
                [
                    {
                        "name": "load_snapshot",
                        "description": (
                            "Load an existing tick `snapshot.json` file from disk into the MCP server "
                            "and return its overview summary."
                        ),
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "path": {"type": "string", "description": "Path to a tick snapshot.json file."},
                                "source_name": {"type": "string", "description": "Optional alias for this source."},
                            },
                            "required": ["path"],
                            "additionalProperties": False,
                        },
                        "annotations": live_ann,
                    },
                    {
                        "name": "discover_source",
                        "description": (
                            "Run safe read-only tick discovery against a database URL, local .duckdb/.sqlite file, "
                            "or file-lake path/glob (Parquet/CSV/JSONL/Delta), cache the result in memory, and return "
                            "its overview. Uses READ UNCOMMITTED, query timeouts, and PII redaction by default."
                        ),
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "target": {"type": "string", "description": "SQLAlchemy URL, local DB path, or file/directory/glob."},
                                "source_name": {"type": "string", "description": "Optional alias to register the discovered source under."},
                                "profile_mode": {"type": "string", "enum": ["none", "fast", "full"], "default": "fast"},
                                "sample_size": {"type": "integer", "minimum": 1, "maximum": 25000, "default": 2000},
                                "workers": {"type": "integer", "minimum": 1, "maximum": 8, "default": 2},
                                "include_schemas": {"type": "array", "items": {"type": "string"}},
                                "exclude_schemas": {"type": "array", "items": {"type": "string"}},
                                "include_tables": {"type": "array", "items": {"type": "string"}},
                                "exclude_tables": {"type": "array", "items": {"type": "string"}},
                                "max_tables": {"type": "integer", "minimum": 1, "maximum": 500},
                                "skip_empty_tables": {"type": "boolean", "default": True},
                                "query_timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 300, "default": 30},
                                "target_platform": {"type": "string", "enum": ["databricks", "snowflake", "both"], "default": "both"},
                            },
                            "required": ["target"],
                            "additionalProperties": False,
                        },
                        "annotations": live_ann,
                    },
                ]
            )

        return tools

    def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        args = arguments or {}
        if not isinstance(args, dict):
            raise JsonRpcError(-32602, "Tool arguments must be a JSON object.")

        dispatch: dict[str, Callable[[dict[str, Any]], Any]] = {
            "list_sources": self._tool_list_sources,
            "load_snapshot": self._tool_load_snapshot,
            "discover_source": self._tool_discover_source,
            "get_overview": self._tool_get_overview,
            "list_tables": self._tool_list_tables,
            "describe_table": self._tool_describe_table,
            "search_columns": self._tool_search_columns,
            "get_relationships": self._tool_get_relationships,
            "get_lineage": self._tool_get_lineage,
            "get_governance_report": self._tool_get_governance_report,
            "generate_code": self._tool_generate_code,
            "diff_sources": self._tool_diff_sources,
            "harmonize_sources": self._tool_harmonize_sources,
        }

        handler = dispatch.get(name)
        if handler is None:
            raise JsonRpcError(-32602, f"Unknown tool: {name}")

        try:
            payload = handler(args)
        except McpToolError as exc:
            return {"content": [{"type": "text", "text": str(exc)}], "isError": True}
        except Exception as exc:
            raw_target = args.get("target") if isinstance(args.get("target"), str) else None
            return {
                "content": [{"type": "text", "text": f"Tool '{name}' failed: {sanitize_error_text(exc, raw_target)}"}],
                "isError": True,
            }

        text = payload if isinstance(payload, str) else json.dumps(payload, indent=2, default=str)
        return {"content": [{"type": "text", "text": text}], "isError": False}

    # ------------------------------------------------------------------
    # Tool implementations
    # ------------------------------------------------------------------
    def _tool_list_sources(self, _args: dict[str, Any]) -> dict[str, Any]:
        items = []
        for name, res in self.sources.items():
            ov = res.overview
            items.append(
                {
                    "source": name,
                    "database_name": ov.database_name,
                    "dialect": ov.dialect,
                    "sanitized_url": ov.sanitized_url,
                    "discovered_at": ov.discovered_at,
                    "schema_count": ov.schema_count,
                    "table_count": ov.table_count,
                    "view_count": ov.view_count,
                    "total_rows": ov.total_rows,
                    "pii_column_count": ov.pii_column_count,
                    "governance_column_count": ov.governance_column_count,
                    "avg_quality_score": ov.avg_quality_score,
                }
            )
        return {
            "count": len(items),
            "allow_live_discovery": self.allow_live_discovery,
            "pii_redaction_active": not self.allow_raw_pii,
            "sources": items,
        }

    def _tool_load_snapshot(self, args: dict[str, Any]) -> dict[str, Any]:
        if not self.allow_live_discovery:
            raise McpToolError(
                "Loading new snapshot files is disabled (server started in locked snapshot-only mode). "
                "Restart `tick mcp` with `--allow-live-discovery` to enable."
            )
        raw_path = args.get("path")
        if not raw_path or not isinstance(raw_path, str):
            raise McpToolError("`path` must be a non-empty file path string.")
        p = Path(raw_path)
        if not p.is_file():
            raise McpToolError(f"Snapshot file not found: {raw_path}")
        alias = args.get("source_name")
        if alias is not None and not isinstance(alias, str):
            raise McpToolError("`source_name` must be a string.")
        name, res = self.register_snapshot_file(p, name=alias.strip() if alias else None)
        return {
            "loaded": True,
            "source": name,
            "pii_redaction_active": not self.allow_raw_pii,
            "overview": res.overview.model_dump(),
        }

    def _tool_discover_source(self, args: dict[str, Any]) -> dict[str, Any]:
        if not self.allow_live_discovery:
            raise McpToolError(
                "Live discovery is disabled (server started in locked snapshot-only mode). "
                "Restart `tick mcp` with `--allow-live-discovery` to enable."
            )
        target = args.get("target")
        if not target or not isinstance(target, str):
            raise McpToolError("`target` must be a non-empty database URL or file/directory path.")

        profile_mode = args.get("profile_mode", "fast")
        if profile_mode not in {"none", "fast", "full"}:
            raise McpToolError("`profile_mode` must be one of: none, fast, full.")

        sample_size = int(args.get("sample_size", 2000))
        if not (1 <= sample_size <= 25000):
            raise McpToolError("`sample_size` must be between 1 and 25000.")

        workers = int(args.get("workers", 2))
        if not (1 <= workers <= 8):
            raise McpToolError("`workers` must be between 1 and 8.")

        timeout_s = int(args.get("query_timeout_seconds", 30))
        if not (1 <= timeout_s <= 300):
            raise McpToolError("`query_timeout_seconds` must be between 1 and 300.")

        target_platform = args.get("target_platform", "both")
        if target_platform not in {"databricks", "snowflake", "both"}:
            raise McpToolError("`target_platform` must be one of: databricks, snowflake, both.")

        max_tables = args.get("max_tables")
        if max_tables is not None:
            if isinstance(max_tables, bool) or not isinstance(max_tables, int) or not (1 <= max_tables <= 500):
                raise McpToolError("`max_tables` must be an integer between 1 and 500.")

        cfg = DiscoveryConfig(
            profile_mode=profile_mode,
            sample_size=sample_size,
            workers=workers,
            include_schemas=_parse_str_list(args.get("include_schemas"), "include_schemas"),
            exclude_schemas=_parse_str_list(args.get("exclude_schemas"), "exclude_schemas"),
            include_tables=_parse_str_list(args.get("include_tables"), "include_tables"),
            exclude_tables=_parse_str_list(args.get("exclude_tables"), "exclude_tables"),
            max_tables=max_tables,
            skip_empty_tables=bool(args.get("skip_empty_tables", True)),
            read_uncommitted=True,
            query_timeout_seconds=timeout_s,
            redact_pii=not self.allow_raw_pii,
            target_platform=target_platform,
        )

        result = discover_database(target, config=cfg)
        alias = args.get("source_name")
        resolved_name = (
            alias.strip()
            if isinstance(alias, str) and alias.strip()
            else derive_source_name(result, set(self.sources.keys()))
        )
        safe = self.register_result(resolved_name, result)
        return {
            "discovered": True,
            "source": resolved_name,
            "pii_redaction_active": not self.allow_raw_pii,
            "overview": safe.overview.model_dump(),
        }

    def _tool_get_overview(self, args: dict[str, Any]) -> dict[str, Any]:
        src_name, res = self._resolve_source(args.get("source"))
        high_med_issues = [
            i.model_dump()
            for i in res.quality_issues
            if i.severity in {"high", "medium"}
        ][:25]
        return {
            "source": src_name,
            "overview": res.overview.model_dump(),
            "schemas": [s.model_dump() for s in res.schemas],
            "top_alerts": high_med_issues,
            "total_quality_issues": len(res.quality_issues),
        }

    def _tool_list_tables(self, args: dict[str, Any]) -> dict[str, Any]:
        src_name, res = self._resolve_source(args.get("source"))
        schema_pat = args.get("schema")
        search = (args.get("search") or "").strip().lower()
        entity_role = args.get("entity_role")
        has_pii = args.get("has_pii")
        has_gov = args.get("has_governance")
        has_tel = args.get("has_telemetry")
        has_hier = args.get("has_hierarchy")
        cdc_status = args.get("cdc_status")
        include_empty = bool(args.get("include_empty", True))
        limit = max(1, min(500, int(args.get("limit", 50))))

        matched: list[dict[str, Any]] = []
        for tbl in res.tables:
            if not include_empty and tbl.table_type == "table" and tbl.row_count == 0:
                continue
            if schema_pat and not fnmatch.fnmatch(tbl.schema_name.lower(), schema_pat.lower()):
                continue
            if entity_role is not None:
                role = tbl.recommendations.entity_role if tbl.recommendations else "unknown"
                if role != entity_role:
                    continue
            if has_pii is not None:
                tbl_pii = any(bool(c.profile and c.profile.pii_findings) for c in tbl.columns)
                if tbl_pii != bool(has_pii):
                    continue
            if has_gov is not None:
                tbl_gov = any(bool(c.profile and c.profile.governance_findings) for c in tbl.columns)
                if tbl_gov != bool(has_gov):
                    continue
            if has_tel is not None and bool(tbl.telemetry_profile) != bool(has_tel):
                continue
            if has_hier is not None and bool(tbl.hierarchy) != bool(has_hier):
                continue
            if cdc_status is not None:
                st = tbl.cdc_readiness.status if tbl.cdc_readiness else None
                if st != cdc_status:
                    continue
            if search:
                haystack_parts = [
                    tbl.full_name,
                    tbl.semantic_name or "",
                    tbl.business_description or "",
                    tbl.comment or "",
                ]
                haystack_parts.extend(c.name for c in tbl.columns)
                haystack_parts.extend(c.semantic_name or "" for c in tbl.columns)
                if search not in " ".join(haystack_parts).lower():
                    continue
            matched.append(_compact_table_summary(tbl))

        return {
            "source": src_name,
            "total_matched": len(matched),
            "returned": min(len(matched), limit),
            "tables": matched[:limit],
        }

    def _tool_describe_table(self, args: dict[str, Any]) -> dict[str, Any]:
        src_name, res = self._resolve_source(args.get("source"))
        table_ref = args.get("table")
        if not table_ref or not isinstance(table_ref, str):
            raise McpToolError("`table` parameter is required.")
        tbl = self._resolve_table(res, table_ref)
        col_filter = (args.get("column_filter") or "").strip().lower()
        include_view_sql = bool(args.get("include_view_sql", True))

        cols = [
            _serialize_column(c)
            for c in tbl.columns
            if not col_filter
            or col_filter in c.name.lower()
            or (c.semantic_name and col_filter in c.semantic_name.lower())
            or (c.business_description and col_filter in c.business_description.lower())
            or (c.comment and col_filter in c.comment.lower())
        ]

        out: dict[str, Any] = {
            "source": src_name,
            "full_name": tbl.full_name,
            "schema": tbl.schema_name,
            "name": tbl.name,
            "table_type": tbl.table_type,
            "semantic_name": tbl.semantic_name,
            "business_description": tbl.business_description or tbl.comment,
            "row_count": tbl.row_count,
            "row_count_exact": tbl.row_count_exact,
            "fully_profiled": tbl.fully_profiled,
            "size_bytes": tbl.size_bytes,
            "quality_score": tbl.quality_score,
            "primary_key": tbl.primary_key,
            "foreign_keys": [fk.model_dump() for fk in tbl.foreign_keys],
            "indexes": [idx.model_dump() for idx in tbl.indexes],
            "upstream_tables": tbl.upstream_tables,
            "columns": cols,
            "total_columns": len(tbl.columns),
        }
        if tbl.file_source:
            out["file_source"] = tbl.file_source.model_dump()
        if tbl.recommendations:
            out["recommendations"] = tbl.recommendations.model_dump()
        if tbl.cdc_readiness:
            out["cdc_readiness"] = tbl.cdc_readiness.model_dump()
        if tbl.delta_compatibility:
            out["delta_compatibility"] = tbl.delta_compatibility.model_dump()
        if tbl.snowflake_compatibility:
            out["snowflake_compatibility"] = tbl.snowflake_compatibility.model_dump()
        if tbl.telemetry_profile:
            out["telemetry_profile"] = tbl.telemetry_profile.model_dump()
        if tbl.hierarchy:
            out["hierarchy"] = tbl.hierarchy.model_dump()
        if tbl.ingestion_sizing:
            out["ingestion_sizing"] = tbl.ingestion_sizing.model_dump()
        if tbl.quality_issues:
            out["quality_issues"] = [q.model_dump() for q in tbl.quality_issues]
        if include_view_sql and tbl.view_definition:
            out["view_definition"] = tbl.view_definition
        return out

    def _tool_search_columns(self, args: dict[str, Any]) -> dict[str, Any]:
        src_name, res = self._resolve_source(args.get("source"))
        query = (args.get("query") or "").strip().lower()
        canonical_type = (args.get("canonical_type") or "").strip().lower()
        pii_category = (args.get("pii_category") or "").strip().lower()
        gov_category = (args.get("governance_category") or "").strip().lower()
        has_legacy_date = args.get("has_legacy_date")
        limit = max(1, min(200, int(args.get("limit", 50))))

        matches: list[dict[str, Any]] = []
        for tbl in res.tables:
            for col in tbl.columns:
                if canonical_type and col.canonical_type.lower() != canonical_type:
                    continue
                prof = col.profile
                if pii_category:
                    if not prof or not any(f.category.lower() == pii_category for f in prof.pii_findings):
                        continue
                if gov_category:
                    if not prof or not any(g.category.lower() == gov_category for g in prof.governance_findings):
                        continue
                if has_legacy_date is not None:
                    has_ld = bool(prof and prof.legacy_date)
                    if has_ld != bool(has_legacy_date):
                        continue
                if query:
                    hay = " ".join(
                        [
                            col.name,
                            col.semantic_name or "",
                            col.business_description or "",
                            col.comment or "",
                            tbl.full_name,
                            tbl.semantic_name or "",
                        ]
                    ).lower()
                    if query not in hay:
                        continue

                entry: dict[str, Any] = {
                    "table": tbl.full_name,
                    "table_semantic_name": tbl.semantic_name,
                    "column": col.name,
                    "semantic_name": col.semantic_name,
                    "description": col.business_description or col.comment,
                    "raw_type": col.raw_type,
                    "canonical_type": col.canonical_type,
                    "is_primary_key": col.is_primary_key,
                    "is_foreign_key": col.is_foreign_key,
                }
                if prof:
                    entry["null_rate"] = prof.null_rate
                    entry["distinct_count"] = prof.distinct_count
                    if prof.pii_findings:
                        entry["pii_categories"] = [f.category for f in prof.pii_findings]
                    if prof.governance_findings:
                        entry["governance_categories"] = [g.category for g in prof.governance_findings]
                    if prof.legacy_date:
                        entry["legacy_date"] = prof.legacy_date.encoding
                matches.append(entry)

        return {
            "source": src_name,
            "total_matched": len(matches),
            "returned": min(len(matches), limit),
            "columns": matches[:limit],
        }

    def _tool_get_relationships(self, args: dict[str, Any]) -> dict[str, Any]:
        src_name, res = self._resolve_source(args.get("source"))
        kind = args.get("kind")
        if kind is not None and kind not in {"explicit_fk", "inferred_name_and_values", "inferred_name"}:
            raise McpToolError("`kind` must be one of: explicit_fk, inferred_name_and_values, inferred_name.")
        min_conf = float(args.get("min_confidence", 0.0))
        if not (0.0 <= min_conf <= 1.0):
            raise McpToolError("`min_confidence` must be between 0.0 and 1.0.")

        rels = [
            r
            for r in res.relationships
            if (kind is None or r.kind == kind) and r.confidence >= min_conf
        ]

        from_ref = args.get("from_table")
        to_ref = args.get("to_table")
        if from_ref or to_ref:
            if not (from_ref and to_ref):
                raise McpToolError("Provide both `from_table` and `to_table` to find a join path.")
            start_tbl = self._resolve_table(res, str(from_ref))
            end_tbl = self._resolve_table(res, str(to_ref))
            max_hops = max(1, min(8, int(args.get("max_hops", 4))))
            path = self._find_join_path(rels, start_tbl.full_name, end_tbl.full_name, max_hops=max_hops)
            return {
                "source": src_name,
                "from_table": start_tbl.full_name,
                "to_table": end_tbl.full_name,
                "found": path is not None,
                "hops": len(path) if path is not None else 0,
                "join_path": path or [],
            }

        table_ref = args.get("table")
        if table_ref:
            tbl = self._resolve_table(res, str(table_ref))
            rels = [
                r
                for r in rels
                if r.source_table == tbl.full_name or r.target_table == tbl.full_name
            ]

        return {
            "source": src_name,
            "count": len(rels),
            "relationships": [r.model_dump() for r in rels],
        }

    @staticmethod
    def _find_join_path(
        rels: list[RelationshipInfo],
        start: str,
        goal: str,
        max_hops: int = 4,
    ) -> list[dict[str, Any]] | None:
        if start == goal:
            return []
        # Prefer explicit FKs and higher confidence
        kind_rank = {"explicit_fk": 0, "inferred_name_and_values": 1, "inferred_name": 2}
        ordered = sorted(rels, key=lambda r: (kind_rank.get(r.kind, 9), -r.confidence))

        adj: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        for r in ordered:
            fwd = {
                "left_table": r.source_table,
                "left_column": r.source_column,
                "right_table": r.target_table,
                "right_column": r.target_column,
                "join_sql": f"{r.source_table}.{r.source_column} = {r.target_table}.{r.target_column}",
                "kind": r.kind,
                "confidence": r.confidence,
                "overlap_rate": r.overlap_rate,
            }
            rev = {
                "left_table": r.target_table,
                "left_column": r.target_column,
                "right_table": r.source_table,
                "right_column": r.source_column,
                "join_sql": f"{r.target_table}.{r.target_column} = {r.source_table}.{r.source_column}",
                "kind": r.kind,
                "confidence": r.confidence,
                "overlap_rate": r.overlap_rate,
            }
            adj.setdefault(r.source_table, []).append((r.target_table, fwd))
            adj.setdefault(r.target_table, []).append((r.source_table, rev))

        visited: set[str] = {start}
        queue: deque[tuple[str, list[dict[str, Any]]]] = deque([(start, [])])
        while queue:
            curr, path = queue.popleft()
            if len(path) >= max_hops:
                continue
            for nxt, hop in adj.get(curr, []):
                if nxt in visited:
                    continue
                next_path = [*path, hop]
                if nxt == goal:
                    return next_path
                visited.add(nxt)
                queue.append((nxt, next_path))
        return None

    def _tool_get_lineage(self, args: dict[str, Any]) -> dict[str, Any]:
        src_name, res = self._resolve_source(args.get("source"))
        table_ref = args.get("table")
        if not table_ref or not isinstance(table_ref, str):
            raise McpToolError("`table` parameter is required.")
        tbl = self._resolve_table(res, table_ref)
        direction = args.get("direction", "both")
        if direction not in {"upstream", "downstream", "both"}:
            raise McpToolError("`direction` must be one of: upstream, downstream, both.")
        max_depth = max(1, min(20, int(args.get("max_depth", 5))))
        include_fk = bool(args.get("include_fk_edges", True))

        edges = [
            e for e in res.lineage if include_fk or e.edge_type != "foreign_key"
        ]

        up_adj: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        down_adj: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        for e in edges:
            ed = e.model_dump()
            down_adj.setdefault(e.upstream_table, []).append((e.downstream_table, ed))
            up_adj.setdefault(e.downstream_table, []).append((e.upstream_table, ed))

        def _bfs(adj: dict[str, list[tuple[str, dict[str, Any]]]]) -> tuple[list[str], list[dict[str, Any]]]:
            seen_nodes: set[str] = {tbl.full_name}
            ordered_nodes: list[str] = []
            collected_edges: list[dict[str, Any]] = []
            seen_edges: set[tuple[str, str, str]] = set()
            q: deque[tuple[str, int]] = deque([(tbl.full_name, 0)])
            while q:
                curr, depth = q.popleft()
                if depth >= max_depth:
                    continue
                for nxt, ed in adj.get(curr, []):
                    ekey = (ed["upstream_table"], ed["downstream_table"], ed["edge_type"])
                    if ekey not in seen_edges:
                        seen_edges.add(ekey)
                        collected_edges.append(ed)
                    if nxt not in seen_nodes:
                        seen_nodes.add(nxt)
                        ordered_nodes.append(nxt)
                        q.append((nxt, depth + 1))
            return ordered_nodes, collected_edges

        out: dict[str, Any] = {
            "source": src_name,
            "table": tbl.full_name,
            "direction": direction,
            "max_depth": max_depth,
        }
        if direction in {"upstream", "both"}:
            nodes, up_edges = _bfs(up_adj)
            out["upstream_tables"] = nodes
            out["upstream_edges"] = up_edges
        if direction in {"downstream", "both"}:
            nodes, down_edges = _bfs(down_adj)
            out["downstream_tables"] = nodes
            out["downstream_edges"] = down_edges
        return out

    def _tool_get_governance_report(self, args: dict[str, Any]) -> dict[str, Any]:
        src_name, res = self._resolve_source(args.get("source"))
        table_filter = None
        if args.get("table"):
            table_filter = self._resolve_table(res, str(args["table"])).full_name
        sev_filter = args.get("severity")
        if sev_filter is not None and sev_filter not in {"high", "medium", "low"}:
            raise McpToolError("`severity` must be one of: high, medium, low.")

        pii_columns: list[dict[str, Any]] = []
        gov_columns: list[dict[str, Any]] = []
        cdc_blockers: list[dict[str, Any]] = []
        delta_issues: list[dict[str, Any]] = []
        snowflake_issues: list[dict[str, Any]] = []

        for tbl in res.tables:
            if table_filter and tbl.full_name != table_filter:
                continue
            for col in tbl.columns:
                if col.profile and col.profile.pii_findings:
                    pii_columns.append(
                        {
                            "table": tbl.full_name,
                            "column": col.name,
                            "findings": [f.model_dump() for f in col.profile.pii_findings],
                        }
                    )
                if col.profile and col.profile.governance_findings:
                    gov_columns.append(
                        {
                            "table": tbl.full_name,
                            "column": col.name,
                            "findings": [g.model_dump() for g in col.profile.governance_findings],
                        }
                    )
            if tbl.cdc_readiness and (tbl.cdc_readiness.blockers or tbl.cdc_readiness.status == "blocked"):
                cdc_blockers.append(
                    {
                        "table": tbl.full_name,
                        "status": tbl.cdc_readiness.status,
                        "blockers": tbl.cdc_readiness.blockers,
                        "warnings": tbl.cdc_readiness.warnings,
                    }
                )
            if tbl.delta_compatibility:
                for iss in tbl.delta_compatibility.issues:
                    if sev_filter and iss.severity != sev_filter:
                        continue
                    delta_issues.append({"table": tbl.full_name, **iss.model_dump()})
            if tbl.snowflake_compatibility:
                for iss in tbl.snowflake_compatibility.issues:
                    if sev_filter and iss.severity != sev_filter:
                        continue
                    snowflake_issues.append({"table": tbl.full_name, **iss.model_dump()})

        quality_issues = [
            q.model_dump()
            for q in res.quality_issues
            if (table_filter is None or q.table == table_filter)
            and (sev_filter is None or q.severity == sev_filter)
        ]

        return {
            "source": src_name,
            "pii_redaction_active": not self.allow_raw_pii,
            "pii_columns": pii_columns,
            "governance_columns": gov_columns,
            "cdc_blockers": cdc_blockers,
            "delta_compatibility_issues": delta_issues,
            "snowflake_compatibility_issues": snowflake_issues,
            "quality_issues": quality_issues,
        }

    def _tool_generate_code(self, args: dict[str, Any]) -> dict[str, Any]:
        src_name, res = self._resolve_source(args.get("source"))
        artifact = args.get("artifact")
        if not artifact or artifact not in _CODE_ARTIFACTS:
            valid = ", ".join(sorted(_CODE_ARTIFACTS.keys()))
            raise McpToolError(f"Unknown artifact '{artifact}'. Valid artifacts: {valid}")
        max_chars = max(500, min(200000, int(args.get("max_chars", 40000))))
        desc, renderer = _CODE_ARTIFACTS[artifact]
        rendered = renderer(res)
        truncated = len(rendered) > max_chars
        content = rendered[:max_chars] if truncated else rendered
        return {
            "source": src_name,
            "artifact": artifact,
            "description": desc,
            "total_chars": len(rendered),
            "truncated": truncated,
            "content": content,
        }

    def _tool_diff_sources(self, args: dict[str, Any]) -> dict[str, Any]:
        before_ref = args.get("before_source")
        after_ref = args.get("after_source")
        if not before_ref or not after_ref:
            raise McpToolError("Both `before_source` and `after_source` are required.")
        b_name, before_res = self._resolve_source(str(before_ref))
        a_name, after_res = self._resolve_source(str(after_ref))
        diff = diff_snapshots(before_res, after_res)
        return {
            "before_source": b_name,
            "after_source": a_name,
            **diff.model_dump(),
        }

    def _tool_harmonize_sources(self, args: dict[str, Any]) -> dict[str, Any]:
        req_sources = args.get("sources")
        if req_sources:
            if not isinstance(req_sources, list) or len(req_sources) < 2:
                raise McpToolError("`sources` must contain at least 2 loaded source names.")
            selected: dict[str, DiscoveryResult] = {}
            for s in req_sources:
                name, res = self._resolve_source(str(s))
                selected[name] = res
        else:
            if len(self.sources) < 2:
                raise McpToolError("Load at least 2 sources before calling `harmonize_sources`.")
            selected = dict(self.sources)

        target_platform = args.get("target_platform", "databricks")
        if target_platform not in {"databricks", "snowflake"}:
            raise McpToolError("`target_platform` must be 'databricks' or 'snowflake'.")
        include_sql = bool(args.get("include_sql", False))

        report = harmonize_snapshots(
            selected,
            catalog=str(args.get("catalog", "manufacturing")),
            bronze_schema=str(args.get("bronze_schema", "bronze")),
            target_platform=target_platform,
            match_by_glossary=bool(args.get("use_glossary", True)),
        )
        data = report.model_dump()
        if not include_sql:
            for tbl_entry in data.get("tables", []):
                sql_text = tbl_entry.pop("unified_sql", "")
                tbl_entry["unified_sql_char_count"] = len(sql_text)
        return data

    # ------------------------------------------------------------------
    # MCP Resources
    # ------------------------------------------------------------------
    def list_resources(self) -> list[dict[str, Any]]:
        resources: list[dict[str, Any]] = [
            {
                "uri": "tick://sources",
                "name": "Loaded tick sources",
                "description": "Summary JSON of all discovery sources currently loaded in tick MCP.",
                "mimeType": "application/json",
            }
        ]
        for name, res in self.sources.items():
            db = res.overview.database_name
            enc = quote(name, safe="")
            resources.extend(
                [
                    {
                        "uri": f"tick://sources/{enc}/overview",
                        "name": f"{name} — Overview",
                        "description": f"Database overview, schema stats, CDC audit & alerts for {db}.",
                        "mimeType": "application/json",
                    },
                    {
                        "uri": f"tick://sources/{enc}/report.md",
                        "name": f"{name} — Markdown Data Dictionary",
                        "description": f"Full Markdown data dictionary and Mermaid ERD/lineage for {db}.",
                        "mimeType": "text/markdown",
                    },
                    {
                        "uri": f"tick://sources/{enc}/governance",
                        "name": f"{name} — Governance & PII Report",
                        "description": f"PII, ITAR/commercial governance, CDC blockers & platform issues for {db}.",
                        "mimeType": "application/json",
                    },
                    {
                        "uri": f"tick://sources/{enc}/lineage",
                        "name": f"{name} — Relationships & Lineage",
                        "description": f"All explicit/inferred relationships and view lineage edges for {db}.",
                        "mimeType": "application/json",
                    },
                ]
            )
        return resources

    def list_resource_templates(self) -> list[dict[str, Any]]:
        return [
            {
                "uriTemplate": "tick://sources/{source}/tables/{table}",
                "name": "Table profile",
                "description": "Detailed JSON profile of a specific table or view (with PII redaction applied).",
                "mimeType": "application/json",
            }
        ]

    def read_resource(self, uri: str) -> dict[str, Any]:
        if uri == "tick://sources":
            body = json.dumps(self._tool_list_sources({}), indent=2, default=str)
            return {"contents": [{"uri": uri, "mimeType": "application/json", "text": body}]}

        if not uri.startswith("tick://sources/"):
            raise JsonRpcError(-32002, f"Resource not found: {uri}")

        parts = [unquote(p) for p in uri[len("tick://sources/"):].split("/")]
        if len(parts) < 2:
            raise JsonRpcError(-32002, f"Resource not found: {uri}")

        src_key = parts[0]
        try:
            src_name, res = self._resolve_source(src_key)
        except McpToolError as exc:
            raise JsonRpcError(-32002, str(exc)) from exc

        section = parts[1]
        if section == "overview" and len(parts) == 2:
            body = json.dumps(self._tool_get_overview({"source": src_name}), indent=2, default=str)
            return {"contents": [{"uri": uri, "mimeType": "application/json", "text": body}]}
        if section == "report.md" and len(parts) == 2:
            return {"contents": [{"uri": uri, "mimeType": "text/markdown", "text": render_markdown_report(res)}]}
        if section == "governance" and len(parts) == 2:
            body = json.dumps(self._tool_get_governance_report({"source": src_name}), indent=2, default=str)
            return {"contents": [{"uri": uri, "mimeType": "application/json", "text": body}]}
        if section == "lineage" and len(parts) == 2:
            payload = {
                "source": src_name,
                "relationships": [r.model_dump() for r in res.relationships],
                "lineage": [e.model_dump() for e in res.lineage],
            }
            return {
                "contents": [
                    {"uri": uri, "mimeType": "application/json", "text": json.dumps(payload, indent=2, default=str)}
                ]
            }
        if section == "tables" and len(parts) >= 3:
            table_ref = "/".join(parts[2:])
            try:
                detail = self._tool_describe_table({"source": src_name, "table": table_ref})
            except McpToolError as exc:
                raise JsonRpcError(-32002, str(exc)) from exc
            return {
                "contents": [
                    {"uri": uri, "mimeType": "application/json", "text": json.dumps(detail, indent=2, default=str)}
                ]
            }

        raise JsonRpcError(-32002, f"Resource not found: {uri}")

    # ------------------------------------------------------------------
    # MCP Prompts
    # ------------------------------------------------------------------
    def list_prompts(self) -> list[dict[str, Any]]:
        return [
            {
                "name": "migration_plan",
                "description": "Create a phased Databricks or Snowflake migration wave plan from tick discovery metadata.",
                "arguments": [
                    {"name": "source", "description": "Loaded source name (optional if only 1 source).", "required": False},
                    {"name": "target_platform", "description": "databricks or snowflake (default: databricks).", "required": False},
                ],
            },
            {
                "name": "sql_query_assistant",
                "description": "Write an accurate, governance-safe SQL query grounded in discovered schemas and verified join paths.",
                "arguments": [
                    {"name": "question", "description": "Business or analytics question to answer in SQL.", "required": True},
                    {"name": "source", "description": "Loaded source name (optional if only 1 source).", "required": False},
                ],
            },
            {
                "name": "governance_audit",
                "description": "Audit PII, ITAR/export control, commercial pricing masks, plant isolation, and data quality blockers.",
                "arguments": [
                    {"name": "source", "description": "Loaded source name (optional if only 1 source).", "required": False},
                ],
            },
            {
                "name": "multi_plant_harmonization",
                "description": "Analyze cross-plant schema drift and propose a unified Silver layer across multiple loaded sources.",
                "arguments": [
                    {"name": "target_platform", "description": "databricks or snowflake (default: databricks).", "required": False},
                ],
            },
        ]

    def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        if arguments is not None and not isinstance(arguments, dict):
            raise JsonRpcError(-32602, "Prompt `arguments` must be a JSON object.")
        args = arguments or {}
        src_hint = f" on source `{args['source']}`" if args.get("source") else ""
        if name == "migration_plan":
            plat = args.get("target_platform", "databricks")
            text = (
                f"Build a phased {plat} migration plan{src_hint}:\n"
                "1. Call `get_overview` and `list_tables` to inspect entity roles, row counts, and CDC readiness.\n"
                "2. Call `get_governance_report` to identify PII masks, row filters, ITAR tags, CDC blockers, and platform compatibility issues.\n"
                "3. Group tables into Wave 1 (CDC ready, clean), Wave 2 (needs config/watermarks), and Wave 3 (blockers/remediation).\n"
                "4. Recommend concrete DDL, ingestion strategy, and next steps."
            )
            return {
                "description": f"Phased {plat} migration wave plan",
                "messages": [{"role": "user", "content": {"type": "text", "text": text}}],
            }
        if name == "sql_query_assistant":
            question = args.get("question")
            if not question:
                raise JsonRpcError(-32602, "Prompt `sql_query_assistant` requires argument `question`.")
            text = (
                f"Answer this analytics question with accurate SQL{src_hint}: {question}\n"
                "1. Use `list_tables` and `search_columns` to locate the relevant tables and ERP/business columns.\n"
                "2. Call `describe_table` on candidate tables to verify exact column names, types, legacy dates, and PII/governance flags.\n"
                "3. Call `get_relationships` with `from_table` and `to_table` to verify join keys before joining.\n"
                "4. Exclude raw PII/ITAR columns unless explicitly required and explain any caveats (bad OT quality, legacy date parsing, plant filters)."
            )
            return {
                "description": "Schema-grounded SQL query assistant",
                "messages": [{"role": "user", "content": {"type": "text", "text": text}}],
            }
        if name == "governance_audit":
            text = (
                f"Perform a comprehensive data governance & compliance audit{src_hint}:\n"
                "1. Call `get_governance_report` and `get_overview`.\n"
                "2. Categorize all PII, commercial-sensitive, ITAR/IP, and plant-isolation columns with recommended Unity Catalog / Snowflake policies.\n"
                "3. Highlight high-severity quality issues, missing PKs, and CDC blockers."
            )
            return {
                "description": "Governance, PII & compliance readiness audit",
                "messages": [{"role": "user", "content": {"type": "text", "text": text}}],
            }
        if name == "multi_plant_harmonization":
            plat = args.get("target_platform", "databricks")
            text = (
                f"Analyze cross-plant schema harmonization for {plat}:\n"
                "1. Call `list_sources` to inspect loaded plants/sites.\n"
                "2. Call `harmonize_sources` with `target_platform='{plat}'` and `use_glossary=true`.\n"
                "3. Summarize table presence gaps, PK divergences, type conflicts, and site-specific columns.\n"
                "4. Recommend standardization rules before unifying into a multi-plant Silver layer."
            )
            return {
                "description": f"Multi-plant schema harmonization ({plat})",
                "messages": [{"role": "user", "content": {"type": "text", "text": text}}],
            }
        raise JsonRpcError(-32602, f"Unknown prompt: {name}")

    # ------------------------------------------------------------------
    # JSON-RPC 2.0 request dispatcher & stdio loop
    # ------------------------------------------------------------------
    def handle_message(self, message: dict[str, Any]) -> dict[str, Any] | None:
        """Process a single parsed JSON-RPC 2.0 message; return response dict or None for notifications."""
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
            return _jsonrpc_error(message.get("id") if isinstance(message, dict) else None, -32600, "Invalid Request")

        method = message.get("method")
        has_id = "id" in message
        req_id = message.get("id")
        params = message.get("params")

        if not isinstance(method, str):
            return _jsonrpc_error(req_id if has_id else None, -32600, "Invalid Request: missing string method")

        # Notifications have no `id` and MUST NOT receive a response
        if not has_id:
            if method == "notifications/initialized":
                self._initialized = True
            return None

        if params is not None and not isinstance(params, dict):
            return _jsonrpc_error(req_id, -32602, "Invalid params: expected JSON object")
        params_dict = params or {}

        try:
            result = self._dispatch_method(method, params_dict)
        except JsonRpcError as exc:
            return _jsonrpc_error(req_id, exc.code, exc.message, exc.data)
        except Exception as exc:
            return _jsonrpc_error(req_id, -32603, f"Internal error: {type(exc).__name__}: {exc}")

        return {"jsonrpc": "2.0", "id": req_id, "result": result}

    def _dispatch_method(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        if method == "initialize":
            req_ver = params.get("protocolVersion")
            negotiated = (
                req_ver
                if isinstance(req_ver, str) and req_ver in SUPPORTED_PROTOCOL_VERSIONS
                else LATEST_PROTOCOL_VERSION
            )
            return {
                "protocolVersion": negotiated,
                "capabilities": {
                    "tools": {"listChanged": False},
                    "resources": {"subscribe": False, "listChanged": False},
                    "prompts": {"listChanged": False},
                },
                "serverInfo": {"name": self.server_name, "version": self.server_version},
                "instructions": _SERVER_INSTRUCTIONS,
            }
        if method == "ping":
            return {}
        if method == "tools/list":
            return {"tools": self.list_tools()}
        if method == "tools/call":
            tool_name = params.get("name")
            if not isinstance(tool_name, str) or not tool_name:
                raise JsonRpcError(-32602, "Missing required string parameter `name`.")
            return self.call_tool(tool_name, params.get("arguments"))
        if method == "resources/list":
            return {"resources": self.list_resources()}
        if method == "resources/templates/list":
            return {"resourceTemplates": self.list_resource_templates()}
        if method == "resources/read":
            uri = params.get("uri")
            if not isinstance(uri, str) or not uri:
                raise JsonRpcError(-32602, "Missing required string parameter `uri`.")
            return self.read_resource(uri)
        if method == "prompts/list":
            return {"prompts": self.list_prompts()}
        if method == "prompts/get":
            prompt_name = params.get("name")
            if not isinstance(prompt_name, str) or not prompt_name:
                raise JsonRpcError(-32602, "Missing required string parameter `name`.")
            return self.get_prompt(prompt_name, params.get("arguments"))

        raise JsonRpcError(-32601, f"Method not found: {method}")

    def serve_stdio(
        self,
        stdin: TextIO | None = None,
        stdout: TextIO | None = None,
        stderr: TextIO | None = None,
    ) -> None:
        """Run the blocking newline-delimited JSON-RPC 2.0 MCP stdio loop."""
        in_stream = stdin or sys.stdin
        out_stream = stdout or sys.stdout
        err_stream = stderr or sys.stderr

        try:
            for raw_line in in_stream:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    parsed = json.loads(line)
                except json.JSONDecodeError as exc:
                    resp = _jsonrpc_error(None, -32700, f"Parse error: {exc}")
                    _write_json_line(out_stream, resp)
                    continue

                if isinstance(parsed, list):
                    if not parsed:
                        _write_json_line(out_stream, _jsonrpc_error(None, -32600, "Invalid Request: empty batch"))
                        continue
                    responses = []
                    for item in parsed:
                        r = self.handle_message(item)
                        if r is not None:
                            responses.append(r)
                    if responses:
                        _write_json_line(out_stream, responses)
                    continue

                try:
                    response = self.handle_message(parsed)
                except Exception as exc:  # pragma: no cover - defensive guard
                    print(f"[tick-mcp] unexpected error: {exc}", file=err_stream, flush=True)
                    response = _jsonrpc_error(
                        parsed.get("id") if isinstance(parsed, dict) else None,
                        -32603,
                        f"Internal error: {type(exc).__name__}",
                    )

                if response is not None:
                    _write_json_line(out_stream, response)
        except BrokenPipeError:
            return


def _jsonrpc_error(req_id: Any, code: int, message: str, data: Any = None) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": err}


def _write_json_line(stream: TextIO, payload: Any) -> None:
    stream.write(json.dumps(payload, separators=(",", ":"), ensure_ascii=False) + "\n")
    stream.flush()


def build_mcp_client_config(
    snapshots: list[str] | None = None,
    targets: list[str] | None = None,
    allow_live_discovery: bool | None = None,
    allow_raw_pii: bool = False,
    command: str = "tick",
) -> dict[str, Any]:
    """Build a ready-to-paste `mcpServers` JSON snippet for Claude Desktop, Cursor, or Antigravity."""
    args: list[str] = ["mcp"]
    for s in snapshots or []:
        name, val = parse_named_arg(s)
        resolved = str(Path(val).resolve())
        args.extend(["--snapshot", f"{name}={resolved}" if name else resolved])
    for t in targets or []:
        name, val = parse_named_arg(t)
        resolved = val if "://" in val else str(Path(val).resolve())
        args.extend(["--target", f"{name}={resolved}" if name else resolved])
    if allow_live_discovery is True:
        args.append("--allow-live-discovery")
    elif allow_live_discovery is False:
        args.append("--no-live-discovery")
    if allow_raw_pii:
        args.append("--allow-raw-pii")

    return {
        "mcpServers": {
            "tick": {
                "command": command,
                "args": args,
            }
        }
    }
