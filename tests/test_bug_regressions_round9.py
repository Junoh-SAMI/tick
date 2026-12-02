"""Round-9 regression tests for the dbt project generator (Gold PII leak, lossy append, OT filter, tests, quoting)."""

from __future__ import annotations

from pathlib import Path

import duckdb
import yaml

from tick import DiscoveryConfig, discover_database
from tick.exporters import export_dbt_project, render_dbt_macros_sql, render_dbt_sources_yaml
from tick.models import (
    ColumnInfo,
    ColumnProfile,
    DatabaseOverview,
    DiscoveryResult,
    ForeignKeyInfo,
    GovernanceFinding,
    LegacyDateEncoding,
    PiiFinding,
    RelationshipInfo,
    TableInfo,
    TableRecommendations,
    TelemetryProfile,
    ValueFrequency,
    WatermarkCandidate,
)


def _result(tables: list[TableInfo], relationships: list[RelationshipInfo] | None = None) -> DiscoveryResult:
    return DiscoveryResult(
        config=DiscoveryConfig(target_platform="both", sample_size=5000),
        overview=DatabaseOverview(
            dialect="postgresql",
            driver="psycopg",
            database_name="r9",
            sanitized_url="postgresql://r9",
            discovered_at="2026-01-01T00:00:00Z",
            duration_seconds=0.1,
        ),
        tables=tables,
        relationships=relationships or [],
    )


def _legacy(encoding: str = "yyyymmdd_int") -> LegacyDateEncoding:
    return LegacyDateEncoding(encoding=encoding, confidence="high", sample_match_rate=1.0, spark_expression="x")


def _customers(pk: bool = True) -> TableInfo:
    return TableInfo(
        schema_name="main",
        name="customers",
        full_name="main.customers",
        row_count=10,
        primary_key=["cust_id"] if pk else [],
        recommendations=TableRecommendations(
            entity_role="dimension", ingestion_strategy="full_refresh", primary_key_candidates=["cust_id"]
        ),
        columns=[
            ColumnInfo(name="cust_id", raw_type="INT", canonical_type="integer", is_primary_key=pk),
            ColumnInfo(name="segment", raw_type="VARCHAR(20)", canonical_type="string"),
        ],
    )


def _orders(extra_cols: list[ColumnInfo] | None = None, explicit_fk: bool = True) -> TableInfo:
    return TableInfo(
        schema_name="main",
        name="orders",
        full_name="main.orders",
        row_count=100,
        primary_key=["order_id"],
        foreign_keys=(
            [
                ForeignKeyInfo(
                    constrained_columns=["cust_id"],
                    referred_schema="main",
                    referred_table="customers",
                    referred_columns=["cust_id"],
                )
            ]
            if explicit_fk
            else []
        ),
        recommendations=TableRecommendations(entity_role="fact", ingestion_strategy="full_refresh"),
        columns=[
            ColumnInfo(name="order_id", raw_type="INT", canonical_type="integer", is_primary_key=True),
            ColumnInfo(name="cust_id", raw_type="INT", canonical_type="integer", is_foreign_key=explicit_fk),
            *(extra_cols or []),
        ],
    )


def _read(root: Path, *parts: str) -> str:
    return root.joinpath(*parts).read_text(encoding="utf-8")


# 1. Gold fact mart must not re-expose PII / ITAR through derived legacy-date columns
def test_fact_mart_drops_parsed_dates_derived_from_pii_and_itar_columns(tmp_path):
    birth = ColumnInfo(
        name="birth_dt",
        raw_type="INT",
        canonical_type="integer",
        profile=ColumnProfile(
            legacy_date=_legacy(),
            pii_findings=[PiiFinding(category="date_of_birth", confidence="high", score=0.9)],
        ),
    )
    export_dt = ColumnInfo(
        name="export_dt",
        raw_type="INT",
        canonical_type="integer",
        profile=ColumnProfile(
            legacy_date=_legacy(),
            governance_findings=[
                GovernanceFinding(
                    category="ip_or_export_controlled",
                    confidence="high",
                    uc_policy="uc_tag",
                    uc_tag_key="itar",
                    uc_tag_value="true",
                )
            ],
        ),
    )
    ship = ColumnInfo(name="ship_dt", raw_type="INT", canonical_type="integer", profile=ColumnProfile(legacy_date=_legacy()))
    rels = [RelationshipInfo(source_table="main.orders", source_column="cust_id", target_table="main.customers", target_column="cust_id", kind="explicit_fk", confidence=1.0)]
    root = tmp_path / "dbt"
    export_dbt_project(_result([_customers(), _orders([birth, export_dt, ship])], rels), root)

    fct = _read(root, "models", "gold", "fct_orders.sql")
    assert "birth_dt" not in fct
    assert "export_dt" not in fct
    assert "f.ship_dt_parsed" in fct  # non-sensitive derived dates are still exposed
    # Silver still carries the parsed columns (Silver is governed by tags/masks, not stripped)
    assert "birth_dt_parsed" in _read(root, "models", "silver", "slv_orders.sql")


# 2. Append models must never use a strict `>` on a DATE watermark (same-day late rows lost forever)
def test_append_with_date_only_watermark_falls_back_to_full_table(tmp_path):
    daily = TableInfo(
        schema_name="main",
        name="postings",
        full_name="main.postings",
        row_count=100,
        recommendations=TableRecommendations(
            entity_role="event_log",
            ingestion_strategy="incremental_append",
            watermark_candidates=[WatermarkCandidate(column="posting_date", kind="event_timestamp", confidence="high", reason="d")],
        ),
        columns=[
            ColumnInfo(name="posting_id", raw_type="INT", canonical_type="integer"),
            ColumnInfo(name="posting_date", raw_type="DATE", canonical_type="date"),
        ],
    )
    ts_tbl = daily.model_copy(
        update={
            "name": "events",
            "full_name": "main.events",
            "recommendations": TableRecommendations(
                entity_role="event_log",
                ingestion_strategy="incremental_append",
                watermark_candidates=[
                    WatermarkCandidate(column="event_day", kind="event_timestamp", confidence="high", reason="d"),
                    WatermarkCandidate(column="event_ts", kind="event_timestamp", confidence="high", reason="t"),
                ],
            ),
            "columns": [
                ColumnInfo(name="event_day", raw_type="DATE", canonical_type="date"),
                ColumnInfo(name="event_ts", raw_type="TIMESTAMP", canonical_type="timestamp"),
            ],
        }
    )
    root = tmp_path / "dbt"
    export_dbt_project(_result([daily, ts_tbl]), root)

    postings = _read(root, "models", "silver", "slv_postings.sql")
    assert "materialized='table'" in postings
    assert "is_incremental()" not in postings

    events = _read(root, "models", "silver", "slv_events.sql")
    assert "incremental_strategy='append'" in events
    assert "where event_ts > (select coalesce(max(event_ts)" in events  # skips the DATE candidate


def test_merge_with_date_watermark_still_incremental(tmp_path):
    tbl = TableInfo(
        schema_name="main",
        name="ledger",
        full_name="main.ledger",
        row_count=100,
        primary_key=["entry_id"],
        recommendations=TableRecommendations(
            entity_role="fact",
            ingestion_strategy="incremental_merge",
            watermark_candidates=[WatermarkCandidate(column="changed_on", kind="updated_at", confidence="high", reason="d")],
        ),
        columns=[
            ColumnInfo(name="entry_id", raw_type="INT", canonical_type="integer", is_primary_key=True),
            ColumnInfo(name="changed_on", raw_type="DATE", canonical_type="date"),
        ],
    )
    root = tmp_path / "dbt"
    export_dbt_project(_result([tbl]), root)
    sql = _read(root, "models", "silver", "slv_ledger.sql")
    assert "where changed_on >= (select coalesce(max(changed_on)" in sql  # >= + dedup is lossless


# 3. OT quality filter must drop boolean false and numeric-string OPC codes < 192
def _ot_table(q_type: str) -> TableInfo:
    return TableInfo(
        schema_name="main",
        name=f"hist_{q_type}",
        full_name=f"main.hist_{q_type}",
        row_count=100,
        telemetry_profile=TelemetryProfile(
            pattern="narrow_historian_eav",
            tag_column="tag_id",
            timestamp_column="ts",
            value_columns=["val"],
            quality_column="quality",
        ),
        recommendations=TableRecommendations(entity_role="event_log", ingestion_strategy="incremental_append"),
        columns=[
            ColumnInfo(name="tag_id", raw_type="VARCHAR(20)", canonical_type="string"),
            ColumnInfo(name="ts", raw_type="TIMESTAMP", canonical_type="timestamp"),
            ColumnInfo(name="val", raw_type="DOUBLE", canonical_type="float"),
            ColumnInfo(name="quality", raw_type=q_type.upper(), canonical_type=q_type),
        ],
    )


def test_ot_quality_filter_handles_boolean_and_string_opc_codes(tmp_path):
    root = tmp_path / "dbt"
    export_dbt_project(_result([_ot_table("boolean"), _ot_table("string")]), root)

    bool_sql = _read(root, "models", "silver", "slv_hist_boolean.sql")
    assert "where quality = true" in bool_sql

    str_sql = _read(root, "models", "silver", "slv_hist_string.sql")
    assert "'FALSE'" in str_sql
    assert "tick_try_int('quality')" in str_sql
    assert "tick_opc_good_threshold" in str_sql
    assert "macro tick_try_int(" in render_dbt_macros_sql()

    # Live DuckDB semantics of the expanded string predicate (tick_try_int -> TRY_CAST on duckdb)
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE q (quality VARCHAR)")
        con.execute("INSERT INTO q VALUES ('GOOD'), ('192'), ('216'), ('64'), ('0'), ('false'), ('Bad'), (' uncertain ')")
        kept = sorted(
            r[0]
            for r in con.execute(
                "SELECT quality FROM q WHERE upper(trim(CAST(quality AS VARCHAR))) "
                "NOT IN ('BAD', 'UNCERTAIN', '0', 'FAULT', 'ERROR', 'FALSE') "
                "AND coalesce(TRY_CAST(TRIM(CAST(quality AS VARCHAR)) AS BIGINT), 192) >= 192"
            ).fetchall()
        )
        assert kept == ["192", "216", "GOOD"]
    finally:
        con.close()


# 4. accepted_values only when the profiler really read every row
def _status_table(fully_profiled: bool, row_count: int | None) -> TableInfo:
    return TableInfo(
        schema_name="main",
        name="tickets",
        full_name="main.tickets",
        row_count=row_count,
        fully_profiled=fully_profiled,
        columns=[
            ColumnInfo(
                name="status",
                raw_type="VARCHAR(10)",
                canonical_type="string",
                profile=ColumnProfile(
                    cardinality_class="low",
                    distinct_count=2,
                    null_rate=0.0,
                    top_values=[
                        ValueFrequency(value="OPEN", count=500, rate=0.5),
                        ValueFrequency(value="DONE", count=500, rate=0.5),
                    ],
                ),
            )
        ],
    )


def _status_has_accepted_values(root: Path) -> bool:
    doc = yaml.safe_load(_read(root, "models", "silver", "_slv_models.yml"))
    cols = {c["name"]: c for c in doc["models"][0]["columns"]}
    return any(isinstance(t, dict) and "accepted_values" in t for t in cols["status"].get("data_tests", []))


def test_accepted_values_requires_fully_profiled_table(tmp_path):
    # Previously: row_count unknown or <= config.sample_size was treated as "fully profiled"
    for i, (fully, rows, expected) in enumerate([(False, None, False), (False, 3000, False), (True, 3000, True)]):
        root = tmp_path / f"dbt{i}"
        export_dbt_project(_result([_status_table(fully, rows)]), root)
        assert _status_has_accepted_values(root) is expected


def test_profiler_marks_fast_mode_capped_tables_as_not_fully_profiled(tmp_path):
    db = tmp_path / "fast.duckdb"
    con = duckdb.connect(str(db))
    try:
        con.execute("CREATE TABLE big AS SELECT i AS id, CASE WHEN i % 2 = 0 THEN 'A' ELSE 'B' END AS s FROM range(3000) t(i)")
        con.execute("CREATE TABLE small AS SELECT i AS id FROM range(50) t(i)")
    finally:
        con.close()
    res = discover_database(str(db), config=DiscoveryConfig(profile_mode="fast", sample_size=5000))
    by_name = {t.name: t for t in res.tables}
    assert by_name["big"].fully_profiled is False  # fast mode caps the sample at 1000 rows
    assert by_name["small"].fully_profiled is True


# 5. Inferred (non-declared) relationships warn instead of failing `dbt build`
def test_inferred_relationship_tests_are_warn_severity(tmp_path):
    rels = [
        RelationshipInfo(source_table="main.orders", source_column="cust_id", target_table="main.customers", target_column="cust_id", kind="inferred_name_and_values", confidence=0.9),
    ]
    root = tmp_path / "dbt"
    export_dbt_project(_result([_customers(), _orders(explicit_fk=False)], rels), root)

    def _rel_tests(doc: dict, container: str, owner: str) -> list[dict]:
        for item in doc[container]:
            for t in item.get("tables", [item]):
                if t["name"] == owner:
                    col = next(c for c in t["columns"] if c["name"] == "cust_id")
                    return [x["relationships"] for x in col.get("data_tests", []) if isinstance(x, dict) and "relationships" in x]
        return []

    src_rel = _rel_tests(yaml.safe_load(_read(root, "models", "staging", "sources.yml")), "sources", "orders")
    slv_rel = _rel_tests(yaml.safe_load(_read(root, "models", "silver", "_slv_models.yml")), "models", "slv_orders")
    assert src_rel and src_rel[0]["config"] == {"severity": "warn"}
    assert slv_rel and slv_rel[0]["config"] == {"severity": "warn"}

    # Declared FKs keep default (error) severity
    explicit = [r.model_copy(update={"kind": "explicit_fk", "confidence": 1.0}) for r in rels]
    root2 = tmp_path / "dbt2"
    export_dbt_project(_result([_customers(), _orders()], explicit), root2)
    slv_rel2 = _rel_tests(yaml.safe_load(_read(root2, "models", "silver", "_slv_models.yml")), "models", "slv_orders")
    assert slv_rel2 and "config" not in slv_rel2[0]


# 6. Fact-mart joins only onto keys whose uniqueness the database enforces
def test_fact_mart_does_not_join_on_sample_only_pk_candidate(tmp_path):
    rels = [
        RelationshipInfo(source_table="main.orders", source_column="cust_id", target_table="main.customers", target_column="cust_id", kind="inferred_name_and_values", confidence=0.95),
    ]
    root = tmp_path / "dbt"
    export_dbt_project(_result([_customers(pk=False), _orders(explicit_fk=False)], rels), root)
    assert not (root / "models" / "gold" / "fct_orders.sql").exists()

    root2 = tmp_path / "dbt2"
    export_dbt_project(_result([_customers(pk=True), _orders(explicit_fk=False)], rels), root2)
    assert "ref('slv_customers')" in _read(root2, "models", "gold", "fct_orders.sql")


# 7. loaded_at_field quoting is chosen per dbt target at run time
def test_loaded_at_field_quoting_is_target_aware():
    tbl = TableInfo(
        schema_name="main",
        name="accounts",
        full_name="main.accounts",
        row_count=10,
        recommendations=TableRecommendations(
            watermark_candidates=[WatermarkCandidate(column="Updated At", kind="updated_at", confidence="high", reason="ts")]
        ),
        columns=[ColumnInfo(name="Updated At", raw_type="TIMESTAMP", canonical_type="timestamp")],
    )
    doc = yaml.safe_load(render_dbt_sources_yaml(_result([tbl])))
    field = doc["sources"][0]["tables"][0]["loaded_at_field"]
    assert "{% if target.type in [" in field
    assert "'databricks'" in field and "'bigquery'" in field
    assert "`Updated At`{% else %}\"Updated At\"{% endif %}" in field


# 8 + 9. Incremental strategy resolved per target; Databricks yyyymmdd parse avoids TRY_TO_DATE
def test_incremental_strategy_is_target_aware_and_databricks_yyyymmdd_macro(tmp_path):
    tbl = TableInfo(
        schema_name="main",
        name="wo",
        full_name="main.wo",
        row_count=10,
        primary_key=["id"],
        recommendations=TableRecommendations(
            entity_role="fact",
            ingestion_strategy="incremental_merge",
            watermark_candidates=[WatermarkCandidate(column="updated_at", kind="updated_at", confidence="high", reason="ts")],
        ),
        columns=[
            ColumnInfo(name="id", raw_type="INT", canonical_type="integer", is_primary_key=True),
            ColumnInfo(name="updated_at", raw_type="TIMESTAMP", canonical_type="timestamp"),
        ],
    )
    root = tmp_path / "dbt"
    export_dbt_project(_result([tbl]), root)
    sql = _read(root, "models", "silver", "slv_wo.sql")
    assert "incremental_strategy=('merge' if target.type in ['databricks', 'snowflake'] else 'delete+insert')" in sql

    macros = render_dbt_macros_sql()
    assert "TRY_TO_DATE({{ s }}, 'yyyyMMdd')" not in macros
    assert "CAST(TRY_TO_TIMESTAMP({{ s }}, 'yyyyMMdd') AS DATE)" in macros
    assert "TRY_TO_DATE({{ s }}, 'YYYYMMDD')" in macros  # Snowflake branch unchanged
