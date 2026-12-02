"""Tests for Full dbt Project Generator (dbt_project.yml, profiles, macros, staging, incremental Silver & Gold)."""

from __future__ import annotations

import re
from pathlib import Path

import duckdb
import sqlglot
import yaml
from typer.testing import CliRunner

from tick import DiscoveryConfig, discover_database
from tick.cli import app
from tick.demo import (
    create_demo_database,
    create_files_demo_landing_zone,
    create_manufacturing_demo_database,
)
from tick.exporters import (
    export_dbt_project,
    render_dbt_macros_sql,
    render_dbt_packages_yml,
    render_dbt_profiles_yml,
    render_dbt_project_yml,
    render_html_report,
)
from tick.models import (
    ColumnInfo,
    ColumnProfile,
    DatabaseOverview,
    DiscoveryResult,
    ForeignKeyInfo,
    HierarchyInfo,
    LegacyDateEncoding,
    PiiFinding,
    RelationshipInfo,
    TableInfo,
    TableRecommendations,
    TelemetryProfile,
    ValueFrequency,
    WatermarkCandidate,
)

runner = CliRunner()


def _validate_dbt_project_graph(dbt_root: Path) -> dict[str, Path]:
    """Validate YAML syntax, unique model filenames, and zero dangling source()/ref() calls."""
    # Parse every YAML file in the project
    for yml_path in dbt_root.rglob("*.yml"):
        parsed = yaml.safe_load(yml_path.read_text(encoding="utf-8"))
        assert isinstance(parsed, dict), f"Invalid YAML root in {yml_path}"
    prof = yaml.safe_load((dbt_root / "profiles.yml.example").read_text(encoding="utf-8"))
    assert isinstance(prof, dict)

    sources_doc = yaml.safe_load((dbt_root / "models" / "staging" / "sources.yml").read_text(encoding="utf-8"))
    valid_sources: set[tuple[str, str]] = set()
    for src in sources_doc.get("sources", []):
        for tbl in src.get("tables", []):
            valid_sources.add((src["name"], tbl["name"]))

    # Collect all .sql models and verify globally unique model names
    models_by_name: dict[str, Path] = {}
    for sql_path in (dbt_root / "models").rglob("*.sql"):
        stem = sql_path.stem
        assert stem not in models_by_name, f"Duplicate dbt model name: {stem}"
        models_by_name[stem] = sql_path

    # Check every {{ source(...) }} and {{ ref(...) }} in SQL files
    src_re = re.compile(r"source\(\s*'((?:\\'|[^'])+)'\s*,\s*'((?:\\'|[^'])+)'\s*\)")
    ref_re = re.compile(r"ref\(\s*'((?:\\'|[^'])+)'\s*\)")

    for stem, sql_path in models_by_name.items():
        text = sql_path.read_text(encoding="utf-8")
        for s_name, t_name in src_re.findall(text):
            s_unesc = s_name.replace("\\'", "'").replace("\\\\", "\\")
            t_unesc = t_name.replace("\\'", "'").replace("\\\\", "\\")
            assert (s_unesc, t_unesc) in valid_sources, f"{stem} references missing source ({s_unesc}, {t_unesc})"
        for r_name in ref_re.findall(text):
            r_unesc = r_name.replace("\\'", "'").replace("\\\\", "\\")
            assert r_unesc in models_by_name, f"{stem} references missing model {r_unesc}"

    # Check every ref(...) inside _slv_models.yml and _gold_models.yml
    for yml_path in (dbt_root / "models").rglob("_*_models.yml"):
        doc = yaml.safe_load(yml_path.read_text(encoding="utf-8"))
        for m in doc.get("models", []):
            assert m["name"] in models_by_name, f"{yml_path} documents missing model {m['name']}"
            for col in m.get("columns", []):
                for dt in col.get("data_tests", []):
                    if isinstance(dt, dict) and "relationships" in dt:
                        to_str = dt["relationships"]["to"]
                        for r_name in ref_re.findall(to_str):
                            assert r_name in models_by_name, f"Dangling relationship ref {r_name} in {yml_path}"

    return models_by_name


def _compile_dbt_sql_for_duckdb(sql_text: str, source_schema_map: dict[str, str]) -> str:
    """Expand tick dbt Jinja blocks & macros into executable DuckDB SQL for live execution tests."""
    out = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql_text, flags=re.S)
    # Strip incremental predicate block for full-refresh execution
    out = re.sub(r"\{%\s*if\s+is_incremental\(\)\s*%\}.*?\{%\s*endif\s*%\}", "", out, flags=re.S)

    def _quote(val: str) -> str:
        return '"' + val.replace('"', '""') + '"'

    out = re.sub(
        r"\{\{\s*adapter\.quote\(\s*'((?:\\'|[^'])+)'\s*\)\s*\}\}",
        lambda m: _quote(m.group(1).replace("\\'", "'")),
        out,
    )
    out = re.sub(
        r"\{\{\s*source\(\s*'((?:\\'|[^'])+)'\s*,\s*'((?:\\'|[^'])+)'\s*\)\s*\}\}",
        lambda m: f"{_quote(source_schema_map[m.group(1)])}.{_quote(m.group(2).replace(chr(92) + chr(39), chr(39)))}",
        out,
    )
    out = re.sub(
        r"\{\{\s*ref\(\s*'((?:\\'|[^'])+)'\s*\)\s*\}\}",
        lambda m: _quote(m.group(1)),
        out,
    )
    out = re.sub(
        r"\{\{\s*var\(\s*'[^']+'\s*,\s*([^)]+?)\s*\)\s*\}\}",
        lambda m: m.group(1).strip(),
        out,
    )
    # Expand tick_* macros to DuckDB SQL
    out = re.sub(
        r"\{\{\s*tick_as_string\(\s*'([^']+)'\s*\)\s*\}\}",
        lambda m: f"CAST({m.group(1)} AS VARCHAR)",
        out,
    )
    out = re.sub(
        r"\{\{\s*tick_as_double\(\s*'([^']+)'\s*\)\s*\}\}",
        lambda m: f"CAST({m.group(1)} AS DOUBLE)",
        out,
    )
    out = re.sub(
        r"\{\{\s*tick_as_double\(\s*'r\.extended_qty \* '\s*~\s*'([^']+)'\s*\)\s*\}\}",
        lambda m: f"CAST(r.extended_qty * {m.group(1)} AS DOUBLE)",
        out,
    )
    out = re.sub(
        r"\{\{\s*tick_pad_hhmmss\(\s*'([^']+)'\s*,\s*is_decimal=(true|false)\s*\)\s*\}\}",
        lambda m: f"LPAD(CAST({m.group(1)} AS VARCHAR), 6, '0')",
        out,
    )
    out = re.sub(
        r"\{\{\s*tick_parse_yyyymmdd\(\s*'([^']+)'\s*,\s*is_decimal=(true|false)\s*\)\s*\}\}",
        lambda m: f"CAST(TRY_STRPTIME(CAST({m.group(1)} AS VARCHAR), '%Y%m%d') AS DATE)",
        out,
    )
    out = re.sub(
        r"\{\{\s*tick_parse_yyyymmdd_ts\(\s*'([^']+)'\s*,\s*'([^']+)'\s*,\s*date_is_decimal=(true|false)\s*,\s*time_is_decimal=(true|false)\s*\)\s*\}\}",
        lambda m: f"TRY_STRPTIME(CAST({m.group(1)} AS VARCHAR) || LPAD(CAST({m.group(2)} AS VARCHAR), 6, '0'), '%Y%m%d%H%M%S')",
        out,
    )
    out = re.sub(
        r"\{\{\s*tick_array_1\(\s*'([^']+)'\s*\)\s*\}\}",
        lambda m: f"LIST_VALUE(CAST({m.group(1)} AS VARCHAR))",
        out,
    )
    out = re.sub(
        r"\{\{\s*tick_array_2\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)\s*\}\}",
        lambda m: f"LIST_VALUE(CAST({m.group(1)} AS VARCHAR), CAST({m.group(2)} AS VARCHAR))",
        out,
    )
    out = re.sub(
        r"\{\{\s*tick_array_append\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)\s*\}\}",
        lambda m: f"LIST_APPEND({m.group(1)}, CAST({m.group(2)} AS VARCHAR))",
        out,
    )
    out = re.sub(
        r"\{\{\s*tick_array_contains\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)\s*\}\}",
        lambda m: f"LIST_CONTAINS({m.group(1)}, CAST({m.group(2)} AS VARCHAR))",
        out,
    )
    out = re.sub(
        r"\{\{\s*tick_array_join\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)\s*\}\}",
        lambda m: f"ARRAY_TO_STRING({m.group(1)}, '{m.group(2)}')",
        out,
    )
    return out.strip()


def test_manufacturing_full_dbt_project_and_live_duckdb_execution(tmp_path):
    db_path = create_manufacturing_demo_database(tmp_path / "ohio.duckdb", plant_variant="plant_ohio")
    res = discover_database(
        str(db_path),
        config=DiscoveryConfig(
            target_platform="both",
            skip_empty_tables=True,
            databricks_catalog="mfg_prod",
            databricks_schema="bronze_ohio",
            snowflake_database="MFG_PROD",
            snowflake_schema="BRONZE_OHIO",
            snowflake_warehouse="ETL_WH",
        ),
    )

    dbt_root = tmp_path / "dbt_mfg"
    written = export_dbt_project(res, dbt_root)
    assert len(written) >= 20

    # 1. Validate project graph, YAML files, and zero dangling refs/sources
    models = _validate_dbt_project_graph(dbt_root)
    proj = yaml.safe_load((dbt_root / "dbt_project.yml").read_text(encoding="utf-8"))
    assert proj["model-paths"] == ["models"]
    assert proj["macro-paths"] == ["macros"]
    assert proj["vars"]["tick_opc_good_threshold"] == 192

    profiles = yaml.safe_load((dbt_root / "profiles.yml.example").read_text(encoding="utf-8"))
    p_entry = next(iter(profiles.values()))
    assert set(p_entry["outputs"].keys()) == {"databricks", "snowflake", "dev_duckdb"}
    assert "env_var('DATABRICKS_TOKEN')" in p_entry["outputs"]["databricks"]["token"]
    assert "env_var('SNOWFLAKE_PASSWORD')" in p_entry["outputs"]["snowflake"]["password"]

    # 2. Verify Silver incremental merge, legacy dates, OT quality filter, and reserved word quoting
    wo_slv = (dbt_root / "models" / "silver" / "slv_work_orders.sql").read_text(encoding="utf-8")
    assert "materialized='incremental'" in wo_slv
    assert "incremental_strategy=('merge' if target.type in ['databricks', 'snowflake'] else 'delete+insert')" in wo_slv
    assert "is_incremental()" in wo_slv
    assert "row_number() over (" in wo_slv
    assert "adapter.quote('order')" in wo_slv  # "Order #" -> reserved word `order` quoted safely!

    aufk_slv = (dbt_root / "models" / "silver" / "slv_production_order_master.sql").read_text(encoding="utf-8")
    assert "tick_parse_yyyymmdd_ts('erdat', 'erzet'" in aufk_slv
    assert "tick_parse_yyyymmdd('aedat'" in aufk_slv

    hist_slv = (dbt_root / "models" / "silver" / "slv_historian_tags.sql").read_text(encoding="utf-8")
    assert "tick_opc_good_threshold" in hist_slv
    assert "materialized='incremental'" in hist_slv

    # 3. Verify Silver _slv_models.yml tests & PII/governance safety
    slv_yml = yaml.safe_load((dbt_root / "models" / "silver" / "_slv_models.yml").read_text(encoding="utf-8"))
    slv_by_name = {m["name"]: m for m in slv_yml["models"]}
    wo_cols = {c["name"]: c for c in slv_by_name["slv_work_orders"]["columns"]}
    # Safe enum status gets accepted_values; sensitive/PII columns never do!
    assert any(isinstance(t, dict) and "accepted_values" in t for t in wo_cols["status"].get("data_tests", []))
    assert wo_cols["cad_drawing_path"]["meta"]["governance_policies"]
    assert not any(isinstance(t, dict) and "accepted_values" in t for t in wo_cols["cad_drawing_path"].get("data_tests", []))

    # 4. Verify Gold recursive BOM & OT hourly rollup models exist
    assert "gold_bill_of_materials_exploded" in models
    assert "gold_historian_tags_hourly" in models
    assert "gold_plc_press_telemetry_hourly" in models
    bom_sql = models["gold_bill_of_materials_exploded"].read_text(encoding="utf-8")
    assert "with recursive hierarchy_edges (" in bom_sql
    assert "is not distinct from" in bom_sql
    assert "tick_array_contains" in bom_sql
    assert "extended_qty" in bom_sql

    # 5. LIVE DUCKDB EXECUTION: run Staging -> Silver -> Gold BOM + Gold OT Hourly against real demo DB!
    sources_doc = yaml.safe_load((dbt_root / "models" / "staging" / "sources.yml").read_text(encoding="utf-8"))
    src_schema_map = {s["name"]: s["schema"] for s in sources_doc["sources"]}

    con = duckdb.connect(str(db_path), read_only=False)
    try:
        # Execute Staging views
        for stg_path in sorted((dbt_root / "models" / "staging").glob("*.sql")):
            compiled = _compile_dbt_sql_for_duckdb(stg_path.read_text(encoding="utf-8"), src_schema_map)
            assert sqlglot.parse_one(compiled, read="duckdb") is not None
            con.execute(f'CREATE OR REPLACE VIEW "{stg_path.stem}" AS {compiled}')

        # Execute Silver tables
        for slv_path in sorted((dbt_root / "models" / "silver").glob("*.sql")):
            compiled = _compile_dbt_sql_for_duckdb(slv_path.read_text(encoding="utf-8"), src_schema_map)
            assert sqlglot.parse_one(compiled, read="duckdb") is not None
            con.execute(f'CREATE OR REPLACE TABLE "{slv_path.stem}" AS {compiled}')

        # Verify legacy ERDAT+ERZET timestamp parsed to non-null TIMESTAMP in Silver!
        parsed_cnt = con.execute("SELECT COUNT(*) FROM slv_production_order_master WHERE erdat_ts IS NOT NULL").fetchone()[0]
        assert parsed_cnt > 0
        # Verify OT bad quality rows (< 192) were filtered out in Silver!
        bad_left = con.execute("SELECT COUNT(*) FROM slv_historian_tags WHERE quality_code < 192").fetchone()[0]
        assert bad_left == 0
        good_kept = con.execute("SELECT COUNT(*) FROM slv_historian_tags").fetchone()[0]
        assert good_kept > 0

        # Execute Gold tables (BOM recursive explosion + OT hourly rollups!)
        for gold_path in sorted((dbt_root / "models" / "gold").glob("*.sql")):
            compiled = _compile_dbt_sql_for_duckdb(gold_path.read_text(encoding="utf-8"), src_schema_map)
            assert sqlglot.parse_one(compiled, read="duckdb") is not None
            con.execute(f'CREATE OR REPLACE TABLE "{gold_path.stem}" AS {compiled}')

        bom_rows = con.execute(
            "SELECT MAX(depth), COUNT(*), SUM(extended_qty) FROM gold_bill_of_materials_exploded"
        ).fetchone()
        assert bom_rows[0] >= 2  # Multi-level recursion exploded!
        assert bom_rows[1] >= 5
        assert bom_rows[2] and bom_rows[2] > 0

        hourly_rows = con.execute("SELECT COUNT(*) FROM gold_historian_tags_hourly").fetchone()[0]
        assert hourly_rows > 0
    finally:
        con.close()


def test_ecommerce_dbt_star_schema_fact_mart_and_live_execution(tmp_path):
    db_path = create_demo_database(tmp_path / "ecom.duckdb")
    res = discover_database(str(db_path), config=DiscoveryConfig(target_platform="snowflake"))

    dbt_root = tmp_path / "dbt_ecom"
    export_dbt_project(res, dbt_root)
    models = _validate_dbt_project_graph(dbt_root)

    # Snowflake target mode checks
    proj = yaml.safe_load((dbt_root / "dbt_project.yml").read_text(encoding="utf-8"))
    p_name = proj["name"]
    assert proj["models"][p_name]["silver"]["+schema"] == "SILVER"
    assert "+file_format" not in proj["models"][p_name]["silver"]
    profiles = yaml.safe_load((dbt_root / "profiles.yml.example").read_text(encoding="utf-8"))
    assert profiles[p_name]["target"] == "snowflake"
    assert "databricks" not in profiles[p_name]["outputs"]

    # Silver relationships test points to ref('slv_customers')
    slv_yml = yaml.safe_load((dbt_root / "models" / "silver" / "_slv_models.yml").read_text(encoding="utf-8"))
    orders_m = next(m for m in slv_yml["models"] if m["name"] == "slv_orders")
    cust_id_col = next(c for c in orders_m["columns"] if c["name"] == "customer_id")
    assert any(
        isinstance(t, dict)
        and "relationships" in t
        and t["relationships"]["to"] == "ref('slv_customers')"
        for t in cust_id_col.get("data_tests", [])
    )

    # Gold enriched fact mart joins customers and strips PII (email/phone/ssn)
    assert "fct_orders" in models
    fct_sql = models["fct_orders"].read_text(encoding="utf-8")
    assert "ref('slv_orders')" in fct_sql
    assert "ref('slv_customers')" in fct_sql
    assert "email" not in fct_sql
    assert "ssn" not in fct_sql

    # Live DuckDB execution of full Staging -> Silver -> Gold fct_orders pipeline!
    sources_doc = yaml.safe_load((dbt_root / "models" / "staging" / "sources.yml").read_text(encoding="utf-8"))
    src_schema_map = {s["name"]: s["schema"] for s in sources_doc["sources"]}
    con = duckdb.connect(str(db_path), read_only=False)
    try:
        for layer in ("staging", "silver", "gold"):
            layer_dir = dbt_root / "models" / layer
            if not layer_dir.exists():
                continue
            for p in sorted(layer_dir.glob("*.sql")):
                compiled = _compile_dbt_sql_for_duckdb(p.read_text(encoding="utf-8"), src_schema_map)
                obj_type = "VIEW" if layer == "staging" else "TABLE"
                con.execute(f'CREATE OR REPLACE {obj_type} "{p.stem}" AS {compiled}')
        raw_cnt = con.execute("SELECT COUNT(*) FROM main.orders").fetchone()[0]
        fct_cnt = con.execute("SELECT COUNT(*) FROM fct_orders").fetchone()[0]
        assert fct_cnt == raw_cnt  # Zero Cartesian fan-out!
    finally:
        con.close()


def test_dbt_edge_cases_composite_pk_unpaired_hhmmss_empty_db_cli_and_html(tmp_path):
    # 1. Empty database (0 base tables) produces valid project without crashing
    empty_res = DiscoveryResult(
        config=DiscoveryConfig(target_platform="databricks"),
        overview=DatabaseOverview(
            dialect="postgresql",
            driver="psycopg",
            database_name="empty_db",
            sanitized_url="postgresql://empty_db",
            discovered_at="2026-01-01T00:00:00Z",
            duration_seconds=0.1,
        ),
        tables=[],
    )
    empty_root = tmp_path / "dbt_empty"
    export_dbt_project(empty_res, empty_root)
    assert (empty_root / "dbt_project.yml").exists()
    assert (empty_root / "profiles.yml.example").exists()
    assert (empty_root / "macros" / "tick_platform_macros.sql").exists()
    assert yaml.safe_load((empty_root / "models" / "staging" / "sources.yml").read_text(encoding="utf-8"))["sources"] == []

    # 2. Composite PK + composite FK + unpaired HHMMSS + reserved keyword column
    t_dim = TableInfo(
        schema_name="sap",
        name="MARA",
        full_name="sap.MARA",
        semantic_name="material_master",
        row_count=50,
        primary_key=["MANDT", "MATNR"],
        recommendations=TableRecommendations(entity_role="dimension", ingestion_strategy="full_refresh"),
        columns=[
            ColumnInfo(name="MANDT", raw_type="VARCHAR(3)", canonical_type="string", is_primary_key=True, nullable=False),
            ColumnInfo(name="MATNR", raw_type="VARCHAR(18)", canonical_type="string", is_primary_key=True, nullable=False),
            ColumnInfo(name="MTART", raw_type="VARCHAR(4)", canonical_type="string"),
        ],
    )
    t_fact = TableInfo(
        schema_name="sap",
        name="orders",
        full_name="sap.orders",
        row_count=100,
        primary_key=["MANDT", "order_id"],
        foreign_keys=[
            ForeignKeyInfo(
                constrained_columns=["MANDT", "MATNR"],
                referred_schema="sap",
                referred_table="MARA",
                referred_columns=["MANDT", "MATNR"],
            )
        ],
        recommendations=TableRecommendations(
            entity_role="fact",
            ingestion_strategy="incremental_merge",
            watermark_candidates=[
                WatermarkCandidate(column="updated_at", kind="updated_at", confidence="high", reason="ts")
            ],
        ),
        columns=[
            ColumnInfo(name="MANDT", raw_type="VARCHAR(3)", canonical_type="string", is_primary_key=True, nullable=False),
            ColumnInfo(name="order_id", raw_type="INT", canonical_type="integer", is_primary_key=True, nullable=False),
            ColumnInfo(name="MATNR", raw_type="VARCHAR(18)", canonical_type="string", is_foreign_key=True),
            ColumnInfo(name="updated_at", raw_type="TIMESTAMP", canonical_type="timestamp"),
            ColumnInfo(
                name="shift_tm",
                raw_type="INT",
                canonical_type="integer",
                profile=ColumnProfile(
                    legacy_date=LegacyDateEncoding(
                        encoding="hhmmss",
                        confidence="high",
                        sample_match_rate=1.0,
                        paired_column=None,
                        spark_expression="x",
                    )
                ),
            ),
        ],
    )
    comp_res = DiscoveryResult(
        config=DiscoveryConfig(target_platform="databricks"),
        overview=DatabaseOverview(
            dialect="postgresql",
            driver="psycopg",
            database_name="sap_comp",
            sanitized_url="postgresql://sap_comp",
            discovered_at="2026-01-01T00:00:00Z",
            duration_seconds=0.1,
            schema_count=1,
            table_count=2,
            column_count=8,
        ),
        tables=[t_dim, t_fact],
    )
    comp_root = tmp_path / "dbt_comp"
    export_dbt_project(comp_res, comp_root)
    models = _validate_dbt_project_graph(comp_root)

    # Composite PK -> unique_key=['mandt', 'order_id'] + dbt_utils.unique_combination_of_columns!
    orders_slv = models["slv_orders"].read_text(encoding="utf-8")
    assert "unique_key=['mandt', 'order_id']" in orders_slv
    assert "tick_pad_hhmmss('shift_tm'" in orders_slv
    assert "tick_parse_yyyymmdd(" not in orders_slv

    slv_yml = yaml.safe_load((comp_root / "models" / "silver" / "_slv_models.yml").read_text(encoding="utf-8"))
    orders_meta = next(m for m in slv_yml["models"] if m["name"] == "slv_orders")
    assert orders_meta["data_tests"] == [
        {"dbt_utils.unique_combination_of_columns": {"combination_of_columns": ["mandt", "order_id"]}}
    ]

    # Gold fact mart preserves compound composite FK join (AND predicate!)
    fct_sql = models["fct_orders"].read_text(encoding="utf-8")
    assert "f.mandt = d_material_master.mandt and f.matnr = d_material_master.matnr" in fct_sql

    # 3. File lake CLI --dbt-dir + HTML report dbt_project.yml preview tab
    lake_dir = create_files_demo_landing_zone(tmp_path / "lake")
    dbt_cli_out = tmp_path / "dbt_cli"
    cli_res = runner.invoke(app, ["discover", str(lake_dir), "--dbt-dir", str(dbt_cli_out), "--quiet"])
    assert cli_res.exit_code == 0
    _validate_dbt_project_graph(dbt_cli_out)

    html_text = render_html_report(discover_database(str(lake_dir)))
    assert "dbt_project.yml" in html_text
    assert render_dbt_project_yml(comp_res)
    assert render_dbt_profiles_yml(comp_res)
    assert render_dbt_packages_yml(comp_res)
    assert "tick_parse_julian_cyyddd" in render_dbt_macros_sql()


def test_round10_dbt_review_fixes_multi_dialect_quoting_macros_and_edge_cases(tmp_path):
    """Regression suite covering all Round-10 dbt pre-push code review findings."""
    # 1. Reserved hierarchy keys (`key` -> `group`), reserved qty (`value`), reserved PK (`order`),
    #    paired legacy date where ONLY one side is reserved (`end` + `erzet`), float legacy date,
    #    sampled table (no accepted_values), incremental_append strictly > watermark, and PII-only fact mart!
    t_hier = TableInfo(
        schema_name="main",
        name="bom_reserved",
        full_name="main.bom_reserved",
        row_count=10,
        hierarchy=HierarchyInfo(
            pattern="bom",
            parent_column="key",
            child_column="group",
            reason="reserved cols",
        ),
        columns=[
            ColumnInfo(name="key", raw_type="VARCHAR(20)", canonical_type="string"),
            ColumnInfo(name="group", raw_type="VARCHAR(20)", canonical_type="string"),
            ColumnInfo(name="qty_per", raw_type="DECIMAL(10, 2)", canonical_type="decimal"),
        ],
    )
    t_merge = TableInfo(
        schema_name="main",
        name="orders_reserved",
        full_name="main.orders_reserved",
        row_count=50000,  # > sample_size=5000 -> must NOT emit accepted_values!
        primary_key=["Order #"],
        recommendations=TableRecommendations(
            entity_role="fact",
            ingestion_strategy="incremental_merge",
            watermark_candidates=[WatermarkCandidate(column="updated_at", kind="updated_at", confidence="high", reason="ts")],
        ),
        columns=[
            ColumnInfo(name="Order #", raw_type="INT", canonical_type="integer", is_primary_key=True, nullable=False),
            ColumnInfo(name="updated_at", raw_type="TIMESTAMP", canonical_type="timestamp"),
            ColumnInfo(
                name="end",
                raw_type="DOUBLE",
                canonical_type="float",
                profile=ColumnProfile(
                    legacy_date=LegacyDateEncoding(
                        encoding="yyyymmdd_int",
                        confidence="high",
                        sample_match_rate=1.0,
                        paired_column="erzet",
                        spark_expression="x",
                    )
                ),
            ),
            ColumnInfo(
                name="erzet",
                raw_type="INT",
                canonical_type="integer",
                profile=ColumnProfile(
                    legacy_date=LegacyDateEncoding(
                        encoding="hhmmss",
                        confidence="high",
                        sample_match_rate=1.0,
                        paired_column="end",
                        spark_expression="x",
                    )
                ),
            ),
            ColumnInfo(
                name="status",
                raw_type="VARCHAR(20)",
                canonical_type="string",
                profile=ColumnProfile(
                    cardinality_class="low",
                    distinct_count=2,
                    null_rate=0.0,
                    top_values=[
                        ValueFrequency(value="OPEN", count=2500, rate=0.5),
                        ValueFrequency(value="CLOSED", count=2500, rate=0.5),
                    ],
                ),
            ),
        ],
    )
    t_append = TableInfo(
        schema_name="main",
        name="sensor_stream",
        full_name="main.sensor_stream",
        row_count=200,
        telemetry_profile=TelemetryProfile(
            pattern="narrow_historian_eav",
            tag_column="tag_id",
            timestamp_column="recorded_at",
            value_columns=["value"],
            quality_column="quality_code",
        ),
        recommendations=TableRecommendations(
            entity_role="event_log",
            ingestion_strategy="incremental_append",
            watermark_candidates=[WatermarkCandidate(column="recorded_at", kind="event_timestamp", confidence="high", reason="ts")],
        ),
        columns=[
            ColumnInfo(name="tag_id", raw_type="VARCHAR(20)", canonical_type="string"),
            ColumnInfo(name="recorded_at", raw_type="TIMESTAMP", canonical_type="timestamp"),
            ColumnInfo(name="value", raw_type="DOUBLE", canonical_type="float"),
            ColumnInfo(name="quality_code", raw_type="INT", canonical_type="integer"),
        ],
    )
    t_dim_user = TableInfo(
        schema_name="main",
        name="users",
        full_name="main.users",
        row_count=10,
        primary_key=["user_id"],
        columns=[
            ColumnInfo(name="user_id", raw_type="INT", canonical_type="integer", is_primary_key=True),
            ColumnInfo(
                name="email",
                raw_type="VARCHAR(100)",
                canonical_type="string",
                profile=ColumnProfile(pii_findings=[PiiFinding(category="email", confidence="high", score=0.95)]),
            ),
        ],
    )
    # Fact table whose ONLY columns are PII + binary -> must NOT emit `select f.*` leaking PII!
    t_pii_only = TableInfo(
        schema_name="main",
        name="pii_audit",
        full_name="main.pii_audit",
        row_count=10,
        foreign_keys=[
            ForeignKeyInfo(
                constrained_columns=["user_email"],
                referred_schema="main",
                referred_table="users",
                referred_columns=["user_id"],
            )
        ],
        columns=[
            ColumnInfo(
                name="user_email",
                raw_type="VARCHAR(100)",
                canonical_type="string",
                profile=ColumnProfile(pii_findings=[PiiFinding(category="email", confidence="high", score=0.95)]),
            ),
            ColumnInfo(name="raw_blob", raw_type="BLOB", canonical_type="binary"),
        ],
    )

    res = DiscoveryResult(
        config=DiscoveryConfig(target_platform="both", sample_size=5000),
        overview=DatabaseOverview(
            dialect="mysql",
            driver="pymysql",
            database_name="edge_dbt",
            sanitized_url="mysql://edge_dbt",
            discovered_at="2026-01-01T00:00:00Z",
            duration_seconds=0.1,
            schema_count=1,
            table_count=5,
            column_count=16,
        ),
        tables=[t_hier, t_merge, t_append, t_dim_user, t_pii_only],
        relationships=[
            RelationshipInfo(
                source_table="main.pii_audit",
                source_column="user_email",
                target_table="main.users",
                target_column="user_id",
                kind="explicit_fk",
                confidence=1.0,
            )
        ],
    )

    # A. Databricks target (target_platform="both" -> no +file_format: delta leak!)
    dbt_both = tmp_path / "dbt_both"
    export_dbt_project(res, dbt_both)
    models = _validate_dbt_project_graph(dbt_both)
    proj = yaml.safe_load((dbt_both / "dbt_project.yml").read_text(encoding="utf-8"))
    assert "+file_format" not in proj["models"][proj["name"]]["silver"]

    # Reserved staging columns quoted cleanly via adapter.quote() (not raw MySQL backticks!)
    stg_orders = models["stg_main__orders_reserved"].read_text(encoding="utf-8")
    assert "`Order #`" not in stg_orders
    assert "{{ adapter.quote('Order #') }} as {{ adapter.quote('order') }}" in stg_orders
    stg_sensor = models["stg_main__sensor_stream"].read_text(encoding="utf-8")
    assert "{{ adapter.quote('value') }}" in stg_sensor

    # Silver merge uses adapter.quote('order') in unique_key, liquid_clustered_by (not cluster_by!),
    # NULLS LAST in dedup, independent quoting on end + erzet, and date_is_decimal=true for float!
    slv_orders = models["slv_orders_reserved"].read_text(encoding="utf-8")
    assert "unique_key=adapter.quote('order')" in slv_orders
    assert "desc nulls last" in slv_orders
    assert "tick_parse_yyyymmdd_ts(adapter.quote('end'), 'erzet', date_is_decimal=true, time_is_decimal=false)" in slv_orders

    # Sampled table (50k > 5k) omits accepted_values in _slv_models.yml
    slv_yml = yaml.safe_load((dbt_both / "models" / "silver" / "_slv_models.yml").read_text(encoding="utf-8"))
    orders_yml = next(m for m in slv_yml["models"] if m["name"] == "slv_orders_reserved")
    status_yml = next(c for c in orders_yml["columns"] if c["name"] == "status")
    assert not any(isinstance(t, dict) and "accepted_values" in t for t in status_yml.get("data_tests", []))

    # Incremental append uses strict > (not >=) to prevent duplicate boundary rows!
    slv_sensor = models["slv_sensor_stream"].read_text(encoding="utf-8")
    assert "where recorded_at > (select coalesce(max(recorded_at)" in slv_sensor

    # Gold hierarchy with reserved columns has ZERO nested `{{` inside `{{` and uses tick_as_double + child not null!
    gold_bom = models["gold_bom_reserved_exploded"].read_text(encoding="utf-8")
    assert "double precision" not in gold_bom.lower()
    assert "tick_as_double('e.qty_per')" in gold_bom
    assert "tick_as_double('r.extended_qty * ' ~ 'e.qty_per')" in gold_bom
    assert "tick_array_1('e.' ~ adapter.quote('group'))" in gold_bom
    assert "tick_array_2('e.' ~ adapter.quote('key'), 'e.' ~ adapter.quote('group'))" in gold_bom
    assert "where e.{{ adapter.quote('group') }} is not null" in gold_bom
    assert "'{{" not in gold_bom  # No nested Jinja inside string literal!

    # Gold OT hourly filters null timestamps so not_null test never falsely fails!
    gold_ot = models["gold_sensor_stream_hourly"].read_text(encoding="utf-8")
    assert "where recorded_at is not null" in gold_ot

    # PII-only fact mart was NOT emitted (no `select f.*` PII leak!)
    assert "fct_pii_audit" not in models

    # B. DuckDB target_dialect maps to dev_duckdb in profiles & uses delete+insert (not merge)
    prof_duck = yaml.safe_load(render_dbt_profiles_yml(res, target_dialect="duckdb"))
    assert next(iter(prof_duck.values()))["target"] == "dev_duckdb"
    dbt_duck = tmp_path / "dbt_duck"
    export_dbt_project(res, dbt_duck, target_dialect="duckdb")
    duck_slv = (dbt_duck / "models" / "silver" / "slv_orders_reserved.sql").read_text(encoding="utf-8")
    assert "else 'delete+insert')" in duck_slv
    assert "cluster_by" not in duck_slv and "liquid_clustered_by" not in duck_slv

    # C. Macro SQL checks across Snowflake/Databricks/DuckDB/Postgres
    macros = render_dbt_macros_sql()
    assert "TO_VARCHAR(CAST(TRUNC(" in macros  # Snowflake decimal scale fix
    assert "TRY_TO_DOUBLE(TO_VARCHAR(" in macros  # Snowflake numeric excel_serial fix
    assert "FLOOR(TRY_CAST(" in macros  # DuckDB/Databricks fractional excel_serial floor fix
    assert "LPAD(" in macros and "LENGTH(" in macros  # 5-digit 19xx cyyddd support
    assert "BETWEEN 1 AND 12" in macros  # Postgres SAP 00000000 sentinel guard

    # Live DuckDB check: fractional Excel serial 45321.75 floors to 2024-01-30 (NOT rounds to Jan 31!),
    # and 5-digit 19xx JDE Julian date 99365 parses to 1999-12-31!
    con = duckdb.connect(":memory:")
    try:
        d_excel = con.execute("SELECT DATE '1899-12-30' + CAST(FLOOR(TRY_CAST(45321.75 AS DOUBLE)) AS INTEGER)").fetchone()[0]
        assert str(d_excel) == "2024-01-30"
        d_jul = con.execute(
            "SELECT MAKE_DATE(TRY_CAST(SUBSTR(LPAD(CAST(99365 AS VARCHAR), 6, '0'), 1, 1) AS INTEGER) * 100 + 1900 + "
            "TRY_CAST(SUBSTR(LPAD(CAST(99365 AS VARCHAR), 6, '0'), 2, 2) AS INTEGER), 1, 1) + "
            "CAST(TRY_CAST(SUBSTR(LPAD(CAST(99365 AS VARCHAR), 6, '0'), 4, 3) AS INTEGER) - 1 AS INTEGER)"
        ).fetchone()[0]
        assert str(d_jul) == "1999-12-31"
    finally:
        con.close()

