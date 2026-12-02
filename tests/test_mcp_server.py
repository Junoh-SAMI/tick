"""Unit and subprocess stdio integration tests for the tick MCP server."""

from __future__ import annotations

import io
import json
import subprocess
import sys
from pathlib import Path

import pytest

from tick import DiscoveryConfig, TickMcpServer, discover_database
from tick.demo import create_demo_database, create_manufacturing_demo_database
from tick.exporters import export_json
from tick.mcp_server import LATEST_PROTOCOL_VERSION, build_mcp_client_config, parse_named_arg


@pytest.fixture(scope="module")
def plant_snapshots(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    """Create manufacturing + ecommerce DuckDB databases and unredacted snapshot.json files."""
    base = tmp_path_factory.mktemp("tick_mcp_plants")
    ohio_db = create_manufacturing_demo_database(base / "ohio.duckdb", plant_variant="plant_ohio")
    munich_db = create_manufacturing_demo_database(base / "munich.duckdb", plant_variant="plant_munich")
    ecom_db = create_demo_database(base / "ecom.duckdb")

    cfg = DiscoveryConfig(profile_mode="full", sample_size=1000, redact_pii=False, target_platform="both")
    ohio_res = discover_database(str(ohio_db), config=cfg)
    munich_res = discover_database(str(munich_db), config=cfg)
    ecom_res = discover_database(str(ecom_db), config=cfg)

    ohio_snap = export_json(ohio_res, base / "ohio" / "snapshot.json")
    munich_snap = export_json(munich_res, base / "munich" / "snapshot.json")
    ecom_snap = export_json(ecom_res, base / "ecom" / "snapshot.json")
    return {
        "ohio_db": ohio_db,
        "munich_db": munich_db,
        "ecom_db": ecom_db,
        "ohio_snap": ohio_snap,
        "munich_snap": munich_snap,
        "ecom_snap": ecom_snap,
    }


def _call_json(server: TickMcpServer, tool: str, args: dict | None = None) -> tuple[dict, bool]:
    res = server.call_tool(tool, args or {})
    text = res["content"][0]["text"]
    if res["isError"]:
        return {"error": text}, True
    return json.loads(text), False


def test_parse_named_arg():
    assert parse_named_arg("ohio=/tmp/snapshot.json") == ("ohio", "/tmp/snapshot.json")
    assert parse_named_arg("/tmp/snapshot.json") == (None, "/tmp/snapshot.json")
    assert parse_named_arg("postgresql://user:p=w@host/db") == (None, "postgresql://user:p=w@host/db")


def test_mcp_protocol_handshake_errors_and_notifications(plant_snapshots):
    server = TickMcpServer(allow_live_discovery=False)
    server.register_snapshot_file(plant_snapshots["ohio_snap"], name="ohio")

    # Initialize with supported version
    init_resp = server.handle_message(
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}}
    )
    assert init_resp is not None
    assert init_resp["result"]["protocolVersion"] == "2024-11-05"
    assert init_resp["result"]["serverInfo"]["name"] == "tick"
    assert "tools" in init_resp["result"]["capabilities"]
    assert "resources" in init_resp["result"]["capabilities"]
    assert "prompts" in init_resp["result"]["capabilities"]

    # Initialize with unknown version falls back to latest supported
    init_fallback = server.handle_message(
        {"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {"protocolVersion": "1999-01-01"}}
    )
    assert init_fallback["result"]["protocolVersion"] == LATEST_PROTOCOL_VERSION

    # Notification MUST NOT return a response
    assert server.handle_message({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None
    assert server._initialized is True

    # Ping
    ping_resp = server.handle_message({"jsonrpc": "2.0", "id": 3, "method": "ping"})
    assert ping_resp == {"jsonrpc": "2.0", "id": 3, "result": {}}

    # Unknown method -> -32601
    bad_method = server.handle_message({"jsonrpc": "2.0", "id": 4, "method": "nonexistent/method"})
    assert bad_method["error"]["code"] == -32601

    # Invalid request -> -32600
    bad_req = server.handle_message({"jsonrpc": "1.0", "id": 5, "method": "ping"})
    assert bad_req["error"]["code"] == -32600

    # Parse error in serve_stdio -> -32700 + valid ping on next line
    in_buf = io.StringIO("not-valid-json\n" + json.dumps({"jsonrpc": "2.0", "id": 6, "method": "ping"}) + "\n")
    out_buf = io.StringIO()
    server.serve_stdio(stdin=in_buf, stdout=out_buf)
    lines = [json.loads(line) for line in out_buf.getvalue().strip().splitlines()]
    assert lines[0]["error"]["code"] == -32700
    assert lines[1] == {"jsonrpc": "2.0", "id": 6, "result": {}}


def test_pii_and_governance_redaction_default_vs_allow_raw(plant_snapshots):
    # 1. Default: allow_raw_pii=False redacts PII on ecommerce snapshot even though snapshot was unredacted
    ecom_safe = TickMcpServer(allow_live_discovery=False, allow_raw_pii=False)
    ecom_safe.register_snapshot_file(plant_snapshots["ecom_snap"], name="ecom")

    ecom_gov, is_err = _call_json(ecom_safe, "get_governance_report")
    assert not is_err
    assert ecom_gov["pii_redaction_active"] is True
    assert len(ecom_gov["pii_columns"]) > 0

    pii_entry = ecom_gov["pii_columns"][0]
    tbl_detail, is_err = _call_json(
        ecom_safe, "describe_table", {"table": pii_entry["table"], "column_filter": pii_entry["column"]}
    )
    assert not is_err
    col = next(c for c in tbl_detail["columns"] if c["name"] == pii_entry["column"])
    for sv in col["profile"].get("sample_values", []):
        assert "REDACTED" in sv or "***" in sv

    # 2. Default redacts ITAR / commercial_sensitive governance values on manufacturing snapshot,
    #    while preserving plant_isolation_key values for filtering
    safe_server = TickMcpServer(allow_live_discovery=False, allow_raw_pii=False)
    safe_server.register_snapshot_file(plant_snapshots["ohio_snap"], name="ohio")
    gov_report, is_err = _call_json(safe_server, "get_governance_report")
    assert not is_err
    assert len(gov_report["governance_columns"]) > 0

    sens_gov = [
        g
        for g in gov_report["governance_columns"]
        if any(f["category"] in {"ip_or_export_controlled", "commercial_sensitive"} for f in g["findings"])
    ]
    assert sens_gov
    g_entry = sens_gov[0]
    g_tbl, is_err = _call_json(
        safe_server, "describe_table", {"table": g_entry["table"], "column_filter": g_entry["column"]}
    )
    assert not is_err
    g_col = next(c for c in g_tbl["columns"] if c["name"] == g_entry["column"])
    for sv in g_col["profile"].get("sample_values", []):
        assert "[REDACTED:" in sv

    plant_gov = [
        g
        for g in gov_report["governance_columns"]
        if any(f["category"] == "plant_isolation_key" for f in g["findings"])
    ]
    if plant_gov:
        p_entry = plant_gov[0]
        p_tbl, _ = _call_json(
            safe_server, "describe_table", {"table": p_entry["table"], "column_filter": p_entry["column"]}
        )
        p_col = next(c for c in p_tbl["columns"] if c["name"] == p_entry["column"])
        for sv in p_col["profile"].get("sample_values", []):
            assert "[REDACTED:" not in sv

    # 3. With allow_raw_pii=True, raw values remain intact
    raw_server = TickMcpServer(allow_live_discovery=False, allow_raw_pii=True)
    raw_server.register_snapshot_file(plant_snapshots["ohio_snap"], name="ohio")
    raw_tbl, _ = _call_json(
        raw_server, "describe_table", {"table": g_entry["table"], "column_filter": g_entry["column"]}
    )
    raw_col = next(c for c in raw_tbl["columns"] if c["name"] == g_entry["column"])
    assert any("[REDACTED:" not in sv for sv in raw_col["profile"].get("sample_values", []))


def test_locked_mode_blocks_live_discovery_and_file_loading(plant_snapshots):
    locked = TickMcpServer(allow_live_discovery=False)
    tool_names = {t["name"] for t in locked.list_tools()}
    assert "discover_source" not in tool_names
    assert "load_snapshot" not in tool_names

    err1, is_err1 = _call_json(locked, "discover_source", {"target": str(plant_snapshots["ohio_db"])})
    assert is_err1 is True
    assert "disabled" in err1["error"].lower()

    err2, is_err2 = _call_json(locked, "load_snapshot", {"path": str(plant_snapshots["ohio_snap"])})
    assert is_err2 is True
    assert "disabled" in err2["error"].lower()


def test_catalog_search_relationships_lineage_and_code_generation(plant_snapshots):
    server = TickMcpServer(allow_live_discovery=False)
    server.register_snapshot_file(plant_snapshots["ohio_snap"], name="ohio")

    # list_sources + get_overview
    srcs, is_err = _call_json(server, "list_sources")
    assert not is_err and srcs["count"] == 1
    ov, is_err = _call_json(server, "get_overview")
    assert not is_err and ov["overview"]["table_count"] >= 5

    # list_tables with filters
    all_tbls, is_err = _call_json(server, "list_tables")
    assert not is_err and all_tbls["total_matched"] >= 5

    ot_tbls, is_err = _call_json(server, "list_tables", {"has_telemetry": True})
    assert not is_err and ot_tbls["total_matched"] >= 1

    bom_tbls, is_err = _call_json(server, "list_tables", {"has_hierarchy": True})
    assert not is_err and bom_tbls["total_matched"] >= 1

    # describe_table by short name and unknown table suggestion
    first_tbl = all_tbls["tables"][0]
    detail, is_err = _call_json(server, "describe_table", {"table": first_tbl["name"]})
    assert not is_err and detail["full_name"] == first_tbl["full_name"]

    missing, is_err = _call_json(server, "describe_table", {"table": "definitely_not_a_table"})
    assert is_err is True and "not found" in missing["error"].lower()

    # search_columns for legacy dates
    legacy_cols, is_err = _call_json(server, "search_columns", {"has_legacy_date": True})
    assert not is_err and legacy_cols["total_matched"] >= 1

    # get_relationships + shortest join path + lineage (using ecommerce snapshot with multi-table FKs & views)
    ecom_srv = TickMcpServer(allow_live_discovery=False)
    ecom_srv.register_snapshot_file(plant_snapshots["ecom_snap"], name="ecom")
    rels, is_err = _call_json(ecom_srv, "get_relationships")
    assert not is_err and rels["count"] >= 1
    sample_rel = rels["relationships"][0]
    join_path, is_err = _call_json(
        ecom_srv,
        "get_relationships",
        {"from_table": sample_rel["source_table"], "to_table": sample_rel["target_table"]},
    )
    assert not is_err
    assert join_path["found"] is True
    assert join_path["hops"] == 1
    assert "=" in join_path["join_path"][0]["join_sql"]

    # get_lineage
    lin, is_err = _call_json(ecom_srv, "get_lineage", {"table": sample_rel["source_table"], "direction": "both"})
    assert not is_err
    assert "upstream_tables" in lin and "downstream_tables" in lin

    # generate_code across platforms + truncation
    for art in ("unity_catalog_ddl", "snowflake_ddl", "dbt_macros", "cortex_analyst", "dqx_checks", "markdown_report"):
        gen, is_err = _call_json(server, "generate_code", {"artifact": art})
        assert not is_err, f"{art} failed: {gen}"
        assert len(gen["content"]) > 50

    trunc, is_err = _call_json(server, "generate_code", {"artifact": "markdown_report", "max_chars": 500})
    assert not is_err
    assert trunc["truncated"] is True
    assert len(trunc["content"]) == 500


def test_diff_harmonize_and_live_discovery_tools(plant_snapshots):
    server = TickMcpServer(allow_live_discovery=True)

    # Load one via snapshot and discover the other live
    loaded, is_err = _call_json(
        server, "load_snapshot", {"path": str(plant_snapshots["ohio_snap"]), "source_name": "ohio"}
    )
    assert not is_err and loaded["source"] == "ohio"

    disc, is_err = _call_json(
        server,
        "discover_source",
        {"target": str(plant_snapshots["munich_db"]), "source_name": "munich", "profile_mode": "fast"},
    )
    assert not is_err and disc["source"] == "munich"
    assert disc["pii_redaction_active"] is True

    # Multiple sources loaded -> omitting `source` gives clear error listing available sources
    ambig, is_err = _call_json(server, "get_overview")
    assert is_err is True and "ohio" in ambig["error"] and "munich" in ambig["error"]

    # diff_sources
    diff_res, is_err = _call_json(server, "diff_sources", {"before_source": "ohio", "after_source": "munich"})
    assert not is_err
    assert diff_res["before_source"] == "ohio"
    assert diff_res["after_source"] == "munich"

    # harmonize_sources (compact summary without SQL, then with SQL)
    harm_compact, is_err = _call_json(
        server,
        "harmonize_sources",
        {"sources": ["ohio", "munich"], "target_platform": "snowflake", "use_glossary": True, "include_sql": False},
    )
    assert not is_err
    assert all("unified_sql" not in t and "unified_sql_char_count" in t for t in harm_compact["tables"])

    harm, is_err = _call_json(
        server,
        "harmonize_sources",
        {"sources": ["ohio", "munich"], "target_platform": "snowflake", "use_glossary": True, "include_sql": True},
    )
    assert not is_err
    assert harm["target_platform"] == "snowflake"
    assert harm["total_unique_tables"] >= 5
    assert any("UNION ALL" in t.get("unified_sql", "") for t in harm["tables"])

    # Credential sanitization on failed discover_source
    bad, is_err = _call_json(
        server,
        "discover_source",
        {"target": "postgresql://admin:SuperSecretPass99@127.0.0.1:1/nonexistent"},
    )
    assert is_err is True
    assert "SuperSecretPass99" not in bad["error"]


def test_mcp_resources_and_prompts(plant_snapshots):
    server = TickMcpServer(allow_live_discovery=False)
    server.register_snapshot_file(plant_snapshots["ohio_snap"], name="ohio")

    resources = server.list_resources()
    uris = {r["uri"] for r in resources}
    assert "tick://sources" in uris
    assert "tick://sources/ohio/overview" in uris
    assert "tick://sources/ohio/report.md" in uris
    assert "tick://sources/ohio/governance" in uris
    assert "tick://sources/ohio/lineage" in uris

    templates = server.list_resource_templates()
    assert templates[0]["uriTemplate"] == "tick://sources/{source}/tables/{table}"

    # Read each static resource + template table resource
    assert "ohio" in server.read_resource("tick://sources")["contents"][0]["text"]
    assert "overview" in server.read_resource("tick://sources/ohio/overview")["contents"][0]["text"]
    assert "#" in server.read_resource("tick://sources/ohio/report.md")["contents"][0]["text"]
    assert "pii_columns" in server.read_resource("tick://sources/ohio/governance")["contents"][0]["text"]
    assert "relationships" in server.read_resource("tick://sources/ohio/lineage")["contents"][0]["text"]

    first_tbl = server.sources["ohio"].tables[0].full_name
    tbl_res = server.read_resource(f"tick://sources/ohio/tables/{first_tbl}")
    assert json.loads(tbl_res["contents"][0]["text"])["full_name"] == first_tbl

    # Prompts
    prompts = server.list_prompts()
    p_names = {p["name"] for p in prompts}
    assert {"migration_plan", "sql_query_assistant", "governance_audit", "multi_plant_harmonization"} <= p_names
    sql_prompt = server.get_prompt("sql_query_assistant", {"source": "ohio", "question": "Total scrap by plant"})
    assert "Total scrap by plant" in sql_prompt["messages"][0]["content"]["text"]


def test_stdio_subprocess_end_to_end_and_print_config(plant_snapshots):
    ohio_snap = plant_snapshots["ohio_snap"]

    # 1. Test --print-config CLI flag
    cfg_proc = subprocess.run(
        [sys.executable, "-m", "tick.cli", "mcp", "--snapshot", f"ohio={ohio_snap}", "--print-config"],
        capture_output=True,
        text=True,
        check=True,
    )
    cfg_doc = json.loads(cfg_proc.stdout)
    assert "mcpServers" in cfg_doc
    assert cfg_doc["mcpServers"]["tick"]["command"] == "tick"
    assert "--snapshot" in cfg_doc["mcpServers"]["tick"]["args"]

    # 2. Test build_mcp_client_config helper directly
    helper_cfg = build_mcp_client_config(snapshots=[str(ohio_snap)], allow_live_discovery=False)
    assert "--no-live-discovery" in helper_cfg["mcpServers"]["tick"]["args"]

    # 3. Spawn real MCP stdio subprocess and run JSON-RPC handshake + tool calls
    requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "list_tables", "arguments": {"limit": 5}}},
        {"jsonrpc": "2.0", "id": 4, "method": "resources/read", "params": {"uri": "tick://sources/ohio/overview"}},
    ]
    stdin_payload = "\n".join(json.dumps(r) for r in requests) + "\n"

    proc = subprocess.run(
        [sys.executable, "-m", "tick.cli", "mcp", "--snapshot", f"ohio={ohio_snap}"],
        input=stdin_payload,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )

    # Every line on stdout MUST be valid JSON-RPC (no stray print/Rich output!)
    out_lines = [line for line in proc.stdout.splitlines() if line.strip()]
    assert len(out_lines) == 4  # 4 requests with id; notification produced no output
    responses = [json.loads(line) for line in out_lines]

    assert responses[0]["id"] == 1
    assert responses[0]["result"]["protocolVersion"] == "2025-03-26"
    assert responses[1]["id"] == 2
    assert any(t["name"] == "describe_table" for t in responses[1]["result"]["tools"])
    assert not any(t["name"] == "discover_source" for t in responses[1]["result"]["tools"])
    assert responses[2]["id"] == 3
    tbl_data = json.loads(responses[2]["result"]["content"][0]["text"])
    assert tbl_data["source"] == "ohio"
    assert tbl_data["returned"] >= 1
    assert responses[3]["id"] == 4
    assert "overview" in responses[3]["result"]["contents"][0]["text"]
    assert "[tick-mcp] loaded snapshot 'ohio'" in proc.stderr


def test_review_hardening_redacts_numeric_stats_timestamps_and_watermarks():
    from tick.models import (
        ColumnInfo,
        ColumnProfile,
        DatabaseOverview,
        DiscoveryResult,
        GovernanceFinding,
        PiiFinding,
        TableInfo,
        TableRecommendations,
        WatermarkCandidate,
    )

    res = DiscoveryResult(
        config=DiscoveryConfig(),
        overview=DatabaseOverview(
            dialect="postgresql",
            driver="psycopg",
            database_name="sec",
            sanitized_url="postgresql://sec",
            discovered_at="2026-01-01T00:00:00Z",
        ),
        tables=[
            TableInfo(
                schema_name="public",
                name="employees",
                full_name="public.employees",
                row_count=10,
                recommendations=TableRecommendations(
                    watermark_candidates=[
                        WatermarkCandidate(
                            column="birth_date",
                            kind="event_timestamp",
                            confidence="medium",
                            reason="ts",
                            max_value="1999-12-31",
                        )
                    ]
                ),
                columns=[
                    ColumnInfo(
                        name="unit_cost",
                        raw_type="NUMERIC",
                        canonical_type="decimal",
                        comment="Confidential standard cost",
                        profile=ColumnProfile(
                            min_value="10.00",
                            max_value="99.50",
                            mean=42.5,
                            stddev=12.1,
                            p25=20.0,
                            p50=40.0,
                            p75=60.0,
                            sample_values=["42.50"],
                            governance_findings=[
                                GovernanceFinding(
                                    category="commercial_sensitive",
                                    confidence="high",
                                    uc_policy="column_mask",
                                    uc_tag_key="sensitivity",
                                    uc_tag_value="commercial",
                                )
                            ],
                        ),
                    ),
                    ColumnInfo(
                        name="birth_date",
                        raw_type="TIMESTAMP",
                        canonical_type="timestamp",
                        profile=ColumnProfile(
                            min_value="1960-01-01",
                            max_value="1999-12-31",
                            freshness_max_timestamp="1999-12-31T00:00:00Z",
                            sample_values=["1985-05-05"],
                            pii_findings=[PiiFinding(category="date_of_birth", confidence="high", score=0.95)],
                        ),
                    ),
                ],
            )
        ],
    )

    safe_srv = TickMcpServer(allow_live_discovery=False, allow_raw_pii=False)
    safe_srv.register_result("sec", res)

    # Filter by col.comment works too
    detail, is_err = _call_json(safe_srv, "describe_table", {"table": "employees", "column_filter": "confidential"})
    assert not is_err and len(detail["columns"]) == 1
    cost_prof = detail["columns"][0]["profile"]
    assert "mean" not in cost_prof and "p50" not in cost_prof
    assert cost_prof["min_value"] == "[REDACTED:commercial_sensitive]"
    assert cost_prof["max_value"] == "[REDACTED:commercial_sensitive]"

    full_detail, is_err = _call_json(safe_srv, "describe_table", {"table": "employees"})
    assert not is_err
    dob_col = next(c for c in full_detail["columns"] if c["name"] == "birth_date")
    assert "freshness_max_timestamp" not in dob_col["profile"]
    assert full_detail["recommendations"]["watermark_candidates"][0]["max_value"] == "[REDACTED]"


def test_review_hardening_credentials_validation_uri_encoding_and_mcp_errors(plant_snapshots):
    from tick.mcp_server import sanitize_error_text

    # 1. Credential scrubbing even when driver reformats URL or uses ODBC PWD=
    exc = RuntimeError("Could not connect to postgresql://admin:S3cr3t!@db.internal:5432/erp (PWD=OdbcPass99)")
    cleaned = sanitize_error_text(exc, "postgresql://admin:S3cr3t!@db.internal/erp")
    assert "S3cr3t!" not in cleaned
    assert "OdbcPass99" not in cleaned
    assert "***" in cleaned

    # 2. Input validation for discover_source, get_governance_report, get_relationships
    srv = TickMcpServer(allow_live_discovery=True)
    srv.register_snapshot_file(plant_snapshots["ohio_snap"], name="plant ohio/1")

    err_str_list, is_err = _call_json(
        srv, "discover_source", {"target": str(plant_snapshots["ohio_db"]), "include_schemas": "erp"}
    )
    assert is_err and "array of strings" in err_str_list["error"]

    err_max_tbl, is_err = _call_json(
        srv, "discover_source", {"target": str(plant_snapshots["ohio_db"]), "max_tables": 9999}
    )
    assert is_err and "max_tables" in err_max_tbl["error"]

    err_sev, is_err = _call_json(srv, "get_governance_report", {"severity": "critical"})
    assert is_err and "severity" in err_sev["error"]

    err_kind, is_err = _call_json(srv, "get_relationships", {"kind": "bogus"})
    assert is_err and "kind" in err_kind["error"]

    # 3. URL-encoded resource URIs round-trip for source names with spaces & slashes
    res_list = srv.list_resources()
    ov_uri = next(r["uri"] for r in res_list if r["uri"].endswith("/overview"))
    assert "plant%20ohio%2F1" in ov_uri
    read_ov = srv.read_resource(ov_uri)
    assert json.loads(read_ov["contents"][0]["text"])["source"] == "plant ohio/1"

    # 4. MCP spec error codes: unknown tool -> -32602, missing resource -> -32002
    bad_tool = srv.handle_message(
        {"jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": {"name": "no_such_tool"}}
    )
    assert bad_tool["error"]["code"] == -32602

    bad_res = srv.handle_message(
        {"jsonrpc": "2.0", "id": 11, "method": "resources/read", "params": {"uri": "tick://sources/missing/overview"}}
    )
    assert bad_res["error"]["code"] == -32002

    # 5. build_mcp_client_config resolves local --target paths but preserves DB URLs
    cfg = build_mcp_client_config(
        targets=["local=./relative.duckdb", "pg=postgresql://user@host/db"],
    )
    cfg_args = cfg["mcpServers"]["tick"]["args"]
    local_arg = cfg_args[cfg_args.index("--target") + 1]
    assert local_arg.startswith("local=/") and local_arg.endswith("relative.duckdb")
    assert "pg=postgresql://user@host/db" in cfg_args

    # 6. serve_stdio handles BrokenPipeError cleanly without crashing
    class _BrokenStdout(io.StringIO):
        def write(self, s: str) -> int:
            raise BrokenPipeError("client disconnected")

    srv.serve_stdio(
        stdin=io.StringIO(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}) + "\n"),
        stdout=_BrokenStdout(),
    )
